//! Event-driven cloud ephemeral runner lifecycle, Gitea assignment observation,
//! startup recovery, retired runner cleanup, and capacity-driven cloud provisioning (A01).
//!
//! Eliminates 5-second Gitea queue polling and expected job-ID pre-binding:
//! new cloud allocations carry `gitea_job_id: None` and are named `{runner_name}-{alloc_id}`,
//! while retaining full backward compatibility for legacy `gitea_job_id: Some(...)` records.

use crate::allocation::{
    ephemeral_runner_already_retired,
    runner_confirms_job_still_busy, AllocationRecord, AssignmentIdentity, ReleaseCause,
};
use crate::gitea_client::{
    build_ephemeral_bootstrap_script, gitea_job_finished, list_gitea_actions_jobs,
    list_gitea_runners, GiteaActionJob, GiteaRunner,
};
use crate::daemon_manager::normalize_gitea_url;
use crate::reconciler::{derive_runner_labels, ClusterConfig, SpecSupply};
use crate::service::{extract_rows_strict, now_iso, ClusterService};
use chrono::Utc;
use serde_json::json;
use std::{
    collections::{HashMap, HashSet},
    time::Duration,
};
use uuid::Uuid;

impl ClusterService {
    /// Record Gitea's actual assignment for one-shot cloud runners before using it for
    /// recovery or release (works for both A01 `gitea_job_id: None` and legacy allocations).
    async fn observe_gitea_assignments(
        &self, url: &str, jobs: &[GiteaActionJob], runners: &[GiteaRunner],
    ) -> bool {
        let url = normalize_gitea_url(url);
        if jobs.is_empty() { return true; }
        let by_name: HashMap<_, _> = runners.iter().map(|r| (r.name.as_str(), r)).collect();
        let mut jobs_by_runner = HashMap::new();
        for job in jobs {
            if let Some(name) = job.runner_name.as_deref() {
                if by_name.get(name).is_some_and(|r| r.ephemeral)
                    && jobs_by_runner.insert(name, job).is_some()
                {
                    return false; // a real one-shot runner cannot own two jobs
                }
            }
        }
        let _guard = self.state_lock.lock().await;
        let Ok(open) = self.load_open_allocations().await else { return false };
        for mut a in open {
            if a.provider_id == "provider_local" || a.gitea_url.as_deref() != Some(url.as_str())
                || !matches!(a.session_phase.as_str(), "requesting" | "waiting_capacity" | "executing")
            {
                continue;
            }
            let Some(name) = a.gitea_runner_name.as_deref() else { continue };
            let Some(job) = jobs_by_runner.get(name) else { continue };
            let Some(runner) = by_name.get(name) else { return false };
            if job.runner_id != Some(runner.id) || job.repo_full_name.is_empty()
                || a.assigned_gitea_job_id.is_some_and(|id| id != job.id)
            {
                return false;
            }
            if a.assignment_identity.is_none() {
                a.assigned_gitea_job_id = Some(job.id);
                a.assignment_identity = Some(AssignmentIdentity {
                    repo: job.repo_full_name.clone(), runner_id: runner.id,
                });
                if !self.persist_allocation(&a).await { return false; }
            }
        }
        true
    }

    pub async fn cleanup_retired_cloud_runners(&self, cfg: &ClusterConfig) -> Result<(), String> {
        let (url, token) = (&cfg.gitea_url, &cfg.admin_api_token);
        if token.trim().is_empty() || url.trim().is_empty() {
            return Ok(());
        }
        let mut retired = Vec::new();
        for runner in list_gitea_runners(&url, &token).await? {
            if runner.status != "offline" || runner.busy {
                continue;
            }
            let Some((_, suffix)) = runner.name.rsplit_once("-alloc-") else {
                continue;
            };
            let result = self
                .sdk
                .storage_query(json!({
                    "record_id": format!("alloc:alloc-{suffix}"),
                    "category": "allocation",
                    "limit": 1,
                }))
                .await
                .map_err(|error| error.to_string())?;
            let rows = extract_rows_strict(&result, &format!("retired_alloc(alloc-{suffix})"), false)?;
            let Some(row) = rows.into_iter().next() else {
                continue;
            };
            let allocation: AllocationRecord =
                serde_json::from_value(row).map_err(|error| error.to_string())?;
            if !allocation.owns_retired_runner(&runner)
                || allocation.gitea_url.as_deref() != Some(normalize_gitea_url(url).as_str())
            {
                continue;
            }
            let Some(resource) = allocation.resource_id.as_deref() else {
                continue;
            };
            if self
                .read_provider_resource_state(&allocation.provider_id, resource)
                .await
                .as_deref()
                == Some("released")
            {
                retired.push((runner, allocation));
            }
        }
        if retired.is_empty() {
            return Ok(());
        }
        let jobs = list_gitea_actions_jobs(&url, &token, Some("in_progress")).await?;
        if jobs.iter().any(|job| job.runner_name.is_none()) {
            return Err("在途 Gitea 作业缺少 runner 身份，跳过启动清理".into());
        }
        for (runner, allocation) in retired {
            if jobs.iter().any(|job| {
                job.runner_name.as_deref() == Some(runner.name.as_str())
                    || Some(job.id) == allocation.gitea_job_id
                    || Some(job.id) == allocation.assigned_gitea_job_id
            }) {
                continue;
            }
            self.queue_runner_cleanup(url, runner.id, &runner.name)
                .await.map_err(|err| err.0.to_string())?;
        }
        Ok(())
    }

    /// Reconcile existing open cloud allocations against an authoritative Gitea snapshot:
    /// observe assignments, release completed jobs (with pagination drift protection),
    /// release failed/retired resources, and expire timed-out unassigned cloud runners.
    pub async fn reconcile_cloud_allocations_with_gitea(
        &self,
        gitea_url: &str,
        token: &str,
        in_progress_jobs: &[GiteaActionJob],
        gitea_runners: &[GiteaRunner],
    ) -> Vec<String> {
        if !self.observe_gitea_assignments(gitea_url, in_progress_jobs, gitea_runners).await {
            return vec!["cloud_assignment_unknown".into()];
        }
        let running_job_ids: HashSet<u64> = in_progress_jobs.iter().map(|j| j.id).collect();
        let runners_by_name: HashMap<&str, &GiteaRunner> =
            gitea_runners.iter().map(|r| (r.name.as_str(), r)).collect();

        let Ok(all_runners) = self.load_all_runners().await else {
            return vec!["cloud_allocation_snapshot_unknown".into()];
        };
        let Ok(open_allocs_vec) = self.load_open_allocations().await else {
            return vec!["cloud_allocation_snapshot_unknown".into()];
        };
        let now_utc = Utc::now();
        let mut incomplete = Vec::new();
        for alloc in open_allocs_vec {
            if alloc.provider_id == "provider_local" || alloc.session_phase != "executing"
                || alloc.gitea_url.as_deref().is_some_and(|url| url != normalize_gitea_url(gitea_url))
            {
                continue;
            }
            let registered_name = alloc.registered_runner_name(all_runners.get(&alloc.runner_id));

            // 1. Assigned job finished (no longer in in_progress) -> verify runner not busy before release
            if let Some(job_id) = alloc.finished_assignment(&running_job_ids) {
                if runner_confirms_job_still_busy(registered_name.as_deref(), &runners_by_name) {
                    let _ = self
                        .sdk
                        .log(
                            "WARN",
                            &format!(
                                "[{}] Gitea job #{job_id} absent from paginated in_progress list, but runner {:?} is still busy; skipping release",
                                alloc.runner_id, registered_name
                            ),
                            json!({}),
                        )
                        .await;
                    continue;
                }
                // Read the exact recorded assignment before using absence from the
                // running list as permission to reclaim the one-shot resource.
                let confirmed = if let (Some(identity), Some(name)) =
                    (&alloc.assignment_identity, registered_name.as_deref())
                {
                    gitea_job_finished(gitea_url, token, &identity.repo, job_id, identity.runner_id, name)
                        .await.unwrap_or(false)
                } else { false };
                let ended = if let Some(rid) = alloc.resource_id.as_deref() {
                    self.read_provider_resource_state(&alloc.provider_id, rid).await
                        .is_some_and(|state| matches!(state.as_str(), "failed" | "released"))
                } else {
                    false
                };
                if confirmed || ended {
                    if !self.release_owned_capacity(&alloc.runner_id, &alloc.allocation_id, ReleaseCause::VerifiedTerminal).await {
                        incomplete.push(format!("cloud_release_intent_unknown:{}", alloc.allocation_id));
                    }
                } else {
                    incomplete.push(format!("cloud_completion_unverified:{}", alloc.allocation_id));
                }
                continue;
            }

            // 2. Executing without observed assignment yet -> check provider failure, ultra-short retirement, or timeout
            if alloc.assigned_gitea_job_id.is_none() && alloc.session_phase == "executing" {
                let mut failover_reason: Option<String> = None;
                if let Some(ref res_id) = alloc.resource_id {
                    if let Some(res_state) = self.read_provider_resource_state(&alloc.provider_id, res_id).await {
                        if matches!(res_state.as_str(), "failed" | "released") {
                            failover_reason = Some(format!(
                                "cloud resource {res_id} ended with '{res_state}' before an assignment was observed"
                            ));
                        }
                    }
                }
                if let Some(reason) = failover_reason {
                    self.runtime.lock().await.spec_failure_cooldowns.insert(
                        (alloc.provider_id.clone(), alloc.spec_id.clone()),
                        tokio::time::Instant::now() + Duration::from_secs(600),
                    );
                    let _ = self
                        .sdk
                        .log("WARN", &format!("[{}] {reason}; releasing", alloc.runner_id), json!({}))
                        .await;
                    if !self.release_owned_capacity(&alloc.runner_id, &alloc.allocation_id, ReleaseCause::VerifiedTerminal).await {
                        incomplete.push(format!("cloud_release_intent_unknown:{}", alloc.allocation_id));
                    }
                } else if let Some(name) = registered_name {
                    let timed_out = chrono::DateTime::parse_from_rfc3339(&alloc.started_at)
                        .is_ok_and(|started| (now_utc - started.with_timezone(&Utc)).num_seconds() > 1200);
                    if timed_out || ephemeral_runner_already_retired(&name, &runners_by_name) {
                        incomplete.push(format!("cloud_drain_unverified:{}", alloc.allocation_id));
                    }
                }
            }
        }

        incomplete
    }

    /// One capacity unit, not a pre-registered logical Runner or expected Gitea job.
    /// Persist ownership first; the remaining orchestration must not treat a
    /// provider create receipt as proof of a connected runner.
    pub async fn start_cloud_capacity(
        &self,
        spec: &SpecSupply,
        expected: &ClusterConfig,
    ) -> Result<(), &'static str> {
        let url = normalize_gitea_url(&expected.gitea_url);
        if spec.provider_id == "provider_local" || url.is_empty()
            || expected.default_registration_token.trim().is_empty()
        {
            return Err("cloud_config_missing");
        }
        let alloc = cloud_intent(spec, &url, Uuid::new_v4());
        {
            let _guard = self.state_lock.lock().await;
            let cfg = self.load_config().await.map_err(|_| "cloud_config_unavailable")?;
            if &cfg != expected || cfg.runner_mode != "native" {
                return Err("cloud_config_changed");
            }
            if !self.persist_allocation(&alloc).await {
                return Err("cloud_intent_persist_failed");
            }
        }
        let startup_script = build_ephemeral_bootstrap_script(&spec.os, &spec.arch);
        let labels = derive_runner_labels(&spec.os, &spec.arch, spec.gpu.as_deref());
        let startup_env = json!({
            "RM_ENDPOINT": url,
            "RM_TOKEN": expected.default_registration_token,
            "RM_LABELS": labels.join(","),
            "RM_INSTANCE_NAME": alloc.gitea_runner_name,
        });
        self.create_capacity_resource(
            &alloc, expected.default_acquire_timeout_seconds,
            Some((startup_script, startup_env)), Some("executing"),
        ).await.map(|_| ())
    }
}

fn cloud_intent(spec: &SpecSupply, url: &str, uuid: Uuid) -> AllocationRecord {
    let id = format!("alloc-{uuid}");
    AllocationRecord {
        runner_id: format!("cloud-{id}"),
        provider_id: spec.provider_id.clone(),
        spec_id: spec.spec_id.clone(),
        resource_id: None,
        gitea_job_id: None,
        gitea_runner_name: Some(format!("rm-cloud-{id}")),
        gitea_url: Some(url.to_owned()),
        assigned_gitea_job_id: None,
        assignment_identity: None,
        create_op_id: format!("op-cr-{id}"),
        release_op_id: None,
        session_phase: "requesting".into(),
        started_at: now_iso(),
        finished_at: None,
        allocation_id: id,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cloud_intent_is_spec_owned_and_preserves_full_identity() {
        let spec = SpecSupply {
            provider_id: "provider_cnb".into(), provider_display_name: "CNB".into(),
            spec_id: "linux-x64".into(), os: "linux".into(), arch: "x64".into(), gpu: None,
            provider_enabled: true, spec_enabled: true, allocatable: true,
            supply_stage: "healthy".into(),
            capacity: 2, active_count: 0, pool_id: None,
        };
        let mut names = HashSet::new();
        for uuid in ["12345678-1234-1234-1234-123456789001", "12345678-1234-1234-1234-123456789002"] {
            let intent = cloud_intent(&spec, "https://example.test", Uuid::parse_str(uuid).unwrap());
            assert_eq!(intent.allocation_id, format!("alloc-{uuid}"));
            assert_eq!(intent.create_op_id, format!("op-cr-alloc-{uuid}"));
            assert_eq!(intent.provider_id, "provider_cnb");
            assert_eq!(intent.spec_id, "linux-x64");
            assert!(intent.gitea_job_id.is_none() && intent.assigned_gitea_job_id.is_none());
            assert_eq!(intent.gitea_url.as_deref(), Some("https://example.test"));
            assert!(names.insert(intent.registered_runner_name(None).unwrap()));
        }
    }
}
