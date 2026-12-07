//! Shared one-shot allocation lifecycle. Gitea assigns the job; provider
//! adapters only supply the execution resource.

use crate::allocation::{
    ephemeral_runner_already_retired,
    runner_confirms_job_still_busy, AllocationRecord, AssignmentIdentity, ReleaseCause,
};
use crate::gitea_client::{
    build_ephemeral_bootstrap_script, gitea_job_finished, list_gitea_actions_jobs,
    get_gitea_runner, list_gitea_runners, pause_gitea_runner, recent_actions_jobs, GiteaActionJob, GiteaRunner,
};
use crate::daemon_manager::{inspect_local_runner_identity, normalize_gitea_url};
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
    /// Bind a visible one-shot runner to its numeric identity before consuming any
    /// assignment. A bounded recent-job lookup lets a very short job converge
    /// even when only the terminal record was observed, never on absence alone.
    async fn observe_gitea_assignments(
        &self, url: &str, token: &str, jobs: &[GiteaActionJob], runners: &[GiteaRunner],
    ) -> bool {
        let url_norm = normalize_gitea_url(url);
        let by_name: HashMap<_, _> = runners.iter().map(|r| (r.name.as_str(), r)).collect();
        let Ok(open) = self.load_open_allocations().await else { return false };
        let candidates: Vec<_> = open.into_iter().filter(|a| {
            a.gitea_url.as_deref() == Some(url_norm.as_str())
                && (a.provider_id != "provider_local" || a.is_one_shot_local())
                && a.session_phase == "executing"
        }).collect();
        let need_recent = candidates.iter().any(|a| a.assigned_gitea_job_id.is_none()
            && a.gitea_runner_id.is_some()
            && a.gitea_runner_name.as_deref().and_then(|n| by_name.get(n))
                .is_none_or(|r| !r.busy && r.status != "online"));
        let recent = if need_recent { recent_actions_jobs(url, token).await.unwrap_or_default() } else { Vec::new() };
        for original in candidates {
            let Some(name) = original.gitea_runner_name.as_deref() else { continue };
            let remote = by_name.get(name).copied();
            let mut runner_id = original.gitea_runner_id;
            if let Some(r) = remote {
                if !r.ephemeral || runner_id.is_some_and(|id| id != r.id) { return false; }
                runner_id = Some(r.id);
            }
            let Some(id) = runner_id.filter(|id| *id != 0) else { continue };
            let mut matching = jobs.iter().filter(|j| j.runner_name.as_deref() == Some(name));
            let live = matching.next();
            if matching.next().is_some() || live.is_some_and(|j| j.runner_id != Some(id)
                || j.repo_full_name.is_empty() || original.assigned_gitea_job_id.is_some_and(|old| old != j.id)) {
                return false;
            }
            let terminal = if original.assigned_gitea_job_id.is_none() && live.is_none() {
                let mut exacts = recent.iter().filter(|j| j.runner_id == Some(id)
                    && j.runner_name.as_deref() == Some(name) && !j.repo_full_name.is_empty());
                let exact = exacts.next();
                if exacts.next().is_some() { return false; }
                if let Some(j) = exact {
                    gitea_job_finished(url, token, &j.repo_full_name, j.id, id, name)
                        .await.unwrap_or(false).then_some(j)
                } else { None }
            } else { None };
            if original.gitea_runner_id != Some(id)
                || (original.assignment_identity.is_none() && live.or(terminal).is_some())
            {
                let _guard = self.state_lock.lock().await;
                let Ok(Some(mut a)) = self.load_allocation(&original.allocation_id).await else { return false };
                if a.session_phase != "executing" || a.gitea_url.as_deref() != Some(url_norm.as_str())
                    || a.gitea_runner_id.is_some_and(|old_id| old_id != id) {
                    return false;
                }
                a.gitea_runner_id = Some(id);
                if let Some(j) = live.or(terminal) {
                    a.assigned_gitea_job_id = Some(j.id);
                    a.assignment_identity = Some(AssignmentIdentity { repo: j.repo_full_name.clone() });
                }
                if !self.persist_allocation(&a).await { return false; }
            }
        }
        true
    }

    pub async fn cleanup_retired_runners(&self, cfg: &ClusterConfig, runners: &[GiteaRunner]) -> Result<(), String> {
        let (url, token) = (&cfg.gitea_url, &cfg.admin_api_token);
        if token.trim().is_empty() || url.trim().is_empty() {
            return Ok(());
        }
        let mut retired = Vec::new();
        for runner in runners {
            if !runner.ephemeral || runner.status != "offline" || runner.busy {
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
                    || Some(job.id) == allocation.assigned_gitea_job_id
            }) {
                continue;
            }
            self.queue_runner_cleanup(url, runner.id, &runner.name, allocation.is_one_shot_local().then_some(allocation.runner_id.as_str()))
                .await.map_err(|err| err.0.to_string())?;
        }
        Ok(())
    }

    /// Reconcile one-shot allocations against authoritative assignment and terminal
    /// evidence. Never retire an unknown first claim based on time or absence.
    pub async fn reconcile_one_shot_allocations(
        &self,
        gitea_url: &str,
        token: &str,
        in_progress_jobs: &[GiteaActionJob],
        gitea_runners: &[GiteaRunner],
    ) -> Vec<String> {
        if !self.observe_gitea_assignments(gitea_url, token, in_progress_jobs, gitea_runners).await {
            return vec!["runner_assignment_unknown".into()];
        }
        let running_job_ids: HashSet<u64> = in_progress_jobs.iter().map(|j| j.id).collect();
        let runners_by_name: HashMap<&str, &GiteaRunner> =
            gitea_runners.iter().map(|r| (r.name.as_str(), r)).collect();

        let Ok(open_allocs_vec) = self.load_open_allocations().await else {
            return vec!["allocation_snapshot_unknown".into()];
        };
        let now_utc = Utc::now();
        let mut incomplete = Vec::new();
        for alloc in open_allocs_vec {
            if (alloc.provider_id == "provider_local" && !alloc.is_one_shot_local()) || alloc.session_phase != "executing"
                || alloc.gitea_url.as_deref() != Some(normalize_gitea_url(gitea_url).as_str())
            {
                continue;
            }
            let registered_name = alloc.gitea_runner_name.as_deref();

            // 1. Assigned job finished (no longer in in_progress) -> verify runner not busy before release
            if let Some(job_id) = alloc.finished_assignment(&running_job_ids) {
                if runner_confirms_job_still_busy(registered_name, &runners_by_name) {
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
                let confirmed = if let (Some(identity), Some(name), Some(runner_id)) =
                    (&alloc.assignment_identity, registered_name, alloc.gitea_runner_id)
                {
                    gitea_job_finished(gitea_url, token, &identity.repo, job_id, runner_id, name)
                        .await.unwrap_or(false)
                } else { false };
                let ended = if let Some(rid) = alloc.resource_id.as_deref() {
                    self.read_provider_resource_state(&alloc.provider_id, rid).await
                        .is_some_and(|state| matches!(state.as_str(), "failed" | "released"))
                } else {
                    false
                };
                if alloc.provider_id == "provider_local" {
                    if !confirmed {
                        incomplete.push(format!("job_completion_unverified:{}", alloc.allocation_id));
                        continue;
                    }
                    if !self.runtime.lock().await.daemons.has_exited(&alloc.runner_id) {
                        incomplete.push(format!("local_exit_unverified:{}", alloc.allocation_id));
                        continue;
                    }
                }
                if confirmed || ended {
                    if !self.release_owned_capacity(&alloc.runner_id, &alloc.allocation_id, ReleaseCause::VerifiedTerminal).await {
                        incomplete.push(format!("release_intent_unknown:{}", alloc.allocation_id));
                    }
                } else {
                    incomplete.push(format!("job_completion_unverified:{}", alloc.allocation_id));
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
                if let Some(reason) = failover_reason.filter(|_| !alloc.is_one_shot_local()) {
                    self.runtime.lock().await.spec_failure_cooldowns.insert(
                        (alloc.provider_id.clone(), alloc.spec_id.clone()),
                        tokio::time::Instant::now() + Duration::from_secs(600),
                    );
                    let _ = self
                        .sdk
                        .log("WARN", &format!("[{}] {reason}; releasing", alloc.runner_id), json!({}))
                        .await;
                    if !self.release_owned_capacity(&alloc.runner_id, &alloc.allocation_id, ReleaseCause::VerifiedTerminal).await {
                        incomplete.push(format!("release_intent_unknown:{}", alloc.allocation_id));
                    }
                } else if let Some(name) = registered_name {
                    let timed_out = chrono::DateTime::parse_from_rfc3339(&alloc.started_at)
                        .is_ok_and(|started| (now_utc - started.with_timezone(&Utc)).num_seconds() > 1200);
                    if timed_out || ephemeral_runner_already_retired(&name, &runners_by_name) {
                        incomplete.push(format!("first_claim_unverified:{}", alloc.allocation_id));
                    }
                }
            }
        }

        incomplete
    }

    /// Withdraw one excess, exact allocation. A persisted Local pre-spawn
    /// boundary proves the host slot cannot contain a Runner; a remote pause
    /// prevents new claims but can never authorize release of an exposed runner.
    pub(crate) async fn withdraw_first_claim(
        &self, aid: &str, cfg: &ClusterConfig,
    ) -> Result<&'static str, &'static str> {
        let url = normalize_gitea_url(&cfg.gitea_url);
        let (row, before_spawn) = {
            let _guard = self.state_lock.lock().await;
            if &self.load_config().await.map_err(|_| "withdraw_config_unknown")? != cfg {
                return Err("withdraw_config_changed");
            }
            let mut a = self.load_allocation(aid).await.map_err(|_| "withdraw_identity_unknown")?
                .ok_or("withdraw_identity_unknown")?;
            if matches!(a.session_phase.as_str(), "closed" | "releasing") {
                return Ok("withdraw_already_accounted");
            }
            if a.gitea_url.as_deref() != Some(url.as_str())
                || a.assigned_gitea_job_id.is_some() || a.assignment_identity.is_some()
                || (a.provider_id == "provider_local" && !a.is_one_shot_local()) {
                return Err("withdraw_identity_unverified");
            }
            let before_spawn = a.definitely_before_local_spawn();
            if !before_spawn && a.first_claim_withdrawn != Some(true) {
                a.first_claim_withdrawn = Some(true);
                if !self.persist_allocation(&a).await { return Err("withdraw_intent_unknown"); }
            }
            (a, before_spawn)
        };
        if before_spawn {
            if self.release_owned_capacity(&row.runner_id, aid, ReleaseCause::NeverStarted).await {
                return Ok("withdraw_release_pending");
            }
            return Err("withdraw_release_unknown");
        }

        let id = row.gitea_runner_id.filter(|id| *id > 0).ok_or("first_claim_unverified")?;
        let name = row.gitea_runner_name.as_deref().ok_or("first_claim_unverified")?;
        let remote = get_gitea_runner(&url, &cfg.admin_api_token, id).await
            .map_err(|_| "first_claim_lookup_failed")?;
        if remote.id != id || remote.name != name || !remote.ephemeral {
            return Err("first_claim_identity_unverified");
        }
        if remote.busy { return Err("first_claim_unverified"); }
        if !remote.disabled {
            if &self.load_config().await.map_err(|_| "withdraw_config_unknown")? != cfg {
                return Err("withdraw_config_changed");
            }
            pause_gitea_runner(&url, &cfg.admin_api_token, &remote).await
                .map_err(|_| "first_claim_pause_unverified")?;
            let confirmed = get_gitea_runner(&url, &cfg.admin_api_token, id).await
                .map_err(|_| "first_claim_pause_unverified")?;
            if confirmed.id != id || confirmed.name != name || !confirmed.ephemeral
                || !confirmed.disabled || confirmed.busy {
                return Err("first_claim_pause_unverified");
            }
        }
        // Do not stop the daemon or free capacity. A FetchTask request may
        // already have passed the server's pause check and not yet committed.
        Err("first_claim_unverified")
    }

    /// One capacity unit, not a pre-registered logical Runner or expected Gitea job.
    /// Persist ownership first; the remaining orchestration must not treat a
    /// provider create receipt as proof of a connected runner.
    pub async fn start_one_shot_capacity(
        &self,
        spec: &SpecSupply,
        expected: &ClusterConfig,
    ) -> Result<(), &'static str> {
        let url = normalize_gitea_url(&expected.gitea_url);
        if url.is_empty()
            || expected.default_registration_token.trim().is_empty()
        {
            return Err("cloud_config_missing");
        }
        let alloc = one_shot_intent(spec, &url, Uuid::new_v4());
        {
            let _guard = self.state_lock.lock().await;
            let cfg = self.load_config().await.map_err(|_| "cloud_config_unavailable")?;
            if &cfg != expected {
                return Err("cloud_config_changed");
            }
            if !self.persist_allocation(&alloc).await {
                return Err("cloud_intent_persist_failed");
            }
        }
        if alloc.is_one_shot_local() {
            return self.start_local_one_shot(&alloc, spec, expected).await;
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
    /// Local adapter: acquire host slot, register the one-shot identity, then
    /// authorize exactly one spawn. Never restart a previously authorized child.
    async fn start_local_one_shot(
        &self, alloc: &AllocationRecord, spec: &SpecSupply, cfg: &ClusterConfig,
    ) -> Result<(), &'static str> {
        let slot = self.create_capacity_resource(alloc, cfg.default_acquire_timeout_seconds, None, None).await?;
        // Provider admission may have taken long enough for all compatible
        // jobs to disappear; don't register or start a fresh worker then.
        let labels = derive_runner_labels(&spec.os, &spec.arch, spec.gpu.as_deref());
        self.recheck_local_demand(alloc, cfg, &labels).await?;
        let result = self.prepare_local_one_shot(alloc, spec, cfg, &slot).await;
        let (id, labels) = match result {
            Ok(value) => value,
            Err(reason) => {
                // This call never granted a daemon spawn. A failed or lost
                // registration receipt cannot turn a Local slot into running work.
                self.release_owned_capacity(&alloc.runner_id, &alloc.allocation_id, ReleaseCause::NeverStarted).await;
                return Err(reason);
            }
        };
        {
            let _guard = self.state_lock.lock().await;
            let mut current = self.load_allocation(&alloc.allocation_id).await
                .map_err(|_| "local_allocation_unknown")?.ok_or("local_allocation_unknown")?;
            if &self.load_config().await.map_err(|_| "local_config_unknown")? != cfg
                || current.session_phase != "requesting" || current.resource_id.as_deref() != Some(slot.as_str())
            {
                return Err("local_spawn_precondition_unknown");
            }
            current.gitea_runner_id = Some(id);
            if !self.persist_allocation(&current).await { return Err("local_identity_persist_unknown"); }
        }
        // Registration alone cannot claim work. Repeat the check before
        // the only irreversible step, durably authorizing a daemon spawn.
        self.recheck_local_demand(alloc, cfg, &labels).await?;
        {
            let _guard = self.state_lock.lock().await;
            let mut current = self.load_allocation(&alloc.allocation_id).await
                .map_err(|_| "local_allocation_unknown")?.ok_or("local_allocation_unknown")?;
            if &self.load_config().await.map_err(|_| "local_config_unknown")? != cfg
                || !current.definitely_before_local_spawn() || current.resource_id.as_deref() != Some(slot.as_str())
                || current.gitea_runner_id != Some(id)
            {
                return Err("local_spawn_precondition_unknown");
            }
            crate::daemon_manager::prepare_spawn_witness(&current.runner_id)
                .map_err(|_| "local_spawn_witness_unavailable")?;
            current.local_spawn_granted = Some(true);
            current.session_phase = "executing".into();
            if !self.persist_allocation(&current).await { return Err("local_spawn_intent_unknown"); }
        }
        let result = self.runtime.lock().await.daemons.start_daemon(
            &self.sdk, &cfg.runner_binary, &alloc.runner_id, &labels, (&spec.os, &spec.arch), &self.daemon_tx,
        ).await;
        if result.is_err() {
            crate::daemon_manager::fence_unstarted_launch(&alloc.runner_id);
            return Err("local_spawn_unknown");
        }
        Ok(())
    }

    async fn recheck_local_demand(
        &self, alloc: &AllocationRecord, cfg: &ClusterConfig, labels: &[String],
    ) -> Result<(), &'static str> {
        let jobs = list_gitea_actions_jobs(&cfg.gitea_url, &cfg.admin_api_token, Some("queued"))
            .await.map_err(|_| "local_demand_unverified")?;
        if jobs.iter().any(|j| j.id == 0 || j.status != "queued") {
            return Err("local_demand_unverified");
        }
        if !jobs.iter().any(|j| j.matches_runner(labels)) {
            return match self.withdraw_first_claim(&alloc.allocation_id, cfg).await {
                Ok(_) => Err("withdraw_release_pending"),
                Err(reason) => Err(reason),
            };
        }
        Ok(())
    }

    async fn prepare_local_one_shot(
        &self, alloc: &AllocationRecord, spec: &SpecSupply, cfg: &ClusterConfig, slot: &str,
    ) -> Result<(u64, Vec<String>), &'static str> {
        self.confirm_local_host_access(slot).await?;
        if &self.load_config().await.map_err(|_| "local_config_unknown")? != cfg {
            return Err("local_config_changed");
        }
        let name = alloc.gitea_runner_name.as_deref().ok_or("local_identity_unknown")?;
        let labels = derive_runner_labels(&spec.os, &spec.arch, spec.gpu.as_deref());
        {
            let _guard = self.state_lock.lock().await;
            let mut current = self.load_allocation(&alloc.allocation_id).await
                .ok().flatten().ok_or("local_registration_intent_unknown")?;
            if !current.definitely_before_local_spawn() || current.resource_id.as_deref() != Some(slot) {
                return Err("local_registration_intent_unknown");
            }
            current.local_registration_attempted = true;
            if !self.persist_allocation(&current).await {
                return Err("local_registration_intent_unknown");
            }
        }
        self.runtime.lock().await.daemons.register_native(
            &self.sdk, &cfg.runner_binary, &cfg.gitea_url, &alloc.runner_id,
            name, &labels, &cfg.default_registration_token,
        ).await.map_err(|_| "local_registration_unknown")?;
        let local = inspect_local_runner_identity(&alloc.runner_id)
            .filter(|r| r.matches_target(&cfg.gitea_url, name)).ok_or("local_identity_unknown")?;
        let remote = list_gitea_runners(&cfg.gitea_url, &cfg.admin_api_token).await
            .map_err(|_| "local_registration_unknown")?;
        let mut entries = remote.iter().filter(|r| r.id == local.id || r.name == name);
        if !entries.next().is_some_and(|r| r.id == local.id && r.name == name && r.ephemeral && !r.disabled && !r.busy)
            || entries.next().is_some()
        {
            return Err("local_registration_unverified");
        }
        Ok((local.id, labels))
    }
}

fn one_shot_intent(spec: &SpecSupply, url: &str, uuid: Uuid) -> AllocationRecord {
    let id = format!("alloc-{uuid}");
    let adapter = if spec.provider_id == "provider_local" { "local" } else { "cloud" };
    AllocationRecord {
        runner_id: format!("{adapter}-{id}"),
        provider_id: spec.provider_id.clone(),
        spec_id: spec.spec_id.clone(),
        resource_id: None,
        gitea_runner_name: Some(format!("rm-{adapter}-{id}")),
        gitea_url: Some(url.to_owned()),
        assigned_gitea_job_id: None,
        assignment_identity: None,
        gitea_runner_id: None,
        local_spawn_granted: (adapter == "local").then_some(false),
        local_registration_attempted: false,
        first_claim_withdrawn: None,
        local_release_gate: None,
        create_authorized: false,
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
    fn one_shot_intent_is_spec_owned_and_preserves_full_identity() {
        let mut spec = SpecSupply {
            provider_id: "provider_cnb".into(), provider_display_name: "CNB".into(),
            spec_id: "linux-x64".into(), os: "linux".into(), arch: "x64".into(), gpu: None,
            provider_enabled: true, spec_enabled: true, allocatable: true,
            supply_stage: "healthy".into(),
            capacity: 2, active_count: 0, pool_id: None,
        };
        let mut names = HashSet::new();
        for uuid in ["12345678-1234-1234-1234-123456789001", "12345678-1234-1234-1234-123456789002"] {
            let intent = one_shot_intent(&spec, "https://example.test", Uuid::parse_str(uuid).unwrap());
            assert_eq!(intent.allocation_id, format!("alloc-{uuid}"));
            assert_eq!(intent.create_op_id, format!("op-cr-alloc-{uuid}"));
            assert_eq!(intent.provider_id, "provider_cnb");
            assert_eq!(intent.spec_id, "linux-x64");
            assert!(intent.assigned_gitea_job_id.is_none());
            assert_eq!(intent.gitea_url.as_deref(), Some("https://example.test"));
            assert!(names.insert(intent.gitea_runner_name.clone().unwrap()));
            assert!(!intent.is_one_shot_local());
            spec.provider_id = "provider_local".into();
            let local = one_shot_intent(&spec, "https://example.test", Uuid::parse_str(uuid).unwrap());
            assert!(local.is_one_shot_local());
            assert!(local.gitea_runner_id.is_none() && local.assigned_gitea_job_id.is_none());
            assert!(names.insert(local.gitea_runner_name.clone().unwrap()));
            spec.provider_id = "provider_cnb".into();
        }
    }
}
