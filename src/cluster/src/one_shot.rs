//! Uniform one-shot capacity coordination. No host or vendor execution.
use crate::allocation::{AllocationRecord, ReleaseCause};
use crate::capacity_solver::{solve_capacity, QueuedJobDemand, SpecCapacityInput};
use crate::gitea_client::{get_gitea_runner, list_gitea_actions_jobs, list_gitea_runners, normalize_gitea_url};
use crate::reconcile_service::validate_gitea_capacity_snapshot;
use crate::reconciler::{derive_runner_labels, ClusterConfig, SpecSupply};
use crate::service::{now_iso, ClusterService};
use std::collections::HashSet;
use uuid::Uuid;

impl ClusterService {
    pub(crate) async fn withdraw_excess(
        &self, id: &str, cfg: &ClusterConfig,
    ) -> Result<&'static str, &'static str> {
        if &self.load_config().await.map_err(|_| "withdraw_config_unknown")? != cfg {
            return Err("withdraw_config_changed");
        }
        let row = self.load_allocation(id).await.map_err(|_| "withdraw_identity_unknown")?
            .ok_or("withdraw_identity_unknown")?;
        if matches!(row.session_phase.as_str(), "closed" | "releasing") {
            return Ok("withdraw_already_accounted");
        }
        let url = normalize_gitea_url(&cfg.gitea_url);
        if row.gitea_url.as_deref() != Some(url.as_str()) {
            return Err("withdraw_identity_unverified");
        }
        let cause = if row.before_start() {
            ReleaseCause::NeverStarted
        } else if row.gitea_runner_id.is_none() && self.find_created_resource(&row).await
            .map_err(|_| "withdraw_identity_unknown")?.is_some_and(|r| row.owns_waiting_registration(&r))
        {
            // An exact pending allocation has no native Runner ID yet.
            ReleaseCause::IdleGraceful
        } else {
            let runner = row.gitea_runner_id.filter(|id| *id > 0).ok_or("withdraw_identity_unverified")?;
            let name = row.gitea_runner_name.as_deref().ok_or("withdraw_identity_unverified")?;
            let remote = get_gitea_runner(&url, &cfg.admin_api_token, runner).await.map_err(|_| "withdraw_lookup_failed")?;
            if remote.id != runner || remote.name != name || !remote.ephemeral {
                return Err("withdraw_identity_unverified");
            }
            if remote.busy { return Ok("withdraw_already_accounted"); }
            if remote.status != "online" || remote.disabled { return Err("runner_idle_unverified"); }
            ReleaseCause::IdleGraceful
        };
        if &self.load_config().await.map_err(|_| "withdraw_config_unknown")? != cfg {
            return Err("withdraw_config_changed");
        }
        if self.release_owned_capacity(&row.runner_id, id, cause).await {
            Ok("withdraw_release_pending")
        } else { Err("withdraw_release_unknown") }
    }

    pub(crate) async fn reserve_one_shot_capacity(
        &self, spec: &SpecSupply, expected: &ClusterConfig,
    ) -> Result<AllocationRecord, &'static str> {
        let url = normalize_gitea_url(&expected.gitea_url);
        if !spec.managed_runner || url.is_empty() || expected.default_registration_token.trim().is_empty() {
            return Err("runner_capability_or_configuration_missing");
        }
        let id = format!("alloc-{}", Uuid::new_v4());
        let a = AllocationRecord {
            allocation_id: id.clone(), runner_id: id.clone(), provider_id: spec.provider_id.clone(),
            spec_id: spec.spec_id.clone(), resource_id: None,
            gitea_runner_name: Some(format!("rm-{id}")), gitea_url: Some(url.clone()), gitea_runner_id: None,
            labels: derive_runner_labels(&spec.provider_id, &spec.os, &spec.arch, spec.gpu.as_deref()),
            create_op_id: format!("op-cr-{id}"), create_authorized: false, start_authorized: false,
            release_op_id: None, stop_mode: None, cleanup_pending: false,
            session_phase: "requesting".into(), started_at: now_iso(), finished_at: None,
        };
        if self.persist_allocation(&a).await {
            Ok(a)
        } else {
            Err("allocation_reservation_unverified")
        }
    }

    // The reconciler owns admission; no provider side effects before its durable reservation.
    pub(crate) async fn start_reserved_capacity(
        &self, id: &str, expected: &ClusterConfig, planned_withdrawals: &HashSet<&str>,
    ) -> Result<(), &'static str> {
        let guard = self.state_lock.lock().await;
        if &self.load_config().await.map_err(|_| "allocation_config_unknown")? != expected {
            return Err("allocation_config_changed");
        }
        let Some(mut a) = self.load_allocation(id).await.map_err(|_| "allocation_reservation_unverified")? else {
            return Err("allocation_reservation_unverified");
        };
        if a.session_phase != "requesting" || a.create_authorized {
            return Err("allocation_reservation_no_longer_pending");
        }
        let url = normalize_gitea_url(&expected.gitea_url);
        if a.gitea_url.as_deref() != Some(url.as_str()) {
            return Err("allocation_config_changed");
        }
        if !self.create_capacity_resource(&mut a).await {
            return Err("allocation_create_pending");
        }
        let token = &expected.admin_api_token;
        let jobs = list_gitea_actions_jobs(&url, token, Some("queued")).await
            .map_err(|_| "allocation_demand_unverified")?;
        let running = list_gitea_actions_jobs(&url, token, Some("in_progress")).await
            .map_err(|_| "allocation_demand_unverified")?;
        let runners = list_gitea_runners(&url, token).await.map_err(|_| "allocation_demand_unverified")?;
        validate_gitea_capacity_snapshot(&jobs, &running, &runners)
            .map_err(|_| "allocation_demand_unverified")?;

        // Count only submitted and retained supply. Untouched reservations must not
        // shadow each other, and the quota plan may intentionally withdraw old idle supply.
        let allocations = self.load_open_allocations().await.map_err(|_| "allocation_demand_unverified")?;
        let available = allocations.iter().filter(|other| {
            if other.allocation_id == a.allocation_id || other.gitea_url != a.gitea_url
                || other.session_phase != "executing" || !other.start_authorized
                || planned_withdrawals.contains(other.allocation_id.as_str())
            {
                return false;
            }
            let name = other.gitea_runner_name.as_deref();
            if running.iter().any(|j| name.is_some() && j.runner_name.as_deref() == name) {
                return false;
            }
            match runners.iter().find(|r| Some(r.name.as_str()) == name) {
                Some(r) => other.gitea_runner_id.is_none_or(|id| id == r.id)
                    && !r.busy && r.ephemeral && !r.disabled && r.status == "online",
                None => other.gitea_runner_id.is_none(),
            }
        });
        let demand = jobs.into_iter().map(|job| QueuedJobDemand {
            job_id: job.id, labels: job.labels,
        }).collect::<Vec<_>>();
        if !adds_matching_capacity(&demand, available, &a)
            .map_err(|_| "allocation_demand_unverified")?
        {
            drop(guard);
            return if self.release_owned_capacity(&a.runner_id, id, ReleaseCause::NeverStarted).await {
                Err("withdraw_release_pending")
            } else {
                Err("withdraw_release_unknown")
            };
        }
        if !self.start_capacity_resource(&mut a, expected).await {
            return Err("runner_start_pending");
        }
        Ok(())
    }
}

fn adds_matching_capacity<'a>(
    jobs: &[QueuedJobDemand], available: impl Iterator<Item = &'a AllocationRecord>,
    candidate: &AllocationRecord,
) -> Result<bool, &'static str> {
    fn input(a: &AllocationRecord) -> SpecCapacityInput {
        SpecCapacityInput {
            provider_id: a.provider_id.clone(), spec_id: a.allocation_id.clone(), labels: a.labels.clone(),
            enabled: true, allocatable: true, capacity: 1, executing: 0, idle: 0, starting: 1,
            releasing: 0, uncertain: 0, pool_id: None, quota: None,
        }
    }
    if jobs.is_empty() { return Ok(false); }
    let mut available = available.map(input).collect::<Vec<_>>();
    let matched = solve_capacity(jobs, &available, &[])?.matched_jobs;
    if matched == jobs.len() { return Ok(false); }
    available.push(input(candidate));
    Ok(solve_capacity(jobs, &available, &[])?.matched_jobs > matched)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn allocation(id: &str, labels: &[&str]) -> AllocationRecord {
        serde_json::from_value(serde_json::json!({
            "allocation_id": id, "runner_id": id, "provider_id": "test", "spec_id": "test",
            "labels": labels, "create_op_id": "test-create", "create_authorized": true,
            "start_authorized": true, "cleanup_pending": false, "session_phase": "executing",
            "started_at": "2026-01-01T00:00:00Z"
        })).unwrap()
    }

    fn job(id: u64, labels: &[&str]) -> QueuedJobDemand {
        QueuedJobDemand { job_id: id, labels: labels.iter().map(|s| s.to_string()).collect() }
    }

    #[test]
    fn shrinking_batch_does_not_start_a_runner_for_covered_or_disappeared_demand() {
        let first = allocation("first", &["linux-x64"]);
        let second = allocation("second", &["linux-x64"]);
        let jobs = [job(1, &["linux-x64"]), job(2, &["linux-x64"])];
        assert!(adds_matching_capacity(&jobs, [&first].into_iter(), &second).unwrap());
        // One job is cancelled; first is still starting, not yet claimed by Gitea.
        assert!(!adds_matching_capacity(&jobs[..1], [&first].into_iter(), &second).unwrap());
        assert!(!adds_matching_capacity(&[], [&first].into_iter(), &second).unwrap());
        // If first took the other task, it is no longer available and second is needed.
        assert!(adds_matching_capacity(&jobs[1..], [].into_iter(), &second).unwrap());
    }

    #[test]
    fn preflight_does_not_double_count_generic_jobs_against_specialized_runners() {
        let gpu = allocation("gpu", &["linux", "gpu"]);
        let generic = allocation("generic", &["linux"]);
        let jobs = [job(1, &["linux"]), job(2, &["linux", "gpu"])];
        assert!(adds_matching_capacity(&jobs, [&gpu].into_iter(), &generic).unwrap());
        assert!(!adds_matching_capacity(&jobs[1..], [&gpu].into_iter(), &generic).unwrap());
    }
}
