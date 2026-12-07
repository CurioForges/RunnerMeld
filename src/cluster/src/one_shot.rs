//! Uniform one-shot capacity coordination. No host or vendor execution.
use crate::allocation::{AllocationRecord, ReleaseCause};
use crate::gitea_client::{get_gitea_runner, list_gitea_actions_jobs, normalize_gitea_url};
use crate::reconciler::{derive_runner_labels, ClusterConfig, SpecSupply};
use crate::service::{now_iso, ClusterService};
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

    pub(crate) async fn start_one_shot_capacity(
        &self, spec: &SpecSupply, expected: &ClusterConfig,
    ) -> Result<(), &'static str> {
        let url = normalize_gitea_url(&expected.gitea_url);
        if !spec.managed_runner || url.is_empty() || expected.default_registration_token.trim().is_empty() {
            return Err("runner_capability_or_configuration_missing");
        }
        let id = format!("alloc-{}", Uuid::new_v4());
        let mut a = AllocationRecord {
            allocation_id: id.clone(), runner_id: id.clone(), provider_id: spec.provider_id.clone(),
            spec_id: spec.spec_id.clone(), resource_id: None,
            gitea_runner_name: Some(format!("rm-{id}")), gitea_url: Some(url.clone()), gitea_runner_id: None,
            labels: derive_runner_labels(&spec.os, &spec.arch, spec.gpu.as_deref()),
            create_op_id: format!("op-cr-{id}"), create_authorized: false, start_authorized: false,
            release_op_id: None, stop_mode: None, cleanup_pending: false,
            session_phase: "requesting".into(), started_at: now_iso(), finished_at: None,
        };
        let guard = self.state_lock.lock().await;
        if &self.load_config().await.map_err(|_| "allocation_config_unknown")? != expected {
            return Err("allocation_config_changed");
        }
        if !self.persist_allocation(&a).await || !self.create_capacity_resource(&mut a).await {
            return Err("allocation_create_pending");
        }
        let jobs = list_gitea_actions_jobs(&url, &expected.admin_api_token, Some("queued")).await
            .map_err(|_| "allocation_demand_unverified")?;
        if jobs.iter().any(|j| j.id == 0 || j.status != "queued") {
            return Err("allocation_demand_unverified");
        }
        if !jobs.iter().any(|j| j.matches_runner(&a.labels)) {
            drop(guard);
            self.release_owned_capacity(&a.runner_id, &id, ReleaseCause::NeverStarted).await;
            return Err("withdraw_release_pending");
        }
        if !self.start_capacity_resource(&mut a, expected).await {
            return Err("runner_start_pending");
        }
        Ok(())
    }
}
