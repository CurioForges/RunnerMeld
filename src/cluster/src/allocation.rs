//! Allocation ledger model, pure lifecycle predicates, local task execution,
//! two-phase release, uncertain creation recovery, and hard-limit forced release.
//!
//! Reads and writes authoritative `store_cluster` records directly under `state_lock`
//! with zero resident in-memory business replicas.

use crate::gitea_client::GiteaRunner;
use crate::service::{now_iso, ClusterService};
use atelier_sdk::DomainRequestError;
use chrono::Utc;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::{HashMap, HashSet},
    time::Duration,
};

pub const UNCERTAIN_CREATE_GRACE_SECS: i64 = 120;

pub fn create_failure_cooldown(error: &DomainRequestError) -> Duration {
    if error.status == "execution_failed" && error.data["error"]["retryable"].as_bool() == Some(true) {
        Duration::from_secs(15)
    } else {
        Duration::from_secs(600)
    }
}

pub fn is_uncertain_create_error(error: &DomainRequestError) -> bool {
    !(error.status == "execution_failed" && matches!(
        error.data["error"]["code"].as_str(),
        Some("capacity_unavailable" | "spec_not_found" | "invalid_request")
    ))
}

pub fn runner_confirms_job_still_busy(
    registered_name: Option<&str>,
    runners_by_name: &HashMap<&str, &GiteaRunner>,
) -> bool {
    registered_name
        .and_then(|name| runners_by_name.get(name))
        .is_some_and(|runner| runner.busy)
}

pub fn ephemeral_runner_already_retired(
    registered_name: &str,
    runners_by_name: &HashMap<&str, &GiteaRunner>,
) -> bool {
    runners_by_name
        .get(registered_name)
        .is_some_and(|runner| !runner.busy && runner.status.eq_ignore_ascii_case("offline"))
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AllocationRecord {
    pub allocation_id: String,
    pub runner_id: String,
    pub provider_id: String,
    pub spec_id: String,
    pub resource_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gitea_runner_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gitea_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assigned_gitea_job_id: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assignment_identity: Option<AssignmentIdentity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gitea_runner_id: Option<u64>,
    /// Only new Local allocations explicitly initialize this as false. Never
    /// infer never-spawned from a missing child handle or a legacy record.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub local_spawn_granted: Option<bool>,
    #[serde(default)]
    pub local_registration_attempted: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_claim_withdrawn: Option<bool>,
    /// Local Provider release requires a durable proof that no daemon can use
    /// the slot. Old releasing rows without that proof remain occupied.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub local_release_gate: Option<LocalReleaseGate>,
    pub create_op_id: String,
    #[serde(default)]
    pub create_authorized: bool,
    pub release_op_id: Option<String>,
    pub session_phase: String,
    pub started_at: String,
    pub finished_at: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AssignmentIdentity {
    pub repo: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LocalReleaseGate {
    StopRequired,
    NeverSpawned,
    ExitObserved,
}

impl AllocationRecord {
    pub(crate) fn local_release_unverified(&self) -> bool {
        self.provider_id == "provider_local" && !matches!(
            self.local_release_gate,
            Some(LocalReleaseGate::NeverSpawned | LocalReleaseGate::ExitObserved)
        )
    }

    fn can_release_resource(&self) -> bool {
        self.session_phase == "releasing"
            && self.resource_id.is_some()
            && self.release_op_id.is_some()
            && !self.local_release_unverified()
    }

    fn release_intent(&self, resource_id: Option<&str>) -> Option<Self> {
        if self.session_phase == "closed" || resource_id.is_some_and(|id|
            id.trim().is_empty() || self.resource_id.as_deref().is_some_and(|old| old != id)
        ) {
            return None;
        }
        let mut next = self.clone();
        if let Some(id) = resource_id {
            next.resource_id = Some(id.into());
        }
        next.release_op_id.get_or_insert_with(|| format!("op-rel-{}", next.allocation_id));
        next.session_phase = "releasing".into();
        next.finished_at = None;
        Some(next)
    }

    pub fn owns_retired_runner(&self, runner: &GiteaRunner) -> bool {
        (self.provider_id != "provider_local" || self.is_one_shot_local())
            && self.session_phase == "closed"
            && self.gitea_runner_name.as_deref() == Some(runner.name.as_str())
            && self.gitea_runner_id == Some(runner.id)
    }

    pub(crate) fn is_one_shot_local(&self) -> bool {
        self.provider_id == "provider_local" && self.runner_id == format!("local-{}", self.allocation_id)
            && self.gitea_runner_name.as_deref() == Some(format!("rm-{}", self.runner_id).as_str())
    }

    pub(crate) fn definitely_before_local_spawn(&self) -> bool {
        self.is_one_shot_local()
            && self.assigned_gitea_job_id.is_none() && self.assignment_identity.is_none()
            && self.local_spawn_granted == Some(false)
            && matches!(self.session_phase.as_str(), "requesting" | "uncertain" | "unresolved_uncertain")
    }

    pub fn finished_assignment(&self, running_job_ids: &HashSet<u64>) -> Option<u64> {
        self.assigned_gitea_job_id
            .filter(|job_id| !running_job_ids.contains(job_id))
    }

    pub fn is_uncertain_expired(&self, now: chrono::DateTime<Utc>, grace_secs: i64) -> bool {
        chrono::DateTime::parse_from_rfc3339(&self.started_at)
            .map(|started| (now - started.with_timezone(&Utc)).num_seconds() >= grace_secs)
            .unwrap_or(true)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ReleaseCause {
    VerifiedTerminal,
    ProviderHardLimit,
    NeverStarted,
    FencedLaunch,
}

impl ReleaseCause {
    fn may_begin(self, allocation: &AllocationRecord) -> bool {
        match self {
            Self::VerifiedTerminal => allocation.session_phase == "executing",
            Self::NeverStarted => allocation.definitely_before_local_spawn(),
            Self::FencedLaunch => allocation.is_one_shot_local()
                && allocation.session_phase == "executing"
                && allocation.assigned_gitea_job_id.is_none()
                && crate::daemon_manager::spawn_was_fenced(&allocation.runner_id),
            Self::ProviderHardLimit => !matches!(
                allocation.session_phase.as_str(), "closed" | "releasing"
            ),
        }
    }
}

impl ClusterService {
    pub(crate) async fn confirm_local_host_access(&self, id: &str) -> Result<(), &'static str> {
        let access = self.sdk.request(
            "provider_local.acquire_access", "AcquireResourceAccess", json!({}),
            json!({"resource_id": id}), Some(Duration::from_secs(10)),
        ).await.map_err(|_| "local_access_unconfirmed")?;
        if access.data["resource_id"].as_str() != Some(id)
            || access.data["state"].as_str() != Some("ready")
            || access.data["access"]["protocol"].as_str() != Some("host")
        {
            return Err("local_access_unconfirmed");
        }
        Ok(())
    }

    pub(crate) async fn create_capacity_resource(
        &self, alloc: &AllocationRecord, timeout: u64,
        bootstrap: Option<(String, Value)>, established_phase: Option<&str>,
    ) -> Result<String, &'static str> {
        // Persist authorization before any Provider mutation; false is
        // proof that an interrupted intent never made a CreateResource call.
        {
            let _guard = self.state_lock.lock().await;
            let mut current = self.load_allocation(&alloc.allocation_id).await
                .ok().flatten().ok_or("allocation_create_unknown")?;
            if current.session_phase != "requesting" || current.create_authorized {
                return Err("allocation_create_unknown");
            }
            current.create_authorized = true;
            if !self.persist_allocation(&current).await {
                return Err("allocation_create_unknown");
            }
        }
        let mut data = json!({
            "operation_id": alloc.create_op_id,
            "client_ref": alloc.allocation_id,
            "spec_id": alloc.spec_id,
        });
        if let Some((script, env)) = bootstrap {
            data["startup_script"] = json!(script);
            data["startup_env"] = env;
        }
        let result = self.sdk.request(
            &format!("{}.create_resource", alloc.provider_id),
            "CreateResource",
            json!({}),
            data,
            Some(Duration::from_secs(timeout.clamp(1, 20))),
        ).await;
        match result {
            Ok(receipt) => {
                if let Some(id) = receipt.data.get("resource_id").and_then(Value::as_str).filter(|s| !s.trim().is_empty()) {
                    if self.bind_created_resource(&alloc.allocation_id, id, established_phase).await {
                        self.notify_changed("allocation", Some(&format!("alloc:{}", alloc.allocation_id))).await;
                        return Ok(id.to_owned());
                    }
                }
                self.handle_uncertain_create_failure(&alloc.runner_id, &alloc.allocation_id, "missing resource identity or uncommitted confirmation").await;
                Err("allocation_create_unknown")
            }
            Err(error) => {
                let cooldown = create_failure_cooldown(&error);
                self.runtime.lock().await.spec_failure_cooldowns.insert(
                    (alloc.provider_id.clone(), alloc.spec_id.clone()), tokio::time::Instant::now() + cooldown,
                );
                // Only a confirmed pre-create rejection proves no resource was
                // requested. All other failures retain the ownership obligation.
                if !is_uncertain_create_error(&error) {
                    let _guard = self.state_lock.lock().await;
                    if let Ok(Some(mut current)) = self.load_allocation(&alloc.allocation_id).await {
                        if current.session_phase == "requesting" && current.resource_id.is_none() {
                            current.session_phase = "closed".into();
                            current.finished_at = Some(now_iso());
                            if self.persist_allocation(&current).await {
                                return Err("allocation_create_rejected");
                            }
                        }
                    }
                }
                self.handle_uncertain_create_failure(&alloc.runner_id, &alloc.allocation_id, "cloud creation outcome unknown").await;
                Err("allocation_create_unknown")
            }
        }
    }

    pub async fn mark_allocation_uncertain(&self, allocation: &mut AllocationRecord) -> bool {
        let mut next = allocation.clone();
        next.session_phase = "uncertain".to_string();
        next.finished_at = None;
        if self.persist_allocation(&next).await {
            *allocation = next;
            true
        } else {
            false
        }
    }

    pub async fn prepare_allocation_release(
        &self,
        allocation: &mut AllocationRecord,
        resource_id: Option<&str>,
    ) -> Option<AllocationRecord> {
        let next = allocation.release_intent(resource_id)?;
        if !self.persist_allocation(&next).await {
            return None;
        }
        *allocation = next.clone();
        Some(next)
    }

    async fn release_allocation_resource(&self, mut allocation: AllocationRecord) {
        if allocation.provider_id == "provider_local"
            && allocation.local_release_gate == Some(LocalReleaseGate::StopRequired)
        {
            // Only the original, tracked child can confirm exit. On restart
            // a missing handle is unknown, never permission to return the slot.
            if !self.runtime.lock().await.daemons.stop_and_confirm_exit(&allocation.runner_id).await {
                return;
            }
            let _guard = self.state_lock.lock().await;
            let Ok(Some(mut current)) = self.load_allocation(&allocation.allocation_id).await else { return };
            if current.session_phase != "releasing" || current.release_op_id != allocation.release_op_id {
                return;
            }
            current.local_release_gate = Some(LocalReleaseGate::ExitObserved);
            if !self.persist_allocation(&current).await { return; }
            allocation = current;
        }
        if allocation.provider_id == "provider_local"
            && allocation.local_release_gate == Some(LocalReleaseGate::ExitObserved)
        {
            self.runtime.lock().await.daemons.forget_exited(&allocation.runner_id);
        }
        if !allocation.can_release_resource() {
            return;
        }
        if allocation.is_one_shot_local() {
            if let (Some(url), Some(name)) = (allocation.gitea_url.as_deref(), allocation.gitea_runner_name.as_deref()) {
                let local = crate::daemon_manager::inspect_local_runner_identity(&allocation.runner_id)
                    .filter(|identity| identity.matches_target(url, name));
                let queued = if let Some(gid) = allocation.gitea_runner_id.or_else(|| local.map(|identity| identity.id)) {
                    self.queue_runner_cleanup(url, gid, name, Some(&allocation.runner_id)).await
                } else if allocation.local_registration_attempted {
                    self.queue_unconfirmed_local_cleanup(&allocation).await
                } else {
                    Ok(())
                };
                if queued.is_err() { return; }
            }
        }
        let result = self
            .sdk
            .request(
                &format!("{}.release_resource", allocation.provider_id),
                "ReleaseResource",
                json!({}),
                json!({ "operation_id": allocation.release_op_id, "resource_id": allocation.resource_id }),
                Some(Duration::from_secs(15)),
            )
            .await;
        match result {
            Ok(receipt) if receipt.data.get("state").and_then(Value::as_str) == Some("released")
                && receipt.data.get("resource_id").and_then(Value::as_str) == allocation.resource_id.as_deref() => {
                let _guard = self.state_lock.lock().await;
                if let Ok(Some(mut current)) = self.load_allocation(&allocation.allocation_id).await {
                    if current.session_phase == "releasing"
                        && current.release_op_id == allocation.release_op_id
                        && current.resource_id == allocation.resource_id
                    {
                        current.session_phase = "closed".to_string();
                        current.finished_at = Some(now_iso());
                        if self.persist_allocation(&current).await {
                            self.request_reconcile();
                        }
                    }
                }
            }
            result => {
                let reason = match result {
                    Ok(receipt) => format!("provider returned state {}", receipt.data["state"]),
                    Err(err) => err.to_string(),
                };
                let _ = self
                    .sdk
                    .log(
                        "WARN",
                        &format!("Allocation {} still releasing: {reason}", allocation.allocation_id),
                        json!({}),
                    )
                    .await;
            }
        }
        self.notify_changed("allocation", Some(&format!("alloc:{}", allocation.allocation_id))).await;
    }

    pub async fn bind_created_resource(&self, allocation_id: &str, resource_id: &str, phase: Option<&str>) -> bool {
        let pending_release = {
            let _guard = self.state_lock.lock().await;
            let Ok(Some(mut allocation)) = self.load_allocation(allocation_id).await else {
                return false;
            };
            if allocation.resource_id.as_deref().is_some_and(|existing| existing != resource_id) {
                return false;
            }
            if allocation.session_phase == "releasing" {
                self.prepare_allocation_release(&mut allocation, Some(resource_id)).await
            } else if matches!(allocation.session_phase.as_str(), "uncertain" | "unresolved_uncertain" | "closed") {
                // A late success never turns a canceled/unknown operation back into capacity.
                // Recovery checks independent Provider facts before doing anything with it.
                allocation.resource_id = Some(resource_id.to_owned());
                allocation.session_phase = "unresolved_uncertain".into();
                allocation.finished_at = None;
                let _ = self.persist_allocation(&allocation).await;
                return false;
            } else {
                allocation.resource_id = Some(resource_id.to_string());
                if let Some(phase) = phase {
                    allocation.session_phase = phase.to_string();
                }
                return self.persist_allocation(&allocation).await;
            }
        };
        if let Some(allocation) = pending_release {
            self.release_allocation_resource(allocation).await;
        }
        false
    }

    pub async fn handle_uncertain_create_failure(&self, runner_id: &str, allocation_id: &str, reason: &str) {
        {
            let _guard = self.state_lock.lock().await;
            let Ok(Some(mut allocation)) = self.load_allocation(allocation_id).await else { return };
            if allocation.runner_id != runner_id
                || matches!(allocation.session_phase.as_str(), "releasing" | "closed" | "unresolved_uncertain")
            {
                return;
            }
            if !self.mark_allocation_uncertain(&mut allocation).await {
                return;
            }
        }
        let _ = self.sdk.log("WARN", &format!("[{runner_id}] {reason}; retaining allocation {allocation_id}"),
            json!({})).await;
        self.notify_changed("allocation", Some(&format!("alloc:{allocation_id}"))).await;
        self.request_reconcile();
        self.notify_changed("runner", Some(&format!("runner:{runner_id}"))).await;
    }

    /// Restart recovery uses recorded identity only. No cloud CreateResource
    /// replay can start another bootstrap; a Local create, if needed, is
    /// resolved under its original idempotency key and immediately released.
    pub(crate) async fn recover_interrupted_starts(&self) -> bool {
        let Ok(recovered) = self.load_allocations_by_phases(&["requesting", "executing"]).await else { return false };
        for a in recovered {
            if a.session_phase == "executing" {
                if a.is_one_shot_local() && a.assigned_gitea_job_id.is_none()
                    && crate::daemon_manager::fence_unstarted_launch(&a.runner_id)
                {
                    self.release_owned_capacity(&a.runner_id, &a.allocation_id, ReleaseCause::FencedLaunch).await;
                }
                continue;
            }
            if !a.create_authorized && a.resource_id.is_none() {
                let _guard = self.state_lock.lock().await;
                let mut closed = a.clone();
                closed.session_phase = "closed".into();
                closed.finished_at = Some(now_iso());
                if !self.persist_allocation(&closed).await { return false; }
            } else if a.definitely_before_local_spawn() {
                if !self.release_owned_capacity(&a.runner_id, &a.allocation_id, ReleaseCause::NeverStarted).await {
                    return false;
                }
            } else {
                let _guard = self.state_lock.lock().await;
                let mut current = a.clone();
                if !self.mark_allocation_uncertain(&mut current).await { return false; }
            }
        }
        true
    }

    pub(crate) async fn retry_supervised_local_allocations(&self) {
        let Ok(rows) = self.load_allocations_by_phases(&["executing"]).await else { return };
        let mut cfg = None;
        for a in rows.into_iter().filter(|a| a.is_one_shot_local()) {
            if crate::daemon_manager::spawn_was_fenced(&a.runner_id) {
                self.release_owned_capacity(&a.runner_id, &a.allocation_id, ReleaseCause::FencedLaunch).await;
                continue;
            }
            if !self.runtime.lock().await.daemons.has_exited(&a.runner_id) {
                continue;
            }
            let (Some(job), Some(assignment), Some(rid), Some(name), Some(url)) = (
                a.assigned_gitea_job_id, &a.assignment_identity, a.gitea_runner_id,
                a.gitea_runner_name.as_deref(), a.gitea_url.as_deref(),
            ) else { continue };
            if cfg.is_none() { cfg = self.load_config().await.ok(); }
            let Some(cfg) = &cfg else { continue };
            if url != crate::daemon_manager::normalize_gitea_url(&cfg.gitea_url) {
                continue;
            }
            if crate::gitea_client::gitea_job_finished(url, &cfg.admin_api_token, &assignment.repo, job, rid, name)
                .await == Ok(true)
            {
                self.release_owned_capacity(&a.runner_id, &a.allocation_id, ReleaseCause::VerifiedTerminal).await;
            }
        }
    }

    pub async fn retry_pending_releases_and_uncertain(&self) {
        let Ok(pending) = self
            .load_allocations_by_phases(&["releasing", "uncertain", "unresolved_uncertain"])
            .await
        else {
            return;
        };
        if pending.is_empty() {
            return;
        }

        let now = Utc::now();
        for alloc in pending {
            if alloc.session_phase == "releasing" {
                if alloc.resource_id.is_some() {
                    let intent = if alloc.release_op_id.is_some() {
                        Some(alloc)
                    } else {
                        let _guard = self.state_lock.lock().await;
                        match self.load_allocation(&alloc.allocation_id).await {
                            Ok(Some(mut current)) if current.session_phase == "releasing" =>
                                self.prepare_allocation_release(&mut current, None).await,
                            _ => None,
                        }
                    };
                    if let Some(intent) = intent {
                        self.release_allocation_resource(intent).await;
                    }
                    continue;
                }
                let recovered = match self.find_created_resource(&alloc).await {
                    Ok(resource) => resource,
                    Err(_) => continue,
                };
                if recovered.is_none() && alloc.is_one_shot_local() && alloc.create_authorized
                    && alloc.local_release_gate == Some(LocalReleaseGate::NeverSpawned)
                {
                    let result = self.sdk.request(
                        "provider_local.create_resource", "CreateResource", json!({}),
                        json!({"operation_id":alloc.create_op_id, "client_ref":alloc.allocation_id, "spec_id":alloc.spec_id}),
                        Some(Duration::from_secs(10)),
                    ).await;
                    if let Ok(receipt) = result {
                        if let Some(id) = receipt.data["resource_id"].as_str().filter(|id| !id.trim().is_empty()) {
                            self.bind_created_resource(&alloc.allocation_id, id, None).await;
                        }
                    }
                    continue;
                }
                let recovered_id = recovered.as_ref().and_then(|r| r.get("resource_id")).and_then(Value::as_str);
                let pending_release = {
                    let _guard = self.state_lock.lock().await;
                    match self.load_allocation(&alloc.allocation_id).await {
                        Ok(Some(mut current)) if current.session_phase == "releasing" && recovered_id.is_some() => {
                            self.prepare_allocation_release(&mut current, recovered_id).await
                        }
                        _ => None,
                    }
                };
                if let Some(to_release) = pending_release {
                    self.release_allocation_resource(to_release).await;
                }
            } else if matches!(alloc.session_phase.as_str(), "uncertain" | "unresolved_uncertain") {
                let recovered = match self.find_created_resource(&alloc).await {
                    Ok(resource) => resource,
                    Err(_) => continue,
                };
                if let Some(rid) = recovered.as_ref().and_then(|r| r.get("resource_id")).and_then(Value::as_str) {
                    let Some(row) = recovered.as_ref() else { continue };
                    let state = row["state"].as_str();
                    if state != Some("released") {
                        // Unknown creation is neither an entitlement to more capacity
                        // nor permission to kill a late runner that may have taken a job.
                        let _guard = self.state_lock.lock().await;
                        if let Ok(Some(mut current)) = self.load_allocation(&alloc.allocation_id).await {
                            if matches!(current.session_phase.as_str(), "uncertain" | "unresolved_uncertain")
                                && current.resource_id.is_none()
                            {
                                current.resource_id = Some(rid.to_owned());
                                if current.provider_id != "provider_local" && matches!(state, Some("creating" | "ready" | "running")) {
                                    current.session_phase = "executing".into();
                                } else {
                                    current.session_phase = "unresolved_uncertain".into();
                                }
                                if self.persist_allocation(&current).await {
                                    self.request_reconcile();
                                }
                            }
                        }
                    } else {
                        // A terminal Provider receipt lets us close without an extra side effect.
                        let _guard = self.state_lock.lock().await;
                        if let Ok(Some(mut current)) = self.load_allocation(&alloc.allocation_id).await {
                            if matches!(current.session_phase.as_str(), "uncertain" | "unresolved_uncertain")
                                && current.resource_id.as_deref().is_none_or(|existing| existing == rid)
                            {
                                current.resource_id = Some(rid.to_owned());
                                if current.provider_id == "provider_local"
                                    && !current.definitely_before_local_spawn()
                                    && current.local_release_unverified()
                                {
                                    // The Provider's view cannot prove a Local process has stopped.
                                    current.session_phase = "unresolved_uncertain".into();
                                    current.finished_at = None;
                                    let _ = self.persist_allocation(&current).await;
                                    continue;
                                }
                                current.session_phase = "closed".into();
                                current.finished_at = Some(now_iso());
                                if self.persist_allocation(&current).await {
                                    self.request_reconcile();
                                }
                            }
                        }
                    }
                } else if alloc.session_phase == "uncertain"
                    && alloc.is_uncertain_expired(now, UNCERTAIN_CREATE_GRACE_SECS)
                {
                    // Do NOT pretend an unconfirmed creation is cleanly `closed` (R18):
                    // transition to explicit `unresolved_uncertain` so it remains visible and
                    // still catches any late-appearing external resource on future sweeps.
                    let marked_id = {
                        let _guard = self.state_lock.lock().await;
                        match self.load_allocation(&alloc.allocation_id).await {
                            Ok(Some(mut current)) if current.session_phase == "uncertain" => {
                                current.session_phase = "unresolved_uncertain".to_string();
                                if self.persist_allocation(&current).await {
                                    Some(alloc.allocation_id.clone())
                                } else {
                                    None
                                }
                            }
                            _ => None,
                        }
                    };
                    if let Some(aid) = marked_id {
                        let _ = self
                            .sdk
                            .log(
                                "WARN",
                                &format!(
                                    "Uncertain allocation {aid} exceeded {UNCERTAIN_CREATE_GRACE_SECS}s with no provider resource yet; marked unresolved_uncertain for continued late-resource recovery"
                                ),
                                json!({}),
                            )
                            .await;
                        self.notify_changed("allocation", Some(&format!("alloc:{aid}"))).await;
                    }
                }
            }
        }
    }

    /// Start one release from the exact Allocation ledger identity. The caller
    /// has either a verified task-terminal receipt or a Provider hard-limit
    /// decision. Ordinary idle drain is not release authorization.
    pub(crate) async fn release_owned_capacity(
        &self, runner_id: &str, allocation_id: &str, cause: ReleaseCause,
    ) -> bool {
        let allocation = {
            let _guard = self.state_lock.lock().await;
            let Ok(Some(mut allocation)) = self.load_allocation(allocation_id).await else { return false };
            if allocation.runner_id != runner_id || !cause.may_begin(&allocation) {
                return false;
            }
            if allocation.provider_id == "provider_local" {
                allocation.local_release_gate = if allocation.definitely_before_local_spawn() || cause == ReleaseCause::FencedLaunch {
                    Some(LocalReleaseGate::NeverSpawned)
                } else if cause == ReleaseCause::ProviderHardLimit {
                    Some(LocalReleaseGate::StopRequired)
                } else if self.runtime.lock().await.daemons.has_exited(runner_id) {
                    Some(LocalReleaseGate::ExitObserved)
                } else {
                    return false;
                };
            }
            let Some(intent) = self.prepare_allocation_release(&mut allocation, None).await else {
                return false;
            };
            intent
        };
        self.release_allocation_resource(allocation).await;
        self.notify_changed("allocation", Some(&format!("alloc:{allocation_id}"))).await;
        true
    }

}

#[cfg(test)]
mod allocation_tests {
    use super::*;

    #[test]
    fn recovered_local_intent_is_not_exit_proof() {
        let mut a: AllocationRecord = serde_json::from_value(json!({
            "allocation_id":"alloc-old","runner_id":"local-alloc-old","provider_id":"provider_local",
            "spec_id":"win","create_op_id":"create","release_op_id":"release","resource_id":"slot",
            "local_spawn_granted":true,"session_phase":"releasing","started_at":"2026-12-07T00:00:00Z"
        })).unwrap();
        assert!(!a.can_release_resource()); // pre-upgrade interrupted intent
        a.local_release_gate = Some(LocalReleaseGate::StopRequired);
        let recovered: AllocationRecord = serde_json::from_value(serde_json::to_value(a).unwrap()).unwrap();
        assert!(!recovered.can_release_resource()); // post-upgrade interrupted intent
        let mut recovered = recovered.release_intent(Some("slot")).unwrap();
        assert!(!recovered.can_release_resource()); // late acknowledgement is not proof
        recovered.local_release_gate = Some(LocalReleaseGate::ExitObserved);
        assert!(recovered.can_release_resource());
        recovered.local_release_gate = Some(LocalReleaseGate::NeverSpawned);
        assert!(recovered.can_release_resource());
    }

    #[test]
    fn release_waits_for_late_resource_without_losing_operation_identity() {
        let requesting: AllocationRecord = serde_json::from_value(json!({
            "allocation_id":"alloc-test","runner_id":"local","provider_id":"provider_local",
            "spec_id":"win","create_op_id":"same-create","session_phase":"requesting",
            "started_at":"2026-12-07T00:00:00Z"
        })).unwrap();
        assert!(!ReleaseCause::VerifiedTerminal.may_begin(&requesting));
        assert!(ReleaseCause::ProviderHardLimit.may_begin(&requesting));
        let pending = requesting.release_intent(None).unwrap();
        assert_eq!(pending.session_phase, "releasing");
        assert_eq!(pending.release_op_id.as_deref(), Some("op-rel-alloc-test"));
        assert!(pending.finished_at.is_none() && pending.resource_id.is_none());
        let late = pending.release_intent(Some("res-test")).unwrap();
        assert_eq!(late.release_op_id, pending.release_op_id);
        assert_eq!(late.create_op_id, requesting.create_op_id);
        assert_eq!(late.resource_id.as_deref(), Some("res-test"));
        assert!(late.release_intent(Some("other-resource")).is_none());
    }

    #[test]
    fn never_started_release_is_local_and_cannot_release_a_spawn_intent() {
        let mut a: AllocationRecord = serde_json::from_value(json!({
            "allocation_id":"alloc-new", "runner_id":"local-alloc-new",
            "provider_id":"provider_local", "spec_id":"windows-x64",
            "resource_id":"loc-new", "gitea_runner_name":"rm-local-alloc-new",
            "create_op_id":"op-cr-alloc-new", "session_phase":"requesting", "local_spawn_granted":false,
            "started_at":"2026-12-07T00:00:00Z"
        })).unwrap();
        assert!(ReleaseCause::NeverStarted.may_begin(&a));
        a.session_phase = "executing".into();
        assert!(!ReleaseCause::NeverStarted.may_begin(&a));
        a.session_phase = "requesting".into();
        a.runner_id = "runner-local-legacy".into();
        assert!(!ReleaseCause::NeverStarted.may_begin(&a));
    }

    #[test]
    fn withdrawn_pre_spawn_intent_waits_for_exact_late_slot() {
        let mut a: AllocationRecord = serde_json::from_value(json!({
            "allocation_id":"alloc-pending", "runner_id":"local-alloc-pending",
            "provider_id":"provider_local", "spec_id":"windows-x64",
            "gitea_runner_name":"rm-local-alloc-pending",
            "create_op_id":"op-cr-alloc-pending", "session_phase":"unresolved_uncertain",
            "local_spawn_granted":false, "started_at":"2026-12-07T00:00:00Z"
        })).unwrap();
        assert!(ReleaseCause::NeverStarted.may_begin(&a));
        let intent = a.release_intent(None).unwrap();
        assert_eq!(intent.session_phase, "releasing");
        assert!(intent.resource_id.is_none());
        let with_slot = intent.release_intent(Some("loc-pending")).unwrap();
        assert_eq!(with_slot.release_op_id, intent.release_op_id);
        assert_eq!(with_slot.resource_id.as_deref(), Some("loc-pending"));

        a.local_spawn_granted = Some(true);
        assert!(!ReleaseCause::NeverStarted.may_begin(&a));
        a.local_spawn_granted = None;
        assert!(!ReleaseCause::NeverStarted.may_begin(&a));
    }

    #[test]
    fn cleanup_requires_exact_persisted_cloud_registration_and_closed_allocation() {
        let mut allocation: AllocationRecord = serde_json::from_value(json!({
            "allocation_id": "alloc-test",
            "runner_id": "runner-cnb-linux-x64-01",
            "provider_id": "provider_cnb",
            "spec_id": "linux-x64",
            "resource_id": "cnb-test",
            "gitea_runner_name": "rm-runner-cnb-linux-x64-01-j135-alloc-test",
            "create_op_id": "op-cr-alloc-test",
            "session_phase": "closed",
            "started_at": "2026-12-04T06:00:00Z",
        }))
        .unwrap();
        let runner = |name| {
            serde_json::from_value::<GiteaRunner>(json!({
                "id": 10, "name": name, "busy": false, "status": "offline", "disabled": false,
            }))
            .unwrap()
        };
        let matching = runner("rm-runner-cnb-linux-x64-01-j135-alloc-test");
        assert!(!allocation.owns_retired_runner(&matching));
        allocation.gitea_runner_id = Some(matching.id);
        assert!(allocation.owns_retired_runner(&matching));
        assert!(!allocation.owns_retired_runner(&runner("debian")));
        assert!(!allocation.owns_retired_runner(&runner("rm-other-j135-alloc-test")));
        allocation.session_phase = "releasing".into();
        assert!(!allocation.owns_retired_runner(&matching));
        allocation.session_phase = "closed".into();
        allocation.provider_id = "provider_local".into();
        assert!(!allocation.owns_retired_runner(&matching));
        allocation.provider_id = "provider_cnb".into();
        allocation.gitea_runner_name = None;
        assert!(!allocation.owns_retired_runner(&matching));
    }

    #[test]
    fn transient_provider_failure_returns_to_matching_after_a_short_cooldown() {
        let failure = |status: &str, data| DomainRequestError {
            status: status.into(),
            data,
            message_id: None,
        };
        assert_eq!(
            create_failure_cooldown(&failure("execution_failed", json!({"error": {"retryable": true}}))),
            Duration::from_secs(15),
        );
        assert_eq!(
            create_failure_cooldown(&failure("execution_failed", json!({"error": {"retryable": false}}))),
            Duration::from_secs(600),
        );
        assert_eq!(
            create_failure_cooldown(&failure("local_timeout", json!({"submitted": true}))),
            Duration::from_secs(600),
        );
    }

    #[test]
    fn demand_completion_cannot_end_a_different_gitea_assignment() {
        let mut allocation: AllocationRecord = serde_json::from_value(json!({
            "allocation_id": "alloc-test",
            "runner_id": "runner-cnb-linux-x64-01",
            "provider_id": "provider_cnb",
            "spec_id": "linux-x64",
            "resource_id": "cnb-test",
            "create_op_id": "op-cr-alloc-test",
            "session_phase": "executing",
            "started_at": "2026-12-04T06:00:00Z",
        }))
        .unwrap();
        assert_eq!(allocation.finished_assignment(&HashSet::new()), None);

        allocation.gitea_runner_name = Some("rm-runner-cnb-linux-x64-01-j135-alloc-test".into());
        allocation.assigned_gitea_job_id = Some(128);
        let recovered: AllocationRecord = serde_json::from_value(serde_json::to_value(allocation).unwrap()).unwrap();
        assert_eq!(recovered.finished_assignment(&HashSet::from([128])), None);
        assert_eq!(recovered.finished_assignment(&HashSet::from([135])), Some(128));
    }

    #[test]
    fn create_error_classification_separates_definitive_rejections_from_uncertain_failures() {
        let err = |status: &str, data| DomainRequestError {
            status: status.into(),
            data,
            message_id: None,
        };
        assert!(!is_uncertain_create_error(&err(
            "execution_failed",
            json!({"error": {"code": "capacity_unavailable", "retryable": true}}),
        )));
        assert!(is_uncertain_create_error(&err(
            "execution_failed",
            json!({"error": {"code": "provider_error", "retryable": true}}),
        )));
        assert!(is_uncertain_create_error(&err(
            "execution_failed",
            json!({"error": {"code": "uncertain", "retryable": true}}),
        )));
        assert!(is_uncertain_create_error(&err(
            "local_timeout",
            json!({"submitted": true}),
        )));
        assert!(is_uncertain_create_error(&err("transport_closed", json!({}))));
    }

    #[test]
    fn uncertain_allocation_respects_grace_window_before_closing() {
        let base = chrono::DateTime::parse_from_rfc3339("2026-12-06T12:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let alloc: AllocationRecord = serde_json::from_value(json!({
            "allocation_id": "alloc-uncertain",
            "runner_id": "runner-cnb-linux-x64-01",
            "provider_id": "provider_cnb",
            "spec_id": "linux-x64",
            "resource_id": null,
            "create_op_id": "op-cr-alloc-uncertain",
            "session_phase": "uncertain",
            "started_at": "2026-12-06T12:00:00Z",
        }))
        .unwrap();
        assert!(!alloc.is_uncertain_expired(base, UNCERTAIN_CREATE_GRACE_SECS));
        assert!(!alloc.is_uncertain_expired(
            base + chrono::Duration::seconds(1),
            UNCERTAIN_CREATE_GRACE_SECS
        ));
        assert!(!alloc.is_uncertain_expired(
            base + chrono::Duration::seconds(119),
            UNCERTAIN_CREATE_GRACE_SECS
        ));
        assert!(alloc.is_uncertain_expired(
            base + chrono::Duration::seconds(120),
            UNCERTAIN_CREATE_GRACE_SECS
        ));
        assert!(alloc.is_uncertain_expired(
            base + chrono::Duration::seconds(300),
            UNCERTAIN_CREATE_GRACE_SECS
        ));
    }

    #[test]
    fn busy_gitea_runner_blocks_false_completion_on_pagination_drift() {
        let busy_runner: GiteaRunner = serde_json::from_value(json!({
            "id": 11,
            "name": "rm-runner-cnb-linux-x64-01-j135-alloc-a",
            "busy": true,
            "status": "online",
            "disabled": false,
        }))
        .unwrap();
        let idle_runner: GiteaRunner = serde_json::from_value(json!({
            "id": 12,
            "name": "rm-runner-cnb-linux-x64-01-j136-alloc-b",
            "busy": false,
            "status": "offline",
            "disabled": false,
        }))
        .unwrap();
        let map = HashMap::from([
            (busy_runner.name.as_str(), &busy_runner),
            (idle_runner.name.as_str(), &idle_runner),
        ]);
        assert!(runner_confirms_job_still_busy(Some(busy_runner.name.as_str()), &map));
        assert!(!runner_confirms_job_still_busy(Some(idle_runner.name.as_str()), &map));
        assert!(!runner_confirms_job_still_busy(Some("rm-deleted-runner"), &map));
        assert!(!runner_confirms_job_still_busy(None, &map));
    }

    #[test]
    fn ultra_short_job_ephemeral_runner_is_detected_as_retired_only_after_registration() {
        let online_runner: GiteaRunner = serde_json::from_value(json!({
            "id": 21,
            "name": "rm-runner-cnb-linux-x64-01-j201-alloc-a",
            "busy": false,
            "status": "online",
            "disabled": false,
        }))
        .unwrap();
        let retired_runner: GiteaRunner = serde_json::from_value(json!({
            "id": 22,
            "name": "rm-runner-cnb-linux-x64-01-j202-alloc-b",
            "busy": false,
            "status": "offline",
            "disabled": false,
        }))
        .unwrap();
        let busy_offline_edge: GiteaRunner = serde_json::from_value(json!({
            "id": 23,
            "name": "rm-runner-cnb-linux-x64-01-j203-alloc-c",
            "busy": true,
            "status": "offline",
            "disabled": false,
        }))
        .unwrap();
        let map = HashMap::from([
            (online_runner.name.as_str(), &online_runner),
            (retired_runner.name.as_str(), &retired_runner),
            (busy_offline_edge.name.as_str(), &busy_offline_edge),
        ]);
        assert!(!ephemeral_runner_already_retired("rm-booting-runner", &map));
        assert!(!ephemeral_runner_already_retired(online_runner.name.as_str(), &map));
        assert!(!ephemeral_runner_already_retired(busy_offline_edge.name.as_str(), &map));
        assert!(ephemeral_runner_already_retired(retired_runner.name.as_str(), &map));
    }


}
