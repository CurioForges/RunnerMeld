//! Allocation ledger model, pure lifecycle predicates, local task execution,
//! two-phase release, uncertain creation recovery, and hard-limit forced release.
//!
//! Reads and writes authoritative `store_cluster` records directly under `state_lock`
//! with zero resident in-memory business replicas.

use crate::gitea_client::GiteaRunner;
use crate::reconciler::{ClusterConfig, RunnerRecord};
use crate::daemon_manager::normalize_gitea_url;
use crate::service::{now_iso, ClusterService};
use atelier_sdk::DomainRequestError;
use chrono::Utc;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::{HashMap, HashSet},
    time::Duration,
};
use uuid::Uuid;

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
    #[serde(default)]
    pub gitea_job_id: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gitea_runner_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gitea_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assigned_gitea_job_id: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assignment_identity: Option<AssignmentIdentity>,
    pub create_op_id: String,
    pub release_op_id: Option<String>,
    pub session_phase: String,
    pub started_at: String,
    pub finished_at: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AssignmentIdentity {
    pub repo: String,
    pub runner_id: u64,
}

impl AllocationRecord {
    pub fn owns_retired_runner(&self, runner: &GiteaRunner) -> bool {
        self.provider_id != "provider_local"
            && self.session_phase == "closed"
            && self.gitea_runner_name.as_deref() == Some(runner.name.as_str())
    }

    pub fn registered_runner_name(&self, runner: Option<&RunnerRecord>) -> Option<String> {
        if let Some(name) = &self.gitea_runner_name {
            return Some(name.clone());
        }
        let job_id = self.gitea_job_id?;
        let runner = runner?;
        Some(format!("{}-j{job_id}", runner.gitea_runner_name))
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

#[cfg(test)]
fn runner_has_blocking_open_allocation(open_allocs: &[AllocationRecord], runner_id: &str) -> bool {
    open_allocs
        .iter()
        .any(|a| a.runner_id == runner_id && a.session_phase != "closed")
}

impl ClusterService {
    /// Acquire Local capacity before making a daemon eligible to take work.
    /// An existing live allocation can be reused, but unknown/releasing still
    /// owns the identity and must not cause a replacement create.
    pub async fn ensure_local_capacity(
        &self,
        runner: &RunnerRecord,
        expected: &ClusterConfig,
    ) -> Result<(), &'static str> {
        let (alloc, fresh) = {
            let _guard = self.state_lock.lock().await;
            let cfg = self.load_config().await.map_err(|_| "local_config_unavailable")?;
            if &cfg != expected || cfg.runner_mode != "native" || runner.provider_id != "provider_local" {
                return Err("local_config_changed");
            }
            let open = self.load_open_allocations().await.map_err(|_| "local_allocations_unknown")?;
            let mut owned = open.into_iter().filter(|a| a.runner_id == runner.runner_id);
            if let Some(a) = owned.next() {
                if owned.next().is_some() || a.provider_id != "provider_local" || a.spec_id != runner.spec_id
                    || a.gitea_url.as_deref() != Some(normalize_gitea_url(&cfg.gitea_url).as_str())
                    || !matches!(a.session_phase.as_str(), "requesting" | "executing")
                    || a.resource_id.is_none()
                {
                    return Err("local_allocation_unresolved");
                }
                (a, false)
            } else {
                let id = format!("alloc-{}", Uuid::new_v4());
                let a = AllocationRecord {
                    runner_id: runner.runner_id.clone(),
                    provider_id: "provider_local".into(),
                    spec_id: runner.spec_id.clone(),
                    resource_id: None,
                    gitea_job_id: None,
                    gitea_runner_name: Some(runner.gitea_runner_name.clone()),
                    gitea_url: Some(normalize_gitea_url(&cfg.gitea_url)),
                    assigned_gitea_job_id: None,
                    assignment_identity: None,
                    create_op_id: format!("op-cr-{id}"),
                    release_op_id: None,
                    session_phase: "requesting".into(),
                    started_at: now_iso(),
                    finished_at: None,
                    allocation_id: id,
                };
                if !self.persist_allocation(&a).await {
                    return Err("local_intent_persist_failed");
                }
                (a, true)
            }
        };
        let id = if fresh {
            self.create_capacity_resource(&alloc, expected.default_acquire_timeout_seconds, None, None).await?
        } else {
            alloc.resource_id.clone().ok_or("local_resource_unknown")?
        };
        let access = self.sdk.request(
            "provider_local.acquire_access", "AcquireResourceAccess", json!({}),
            json!({"resource_id": id}), Some(Duration::from_secs(10)),
        ).await.map_err(|_| "local_access_unconfirmed")?;
        if access.data["resource_id"].as_str() != Some(id.as_str())
            || access.data["state"].as_str() != Some("ready")
            || access.data["access"]["protocol"].as_str() != Some("host")
        {
            return Err("local_access_unconfirmed");
        }
        let _guard = self.state_lock.lock().await;
        if &self.load_config().await.map_err(|_| "local_config_unavailable")? != expected {
            return Err("local_config_changed");
        }
        let Some(mut current) = self.load_allocation(&alloc.allocation_id).await
            .map_err(|_| "local_allocations_unknown")? else {
            return Err("local_allocations_unknown");
        };
        if !matches!(current.session_phase.as_str(), "requesting" | "executing")
            || current.resource_id.as_deref() != Some(&id)
        {
            return Err("local_allocation_unresolved");
        }
        current.session_phase = "executing".into();
        if !self.persist_allocation(&current).await {
            return Err("local_slot_confirmation_persist_failed");
        }
        Ok(())
    }

    pub(crate) async fn create_capacity_resource(
        &self, alloc: &AllocationRecord, timeout: u64,
        bootstrap: Option<(String, Value)>, established_phase: Option<&str>,
    ) -> Result<String, &'static str> {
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
        let mut next = allocation.clone();
        if let Some(resource_id) = resource_id {
            next.resource_id = Some(resource_id.to_string());
        }
        next.release_op_id.get_or_insert_with(|| format!("op-rel-{}", next.allocation_id));
        let has_resource = next.resource_id.is_some();
        if has_resource {
            next.session_phase = "releasing".to_string();
            next.finished_at = None;
        } else {
            next.session_phase = "closed".to_string();
            next.finished_at = Some(now_iso());
        }
        if !self.persist_allocation(&next).await {
            return None;
        }
        *allocation = next.clone();
        has_resource.then_some(next)
    }

    pub async fn release_allocation_resource(&self, allocation: AllocationRecord) {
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
            Ok(receipt) if receipt.data.get("state").and_then(Value::as_str) == Some("released") => {
                let _guard = self.state_lock.lock().await;
                if let Ok(Some(mut current)) = self.load_allocation(&allocation.allocation_id).await {
                    if current.session_phase == "releasing"
                        && current.release_op_id == allocation.release_op_id
                        && current.resource_id == allocation.resource_id
                    {
                        current.session_phase = "closed".to_string();
                        current.finished_at = Some(now_iso());
                        let _ = self.persist_allocation(&current).await;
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
            if matches!(allocation.session_phase.as_str(), "releasing" | "uncertain" | "unresolved_uncertain" | "closed") {
                self.prepare_allocation_release(&mut allocation, Some(resource_id)).await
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
        let pending_release = {
            let _guard = self.state_lock.lock().await;
            let Ok(Some(mut allocation)) = self.load_allocation(allocation_id).await else {
                return;
            };
            if allocation.runner_id != runner_id
                || matches!(allocation.session_phase.as_str(), "releasing" | "closed")
            {
                return;
            }
            match self.find_created_resource(&allocation).await {
                Ok(Some(resource)) => {
                    if let Some(rid) = resource.get("resource_id").and_then(Value::as_str) {
                        self.prepare_allocation_release(&mut allocation, Some(rid)).await
                    } else {
                        let _ = self.mark_allocation_uncertain(&mut allocation).await;
                        None
                    }
                }
                Ok(None) | Err(_) => {
                    let _ = self.mark_allocation_uncertain(&mut allocation).await;
                    None
                }
            }
        };

        if let Some(allocation) = pending_release {
            let _ = self
                .sdk
                .log(
                    "WARN",
                    &format!(
                        "[{runner_id}] {reason}; found created resource {:?}, releasing allocation {}",
                        allocation.resource_id, allocation.allocation_id
                    ),
                    json!({}),
                )
                .await;
            self.release_allocation_resource(allocation).await;
        } else {
            let _ = self
                .sdk
                .log(
                    "WARN",
                    &format!(
                        "[{runner_id}] {reason}; marking allocation {allocation_id} as uncertain for background recovery"
                    ),
                    json!({}),
                )
                .await;
            self.notify_changed("allocation", Some(&format!("alloc:{allocation_id}"))).await;
        }

        self.request_reconcile();
        self.notify_changed("runner", Some(&format!("runner:{runner_id}"))).await;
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
                    self.release_allocation_resource(alloc).await;
                    continue;
                }
                let recovered = match self.find_created_resource(&alloc).await {
                    Ok(resource) => resource,
                    Err(_) => continue,
                };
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
                    let pending_release = {
                        let _guard = self.state_lock.lock().await;
                        if let Ok(Some(mut runner)) = self.load_runner(&alloc.runner_id).await {
                            let _ = self.detach_runner_allocation(&mut runner, &alloc.allocation_id).await;
                        }
                        match self.load_allocation(&alloc.allocation_id).await {
                            Ok(Some(mut current))
                                if matches!(
                                    current.session_phase.as_str(),
                                    "uncertain" | "unresolved_uncertain"
                                ) =>
                            {
                                self.prepare_allocation_release(&mut current, Some(rid)).await
                            }
                            _ => None,
                        }
                    };
                    if let Some(to_release) = pending_release {
                        let _ = self
                            .sdk
                            .log(
                                "WARN",
                                &format!(
                                    "Recovered late-created resource {rid} for uncertain allocation {}; releasing",
                                    to_release.allocation_id
                                ),
                                json!({}),
                            )
                            .await;
                        self.release_allocation_resource(to_release).await;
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

    pub async fn detach_runner_allocation(&self, runner: &mut RunnerRecord, allocation_id: &str) -> bool {
        if runner.active_allocation_id.as_deref() == Some(allocation_id) {
            runner.active_allocation_id = None;
            runner.daemon_state = "online_idle".to_string();
            runner.updated_at = now_iso();
            return self.persist_runner_checked(runner).await;
        }
        true
    }

    pub async fn handle_task_finished(&self, runner_id: &str, allocation_id: Option<&str>, trigger_line: &str) {
        let release_ctx = {
            let _guard = self.state_lock.lock().await;
            let mut runner = match self.load_runner(runner_id).await {
                Ok(row) => row,
                Err(_) => return,
            };
            let Some(id) = allocation_id.or_else(|| runner.as_ref()?.active_allocation_id.as_deref()) else {
                return;
            };
            let Ok(Some(mut allocation)) = self.load_allocation(id).await else {
                return;
            };
            if allocation.runner_id != runner_id
                || matches!(allocation.session_phase.as_str(), "closed" | "releasing" | "uncertain" | "unresolved_uncertain")
            {
                return;
            }
            let recovered = if allocation.resource_id.is_none() {
                match self.find_created_resource(&allocation).await {
                    Ok(Some(resource)) => resource.get("resource_id").and_then(Value::as_str).map(str::to_owned),
                    _ => None,
                }
            } else {
                None
            };
            if allocation.resource_id.is_none() && recovered.is_none() {
                // A missing/late receipt does not disprove creation.
                let _ = self.mark_allocation_uncertain(&mut allocation).await;
                None
            } else {
                let release = self.prepare_allocation_release(&mut allocation, recovered.as_deref()).await;
                if release.is_some() {
                    if let Some(rec) = &mut runner {
                        self.detach_runner_allocation(rec, &allocation.allocation_id).await;
                    }
                }
                release
            }
        };

        if let Some(allocation) = release_ctx {
            let _ = self
                .sdk
                .log(
                    "INFO",
                    &format!(
                        "[{runner_id}] Gitea job finished ({trigger_line}); releasing allocation {}",
                        allocation.allocation_id
                    ),
                    json!({}),
                )
                .await;
            self.release_allocation_resource(allocation).await;
        }

        self.request_reconcile();
        self.notify_changed("runner", Some(&format!("runner:{runner_id}"))).await;
    }

    pub async fn force_release_hard_stop_allocation(&self, runner_id: &str, allocation_id: &str) {
        let pending_release = {
            let _guard = self.state_lock.lock().await;
            if let Ok(Some(mut runner)) = self.load_runner(runner_id).await {
                if runner.active_allocation_id.as_deref() == Some(allocation_id) {
                    runner.active_allocation_id = None;
                    runner.updated_at = now_iso();
                    let _ = self.persist_runner_checked(&runner).await;
                }
            }
            let Ok(Some(mut allocation)) = self.load_allocation(allocation_id).await else {
                return;
            };
            if matches!(allocation.session_phase.as_str(), "releasing" | "closed") {
                return;
            }
            if allocation.resource_id.is_some() {
                self.prepare_allocation_release(&mut allocation, None).await
            } else {
                match self.find_created_resource(&allocation).await {
                    Ok(Some(resource)) => {
                        if let Some(rid) = resource.get("resource_id").and_then(Value::as_str) {
                            self.prepare_allocation_release(&mut allocation, Some(rid)).await
                        } else {
                            let _ = self.mark_allocation_uncertain(&mut allocation).await;
                            None
                        }
                    }
                    Ok(None) if matches!(allocation.session_phase.as_str(), "requesting" | "waiting_capacity") => {
                        let _ = self.mark_allocation_uncertain(&mut allocation).await;
                        None
                    }
                    Ok(None) => self.prepare_allocation_release(&mut allocation, None).await,
                    Err(_) => {
                        let _ = self.mark_allocation_uncertain(&mut allocation).await;
                        None
                    }
                }
            }
        };

        if let Some(allocation) = pending_release {
            let _ = self
                .sdk
                .log(
                    "WARN",
                    &format!(
                        "[{runner_id}] Provider reached hard_limit; immediately releasing allocation {} (resource={:?})",
                        allocation.allocation_id, allocation.resource_id
                    ),
                    json!({}),
                )
                .await;
            self.release_allocation_resource(allocation).await;
        } else {
            let _ = self
                .sdk
                .log(
                    "WARN",
                    &format!(
                        "[{runner_id}] Provider reached hard_limit; detached allocation {allocation_id} (marked uncertain/closed pending recovery)"
                    ),
                    json!({}),
                )
                .await;
            self.notify_changed("allocation", Some(&format!("alloc:{allocation_id}"))).await;
        }
        self.notify_changed("runner", Some(&format!("runner:{runner_id}"))).await;
    }
}

#[cfg(test)]
mod allocation_tests {
    use super::*;

    #[test]
    fn cleanup_requires_exact_persisted_cloud_registration_and_closed_allocation() {
        let mut allocation: AllocationRecord = serde_json::from_value(json!({
            "allocation_id": "alloc-test",
            "runner_id": "runner-cnb-linux-x64-01",
            "provider_id": "provider_cnb",
            "spec_id": "linux-x64",
            "resource_id": "cnb-test",
            "gitea_job_id": 135,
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
            "gitea_job_id": 135,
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
            "gitea_job_id": 201,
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

    #[test]
    fn fi14_open_allocation_blocks_double_allocation_even_if_runner_binding_missing() {
        let mk = |id: &str, phase: &str| AllocationRecord {
            allocation_id: id.into(),
            runner_id: "runner-cnb-linux-x64-01".into(),
            provider_id: "provider_cnb".into(),
            spec_id: "linux-x64".into(),
            resource_id: None,
            gitea_job_id: Some(1),
            gitea_runner_name: None,
                gitea_url: None,
            assigned_gitea_job_id: None,
            assignment_identity: None,
            create_op_id: format!("op-{id}"),
            release_op_id: None,
            session_phase: phase.into(),
            started_at: now_iso(),
            finished_at: None,
        };
        let requesting = mk("alloc-1", "requesting");
        let executing = mk("alloc-2", "executing");
        let releasing = mk("alloc-3", "releasing");
        let unresolved = mk("alloc-4", "unresolved_uncertain");

        // Active requesting/executing allocation blocks a second allocation on the same runner
        assert!(runner_has_blocking_open_allocation(&[requesting], "runner-cnb-linux-x64-01"));
        assert!(runner_has_blocking_open_allocation(&[executing], "runner-cnb-linux-x64-01"));
        // Releasing and unresolved allocations still own capacity until safely closed.
        for phase in ["releasing", "uncertain", "unresolved_uncertain", "future_unknown"] {
            assert!(runner_has_blocking_open_allocation(
                &[mk("alloc-pending", phase)],
                "runner-cnb-linux-x64-01"
            ));
        }
        assert!(runner_has_blocking_open_allocation(&[releasing, unresolved], "runner-cnb-linux-x64-01"));
        assert!(!runner_has_blocking_open_allocation(&[mk("alloc-closed", "closed")], "runner-cnb-linux-x64-01"));
    }
}
