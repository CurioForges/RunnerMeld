//! Allocation ledger model, pure lifecycle predicates, local task execution,
//! two-phase release, uncertain creation recovery, and hard-limit forced release.

use crate::gitea_client::GiteaRunner;
use crate::reconciler::RunnerRecord;
use crate::service::{extract_rows, now_iso, ClusterService};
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

/// Returns true when a `create_resource` error cannot prove the provider never created a remote instance
/// (e.g. local timeout, transport drop, or provider explicitly reporting an uncertain state).
pub fn is_uncertain_create_error(error: &DomainRequestError) -> bool {
    if error.status == "execution_failed" {
        return error.data["error"]["code"].as_str() == Some("uncertain");
    }
    true
}

/// Guards against Gitea `in_progress` pagination drift: if the unique ephemeral runner is still
/// reported as `busy` by Gitea, do NOT treat the missing job ID in a paginated snapshot as finished.
pub fn runner_confirms_job_still_busy(
    registered_name: Option<&str>,
    runners_by_name: &HashMap<&str, &GiteaRunner>,
) -> bool {
    registered_name
        .and_then(|name| runners_by_name.get(name))
        .is_some_and(|runner| runner.busy)
}

/// Detects an ephemeral cloud runner that registered, executed an ultra-short job (< poll interval),
/// and already exited (`status == "offline"` and `!busy`) while queued demand still exists.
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
    pub assigned_gitea_job_id: Option<u64>,
    pub create_op_id: String,
    pub release_op_id: Option<String>,
    pub session_phase: String,
    pub started_at: String,
    pub finished_at: Option<String>,
}

impl AllocationRecord {
    pub fn owns_retired_runner(&self, runner: &GiteaRunner) -> bool {
        self.provider_id != "provider_local"
            && self.session_phase == "closed"
            && self.gitea_job_id.is_some()
            && self.gitea_runner_name.as_deref() == Some(runner.name.as_str())
    }

    pub fn registered_runner_name(&self, runner: Option<&RunnerRecord>) -> Option<String> {
        if let Some(name) = &self.gitea_runner_name {
            return Some(name.clone());
        }
        // Allocations created before the unique name was persisted used this format.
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

impl ClusterService {
    /// Invoked when a native `act_runner` picks up a Gitea Actions job.
    /// Executes the on-demand compute session flow: write-ahead allocation ->
    /// `provider.create_resource` -> wait `ready` -> `provider.acquire_access`.
    pub async fn handle_task_started(&self, runner_id: &str, trigger_line: &str) {
        let (alloc, provider_id, spec_id, acquire_timeout) = {
            let mut st = self.state.lock().await;
            let Some(rec) = st.runners.get_mut(runner_id) else {
                return;
            };
            if rec.active_allocation_id.is_some() {
                return;
            }
            let alloc_id = format!("alloc-{}", &Uuid::new_v4().to_string()[..8]);
            let create_op_id = format!("op-cr-{alloc_id}");
            let alloc = AllocationRecord {
                allocation_id: alloc_id.clone(),
                runner_id: runner_id.to_string(),
                provider_id: rec.provider_id.clone(),
                spec_id: rec.spec_id.clone(),
                resource_id: None,
                gitea_job_id: None,
                gitea_runner_name: None,
                assigned_gitea_job_id: None,
                create_op_id,
                release_op_id: None,
                session_phase: "requesting".to_string(),
                started_at: now_iso(),
                finished_at: None,
            };
            let pid = rec.provider_id.clone();
            let sid = rec.spec_id.clone();
            let acq_timeout = rec.acquire_timeout_seconds.max(30);

            if !self.persist_allocation(&alloc).await {
                let _ = self
                    .sdk
                    .log(
                        "ERROR",
                        &format!("[{runner_id}] Aborting create_resource: failed to persist allocation {alloc_id}"),
                        json!({}),
                    )
                    .await;
                return;
            }
            rec.daemon_state = "online_busy".to_string();
            rec.matrix_state = "busy".to_string();
            rec.constrained_reason = None;
            rec.active_allocation_id = Some(alloc_id.clone());
            rec.updated_at = now_iso();
            let rec_snap = rec.clone();
            st.allocations.insert(alloc_id.clone(), alloc.clone());

            self.persist_runner_best_effort(&rec_snap).await;
            (alloc, pid, sid, acq_timeout)
        };

        let _ = self
            .sdk
            .log(
                "INFO",
                &format!(
                    "[{runner_id}] Gitea dispatched job ({trigger_line}); requesting {provider_id}/{spec_id} ({})",
                    alloc.allocation_id
                ),
                json!({}),
            )
            .await;
        self.notify_changed("runner", Some(&format!("runner:{runner_id}"))).await;
        let _ = self.run_reconcile().await;

        let deadline = tokio::time::Instant::now() + Duration::from_secs(acquire_timeout);
        let mut resource_id: Option<String> = None;
        let mut create_uncertain = false;
        loop {
            {
                let st = self.state.lock().await;
                if let Some(a) = st.allocations.get(&alloc.allocation_id) {
                    if matches!(a.session_phase.as_str(), "releasing" | "uncertain" | "closed") {
                        return;
                    }
                }
            }

            let create_res = self
                .sdk
                .request(
                    &format!("{provider_id}.create_resource"),
                    "CreateResource",
                    json!({}),
                    json!({
                        "operation_id": alloc.create_op_id,
                        "client_ref": alloc.allocation_id,
                        "spec_id": spec_id,
                    }),
                    Some(Duration::from_secs(15)),
                )
                .await;

            match create_res {
                Ok(resp) => {
                    resource_id = resp
                        .data
                        .get("resource_id")
                        .and_then(Value::as_str)
                        .map(ToString::to_string);
                    break;
                }
                Err(e) => {
                    let err_text = e.to_string();
                    let is_capacity_wait = err_text.contains("capacity_unavailable");
                    if is_capacity_wait && tokio::time::Instant::now() < deadline {
                        {
                            let mut st = self.state.lock().await;
                            if let Some(a) = st.allocations.get_mut(&alloc.allocation_id) {
                                if !matches!(
                                    a.session_phase.as_str(),
                                    "waiting_capacity" | "releasing" | "uncertain" | "closed"
                                ) {
                                    a.session_phase = "waiting_capacity".to_string();
                                    let _ = self.persist_allocation(a).await;
                                }
                            }
                        }
                        self.notify_changed("allocation", Some(&format!("alloc:{}", alloc.allocation_id)))
                            .await;
                        tokio::time::sleep(Duration::from_secs(2)).await;
                        continue;
                    }
                    create_uncertain = is_uncertain_create_error(&e);
                    let _ = self
                        .sdk
                        .log("WARN", &format!("[{runner_id}] create_resource failed: {err_text}"), json!({}))
                        .await;
                    break;
                }
            }
        }

        let Some(res_id) = resource_id else {
            if create_uncertain {
                self.handle_uncertain_create_failure(
                    runner_id,
                    &alloc.allocation_id,
                    "create_resource timed out or returned uncertain error",
                )
                .await;
            } else {
                self.handle_task_finished(runner_id, Some(&alloc.allocation_id), "create_resource failed")
                    .await;
            }
            return;
        };

        if !self.bind_created_resource(&alloc.allocation_id, &res_id, None).await {
            return;
        }

        // Poll store_provider_<id> until resource reaches `ready`
        for _ in 0..40 {
            {
                let st = self.state.lock().await;
                if let Some(a) = st.allocations.get(&alloc.allocation_id) {
                    if matches!(a.session_phase.as_str(), "releasing" | "uncertain" | "closed") {
                        break;
                    }
                }
            }
            if let Ok(q) = self
                .sdk
                .storage_query(json!({ "domain": provider_id, "record_id": format!("res:{res_id}"), "limit": 1 }))
                .await
            {
                let state = extract_rows(&q)
                    .first()
                    .and_then(|r| r.get("state"))
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                if state == "ready" {
                    let _ = self
                        .sdk
                        .request(
                            &format!("{provider_id}.acquire_access"),
                            "AcquireResourceAccess",
                            json!({}),
                            json!({ "resource_id": res_id }),
                            Some(Duration::from_secs(10)),
                        )
                        .await;
                    let mut st = self.state.lock().await;
                    if let Some(a) = st.allocations.get_mut(&alloc.allocation_id) {
                        if a.session_phase == "requesting" {
                            a.session_phase = "executing".to_string();
                            let _ = self.persist_allocation(a).await;
                        }
                    }
                    let _ = self
                        .sdk
                        .log(
                            "INFO",
                            &format!("[{runner_id}] Resource {res_id} ready & access acquired; executing job"),
                            json!({}),
                        )
                        .await;
                    self.notify_changed("allocation", Some(&format!("alloc:{}", alloc.allocation_id)))
                        .await;
                    break;
                }
                if state == "failed" || state == "released" {
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }

    /// Single transition helper for marking an allocation `uncertain` under the state lock.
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

    /// Called under the state lock so a late create receipt and job completion agree on who releases.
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
                let mut st = self.state.lock().await;
                if let Some(current) = st.allocations.get_mut(&allocation.allocation_id) {
                    let mut closed = current.clone();
                    closed.session_phase = "closed".to_string();
                    closed.finished_at = Some(now_iso());
                    if self.persist_allocation(&closed).await {
                        *current = closed;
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

    /// Binds a create receipt, or hands it to release if the job ended while the request was in flight.
    pub async fn bind_created_resource(&self, allocation_id: &str, resource_id: &str, phase: Option<&str>) -> bool {
        let pending_release = {
            let mut st = self.state.lock().await;
            let Some(allocation) = st.allocations.get_mut(allocation_id) else {
                return false;
            };
            if matches!(allocation.session_phase.as_str(), "releasing" | "uncertain" | "closed") {
                self.prepare_allocation_release(allocation, Some(resource_id)).await
            } else {
                let mut next = allocation.clone();
                next.resource_id = Some(resource_id.to_string());
                if let Some(phase) = phase {
                    next.session_phase = phase.to_string();
                }
                if !self.persist_allocation(&next).await {
                    return false;
                }
                *allocation = next;
                return true;
            }
        };
        if let Some(allocation) = pending_release {
            self.release_allocation_resource(allocation).await;
        }
        false
    }

    /// Transitions an allocation whose `create_resource` timed out / dropped into `uncertain`
    /// (or straight into `releasing` if the provider already persisted a resource).
    pub async fn handle_uncertain_create_failure(&self, runner_id: &str, allocation_id: &str, reason: &str) {
        let pending_release = {
            let mut st = self.state.lock().await;
            if let Some(runner) = st.runners.get_mut(runner_id) {
                self.detach_runner_allocation(runner, allocation_id).await;
            }
            let Some(allocation) = st.allocations.get_mut(allocation_id) else {
                return;
            };
            if matches!(allocation.session_phase.as_str(), "releasing" | "closed") {
                return;
            }
            match self.find_created_resource(allocation).await {
                Ok(Some(resource)) => {
                    if let Some(rid) = resource.get("resource_id").and_then(Value::as_str) {
                        self.prepare_allocation_release(allocation, Some(rid)).await
                    } else {
                        let _ = self.mark_allocation_uncertain(allocation).await;
                        None
                    }
                }
                Ok(None) | Err(_) => {
                    let _ = self.mark_allocation_uncertain(allocation).await;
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

        let _ = self.run_reconcile().await;
        self.notify_changed("runner", Some(&format!("runner:{runner_id}"))).await;
    }

    /// Periodically retries allocations stuck in `releasing` (preserving the same `release_op_id`)
    /// and reconciles `uncertain` creations against `store_provider_*` until a terminal state is proven.
    pub async fn retry_pending_releases_and_uncertain(&self) {
        let pending: Vec<AllocationRecord> = {
            let st = self.state.lock().await;
            st.allocations
                .values()
                .filter(|a| matches!(a.session_phase.as_str(), "releasing" | "uncertain"))
                .cloned()
                .collect()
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
                    let mut st = self.state.lock().await;
                    match st.allocations.get_mut(&alloc.allocation_id) {
                        Some(current) if current.session_phase == "releasing" => {
                            self.prepare_allocation_release(current, recovered_id).await
                        }
                        _ => None,
                    }
                };
                if let Some(to_release) = pending_release {
                    self.release_allocation_resource(to_release).await;
                }
            } else if alloc.session_phase == "uncertain" {
                let recovered = match self.find_created_resource(&alloc).await {
                    Ok(resource) => resource,
                    Err(_) => continue,
                };
                if let Some(rid) = recovered.as_ref().and_then(|r| r.get("resource_id")).and_then(Value::as_str) {
                    let pending_release = {
                        let mut st = self.state.lock().await;
                        if let Some(runner) = st.runners.get_mut(&alloc.runner_id) {
                            self.detach_runner_allocation(runner, &alloc.allocation_id).await;
                        }
                        match st.allocations.get_mut(&alloc.allocation_id) {
                            Some(current) if current.session_phase == "uncertain" => {
                                self.prepare_allocation_release(current, Some(rid)).await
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
                } else if alloc.is_uncertain_expired(now, UNCERTAIN_CREATE_GRACE_SECS) {
                    let closed_id = {
                        let mut st = self.state.lock().await;
                        if let Some(current) = st.allocations.get_mut(&alloc.allocation_id) {
                            if current.session_phase == "uncertain" {
                                let mut closed = current.clone();
                                closed.session_phase = "closed".to_string();
                                closed.finished_at = Some(now_iso());
                                if self.persist_allocation(&closed).await {
                                    *current = closed;
                                    Some(alloc.allocation_id.clone())
                                } else {
                                    None
                                }
                            } else {
                                None
                            }
                        } else {
                            None
                        }
                    };
                    if let Some(aid) = closed_id {
                        let _ = self
                            .sdk
                            .log(
                                "INFO",
                                &format!(
                                    "Uncertain allocation {aid} expired after {UNCERTAIN_CREATE_GRACE_SECS}s with no provider resource; closed"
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

    pub async fn detach_runner_allocation(&self, runner: &mut RunnerRecord, allocation_id: &str) {
        if runner.active_allocation_id.as_deref() == Some(allocation_id) {
            runner.active_allocation_id = None;
            runner.daemon_state = "online_idle".to_string();
            runner.updated_at = now_iso();
            self.persist_runner_best_effort(runner).await;
        }
    }

    /// Releases the bound compute resource and reconciles runner back to idle/offline.
    pub async fn handle_task_finished(&self, runner_id: &str, allocation_id: Option<&str>, trigger_line: &str) {
        let release_ctx = {
            let mut st = self.state.lock().await;
            let Some(rec) = st.runners.get_mut(runner_id) else {
                return;
            };
            let Some(alloc_id) = rec.active_allocation_id.clone() else {
                return;
            };
            if allocation_id.is_some_and(|expected| expected != alloc_id) {
                return;
            }
            self.detach_runner_allocation(rec, &alloc_id).await;

            if let Some(allocation) = st.allocations.get_mut(&alloc_id) {
                let recovered = if allocation.resource_id.is_none() && allocation.gitea_job_id.is_some() {
                    self.find_created_resource(allocation).await
                } else {
                    Ok(None)
                };
                match recovered {
                    Ok(resource) => {
                        let recovered_id = resource
                            .as_ref()
                            .and_then(|row| row.get("resource_id"))
                            .and_then(Value::as_str);
                        self.prepare_allocation_release(allocation, recovered_id).await
                    }
                    Err(_) => None,
                }
            } else {
                None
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

        let _ = self.run_reconcile().await;
        self.notify_changed("runner", Some(&format!("runner:{runner_id}"))).await;
    }

    /// Immediately detaches and releases an active allocation when its provider/spec reaches `hard_limit`.
    /// Preserves the runner's `offline_supply`/`offline` state and does NOT re-enter `run_reconcile`.
    pub async fn force_release_hard_stop_allocation(&self, runner_id: &str, allocation_id: &str) {
        let pending_release = {
            let mut st = self.state.lock().await;
            if let Some(runner) = st.runners.get_mut(runner_id) {
                if runner.active_allocation_id.as_deref() == Some(allocation_id) {
                    runner.active_allocation_id = None;
                    runner.updated_at = now_iso();
                    let snap = runner.clone();
                    self.persist_runner_best_effort(&snap).await;
                }
            }
            let Some(allocation) = st.allocations.get_mut(allocation_id) else {
                return;
            };
            if matches!(allocation.session_phase.as_str(), "releasing" | "closed") {
                return;
            }
            if allocation.resource_id.is_some() {
                self.prepare_allocation_release(allocation, None).await
            } else {
                match self.find_created_resource(allocation).await {
                    Ok(Some(resource)) => {
                        if let Some(rid) = resource.get("resource_id").and_then(Value::as_str) {
                            self.prepare_allocation_release(allocation, Some(rid)).await
                        } else {
                            let _ = self.mark_allocation_uncertain(allocation).await;
                            None
                        }
                    }
                    Ok(None) if matches!(allocation.session_phase.as_str(), "requesting" | "waiting_capacity") => {
                        let _ = self.mark_allocation_uncertain(allocation).await;
                        None
                    }
                    Ok(None) => self.prepare_allocation_release(allocation, None).await,
                    Err(_) => {
                        let _ = self.mark_allocation_uncertain(allocation).await;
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
            json!({"error": {"code": "quota_exceeded", "retryable": false}}),
        )));
        assert!(!is_uncertain_create_error(&err(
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
}
