//! Cluster's allocation ledger. Only Provider records/receipts prove execution
//! and resource facts; Cluster owns intent, capacity policy and accounting.
use crate::gitea_client::normalize_gitea_url;
use crate::reconciler::ClusterConfig;
use crate::service::{now_iso, ClusterService};
use atelier_sdk::DomainRequestError;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::time::Duration;

pub(crate) const RUNNER_CONTRACT: u64 = 1;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AllocationPlatform {
    pub os: String,
    pub arch: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AllocationRecord {
    pub allocation_id: String,
    pub runner_id: String,
    pub provider_id: String,
    pub spec_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub platform: Option<AllocationPlatform>,
    pub resource_id: Option<String>,
    pub gitea_runner_name: Option<String>,
    pub gitea_url: Option<String>,
    pub gitea_runner_id: Option<u64>,
    pub labels: Vec<String>,
    pub create_op_id: String,
    pub create_authorized: bool,
    pub start_authorized: bool,
    pub release_op_id: Option<String>,
    pub stop_mode: Option<StopMode>,
    pub cleanup_pending: bool,
    pub session_phase: String,
    pub started_at: String,
    pub finished_at: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StopMode {
    Graceful,
    HardLimit,
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum ReleaseCause {
    ProviderHardLimit,
    IdleGraceful,
    NeverStarted,
}

impl AllocationRecord {
    pub(crate) fn before_start(&self) -> bool {
        !self.start_authorized && matches!(self.session_phase.as_str(), "requesting" | "uncertain")
    }

    pub(crate) fn owns(&self, row: &Value) -> bool {
        row["runner_contract"].as_u64() == Some(RUNNER_CONTRACT)
            && row["client_ref"].as_str() == Some(self.allocation_id.as_str())
            && row["spec_id"].as_str() == Some(self.spec_id.as_str())
            && row["resource_id"].as_str().is_some_and(|rid| {
                !rid.is_empty() && self.resource_id.as_deref().is_none_or(|existing| rid == existing)
            })
            && row["runner_runtime"]["operations"]["create"]["id"].as_str() == Some(self.create_op_id.as_str())
    }

    pub(crate) fn waiting_for_registration(row: &Value) -> bool {
        let rt = &row["runner_runtime"];
        row["runner_contract"].as_u64() == Some(RUNNER_CONTRACT)
            && matches!(row["state"].as_str(), Some("creating" | "starting" | "ready"))
            && rt["phase"].as_str() == Some("registering")
            && rt["registration_accepted"].as_bool() == Some(true)
            && rt["gitea_runner_id"].is_null()
            && rt["operations"]["stop"].is_null()
            && rt["operations"]["release"].is_null()
    }

    pub(crate) fn owns_waiting_registration(&self, row: &Value) -> bool {
        self.session_phase == "executing" && self.start_authorized
            && self.resource_id.is_some() && self.gitea_runner_id.is_none()
            && self.owns(row) && Self::waiting_for_registration(row)
            && row["runner_runtime"]["operations"]["start"]["id"].as_str()
                == Some(format!("op-start-{}", self.allocation_id).as_str())
            && row["runner_runtime"]["target"]["name"].as_str() == self.gitea_runner_name.as_deref()
            && row["runner_runtime"]["target"]["url"].as_str().map(normalize_gitea_url).as_deref()
                == self.gitea_url.as_deref()
    }

    fn project_identity(&mut self, row: &Value) -> bool {
        let rt = &row["runner_runtime"];
        if let Some(id) = rt["gitea_runner_id"].as_u64() {
            if id == 0 || self.gitea_runner_id.is_some_and(|old| old != id)
                || rt["target"]["name"].as_str() != self.gitea_runner_name.as_deref()
                || rt["target"]["url"].as_str().map(normalize_gitea_url).as_deref() != self.gitea_url.as_deref()
            {
                return false;
            }
            self.gitea_runner_id = Some(id);
        }
        true
    }

    fn terminal_host_release_plan(&self, row: &Value) -> Option<Self> {
        if !self.owns(row)
            || row["lifecycle_mode"] != "ephemeral"
            || row["runner_runtime"]["operations"]["start"]["id"].as_str()
                != Some(format!("op-start-{}", self.allocation_id).as_str())
            || row["runner_runtime"]["gitea_runner_id"].as_u64() != self.gitea_runner_id
            || row["runner_runtime"]["target"]["name"].as_str() != self.gitea_runner_name.as_deref()
            || row["runner_runtime"]["target"]["url"].as_str().map(normalize_gitea_url).as_deref()
                != self.gitea_url.as_deref()
        {
            return None;
        }
        let mut next = self.clone();
        // The existing provider hard-stop transport cancels only this exact host.
        // Graceful alone cannot stop an already-approved CircleCI host.
        next.stop_mode = (!Self::terminal(row)).then_some(StopMode::HardLimit);
        next.session_phase = "releasing".into();
        next.release_op_id = Some(format!("op-rel-{}", next.allocation_id));
        Some(next)
    }

    fn terminal(row: &Value) -> bool {
        matches!(row["runner_runtime"]["phase"].as_str(), Some("exited" | "never_started"))
    }
}

fn definitive_rejection(err: &DomainRequestError) -> bool {
    err.status == "execution_failed" && matches!(err.data["error"]["code"].as_str(),
        Some("capacity_unavailable" | "not_found" | "disabled" | "not_supported" | "invalid_request"))
}

impl ClusterService {
    async fn provider_rpc(
        &self, allocation: &AllocationRecord, action: &str, ty: &str, mut data: Value,
    ) -> Result<Value, DomainRequestError> {
        data["runner_contract"] = json!(RUNNER_CONTRACT);
        data["client_ref"] = json!(allocation.allocation_id);
        data["resource_id"] = json!(allocation.resource_id);
        self.sdk.request(
            &format!("{}.{action}", allocation.provider_id), ty, json!({}), data,
            Some(Duration::from_secs(20)),
        ).await.map(|receipt| receipt.data)
    }

    pub(crate) async fn create_capacity_resource(&self, a: &mut AllocationRecord) -> bool {
        let first = !a.create_authorized;
        if first {
            a.create_authorized = true;
            if !self.persist_allocation(a).await { return false; }
        }
        let call = self.provider_rpc(a, "create_resource", "CreateResource", json!({
            "spec_id": a.spec_id, "operation_id": a.create_op_id,
        })).await;
        match call {
            Ok(row) if a.owns(&row) => {
                a.resource_id = row["resource_id"].as_str().map(str::to_owned);
                self.persist_allocation(a).await
            }
            Err(err) if first && definitive_rejection(&err) && a.session_phase == "requesting" => {
                self.runtime.lock().await.spec_failure_cooldowns.insert(
                    (a.provider_id.clone(), a.spec_id.clone()), tokio::time::Instant::now() + Duration::from_secs(15));
                a.session_phase = "closed".into();
                a.finished_at = Some(now_iso());
                self.persist_allocation(a).await;
                false
            }
            _ => {
                if a.session_phase == "requesting" {
                    a.session_phase = "uncertain".into();
                    self.persist_allocation(a).await;
                }
                false
            }
        }
    }

    pub(crate) async fn start_capacity_resource(&self, a: &mut AllocationRecord, cfg: &ClusterConfig) -> bool {
        if a.resource_id.is_none()
            || a.gitea_url.as_deref() != Some(normalize_gitea_url(&cfg.gitea_url).as_str())
        { return false; }
        if !a.start_authorized {
            a.start_authorized = true;
            a.session_phase = "executing".into();
            if !self.persist_allocation(a).await { return false; }
        }
        let Ok(row) = self.provider_rpc(a, "start_resource", "StartResource", json!({
            "operation_id": format!("op-start-{}", a.allocation_id),
            "registration_token": cfg.default_registration_token, "admin_api_token": cfg.admin_api_token,
            "runner": {"url": a.gitea_url, "name": a.gitea_runner_name, "labels": a.labels, "mode": "ephemeral"},
        })).await else { return false; };
        a.owns(&row) && a.project_identity(&row) && self.persist_allocation(a).await
    }

    pub(crate) async fn release_owned_capacity(
        &self, runner: &str, id: &str, cause: ReleaseCause,
    ) -> bool {
        let _guard = self.state_lock.lock().await;
        let Ok(Some(mut a)) = self.load_allocation(id).await else { return false; };
        if a.runner_id != runner { return false; }
        if matches!(a.session_phase.as_str(), "closed" | "releasing") { return true; }
        if matches!(cause, ReleaseCause::NeverStarted) && !a.before_start() { return false; }
        a.stop_mode = match cause {
            ReleaseCause::ProviderHardLimit => Some(StopMode::HardLimit),
            ReleaseCause::IdleGraceful => Some(StopMode::Graceful),
            _ => None,
        };
        a.session_phase = "releasing".into();
        a.release_op_id = Some(format!("op-rel-{}", a.allocation_id));
        self.persist_allocation(&a).await
    }

    /// Called under the state lock after a complete Gitea snapshot proved
    /// that neither the exact native Runner nor a possible live claim remains.
    pub(crate) async fn plan_terminal_host_stop(&self, a: &mut AllocationRecord) -> Result<bool, ()> {
        if !self.has_owned_terminal_job(a).await.map_err(|_| ())? {
            return Ok(false);
        }
        let Some(row) = self.find_created_resource(a).await.map_err(|_| ())? else {
            return Err(());
        };
        let Some(next) = a.terminal_host_release_plan(&row) else {
            return Err(());
        };
        if !self.persist_allocation(&next).await {
            return Err(());
        }
        *a = next;
        let _ = self.sdk.log("INFO", "Reclaiming owned host after completed job and retired Runner",
            json!({"allocation_id":a.allocation_id,"runner_id":a.gitea_runner_id})).await;
        Ok(true)
    }

    pub(crate) async fn retry_pending_releases_and_uncertain(&self) {
        let _guard = self.state_lock.lock().await;
        let Ok(cfg) = self.load_config().await else { return; };
        let Ok(open) = self.load_allocations_by_phases(&["requesting", "uncertain", "executing", "releasing"]).await else { return; };
        for mut a in open {
            if a.resource_id.is_none() {
                if !a.create_authorized {
                    a.session_phase = "closed".into();
                    a.finished_at = Some(now_iso());
                    self.persist_allocation(&a).await;
                    continue;
                }
                match self.find_created_resource(&a).await {
                    Ok(Some(row)) if a.owns(&row) => {
                        a.resource_id = row["resource_id"].as_str().map(str::to_owned);
                        if !self.persist_allocation(&a).await { continue; }
                    }
                    Ok(None) if a.gitea_url.as_deref() == Some(normalize_gitea_url(&cfg.gitea_url).as_str()) => {
                        // Potential late effect: the Provider deduplicates by the
                        // original allocation and create operation. Never send a fresh ID.
                        if !self.create_capacity_resource(&mut a).await { continue; }
                    }
                    _ => continue,
                }
            }
            let Ok(Some(row)) = self.find_created_resource(&a).await else { continue; };
            if !a.owns(&row) { continue; }
            let old = a.gitea_runner_id;
            if !a.project_identity(&row) { continue; }
            if Self::close_if_released(&mut a, &row) {
                let _ = self.retain_confirmed_release(&a, &row).await;
                if self.persist_allocation(&a).await {
                    // The release receipt may never have arrived. The durable
                    // provider fact closed the slot; recalculate capacity once.
                    self.request_reconcile();
                }
                continue;
            }
            if a.session_phase != "releasing"
                && (AllocationRecord::terminal(&row) || !a.start_authorized
                    || matches!(row["runner_runtime"]["phase"].as_str(), Some("reserved" | "registration_unknown")))
            {
                if a.start_authorized && !AllocationRecord::terminal(&row) {
                    a.stop_mode = Some(StopMode::Graceful);
                }
                a.session_phase = "releasing".into();
                a.release_op_id = Some(format!("op-rel-{}", a.allocation_id));
                if !self.persist_allocation(&a).await { continue; }
            } else if old != a.gitea_runner_id && !self.persist_allocation(&a).await { continue; }
            if a.session_phase == "releasing" {
                self.advance_release(a, &row, &cfg).await;
            }
        }
        let Ok(obligations) = self.sdk.storage_query(json!({
            "category":"allocation", "filter":{"cleanup_pending":true}, "limit":u32::MAX,
        })).await else { return; };
        let Ok(obligations) = crate::service::parse_rows_strict::<AllocationRecord>(
            &obligations, "Provider cleanup references", true) else { return; };
        for a in obligations.into_iter().filter(|a| a.session_phase == "closed") {
            if let Ok(Some(row)) = self.find_created_resource(&a).await {
                if a.owns(&row) { self.advance_release(a, &row, &cfg).await; }
            }
        }
    }

    fn close_if_released(a: &mut AllocationRecord, row: &Value) -> bool {
        if row["state"].as_str() != Some("released") || !AllocationRecord::terminal(row)
            || row["runner_runtime"]["operations"]["release"]["id"].as_str() != a.release_op_id.as_deref()
            || a.release_op_id.is_none()
        { return false; }
        a.session_phase = "closed".into();
        a.finished_at.get_or_insert_with(now_iso);
        a.cleanup_pending = !matches!(row["runner_runtime"]["cleanup"].as_str(), Some("none" | "complete"));
        true
    }

    async fn advance_release(&self, mut a: AllocationRecord, row: &Value, cfg: &ClusterConfig) {
        if a.gitea_url.as_deref() != Some(normalize_gitea_url(&cfg.gitea_url).as_str()) { return; }
        if !AllocationRecord::terminal(row) {
            let mode = a.stop_mode.or_else(|| (!a.start_authorized).then_some(StopMode::Graceful));
            let Some(mode) = mode else { return; };
            let Ok(stop) = self.provider_rpc(&a, "stop_resource", "StopResource", json!({
                "operation_id": format!("op-stop-{}", a.allocation_id), "mode": mode,
            })).await else { return; };
            if !a.owns(&stop) || !a.project_identity(&stop) || !AllocationRecord::terminal(&stop) {
                return;
            }
        }
        let Some(op) = a.release_op_id.as_deref() else { return; };
        if let Ok(result) = self.provider_rpc(&a, "release_resource", "ReleaseResource", json!({
            "operation_id": op, "admin_api_token": cfg.admin_api_token,
        })).await {
            let was_closed = a.session_phase == "closed";
            let pending = a.cleanup_pending;
            let runner_id = a.gitea_runner_id;
            if a.owns(&result) && a.project_identity(&result) && Self::close_if_released(&mut a, &result)
                && (!was_closed || pending != a.cleanup_pending || runner_id != a.gitea_runner_id)
                && self.persist_allocation(&a).await
            {
                let _ = self.retain_confirmed_release(&a, &result).await;
                self.notify_changed("allocation", Some(&format!("alloc:{}", a.allocation_id))).await;
                if !was_closed { self.request_reconcile(); }
            }
        }
    }
}


#[cfg(test)]
mod tests {
    use super::*;

    fn allocation() -> AllocationRecord {
        serde_json::from_value(json!({
            "allocation_id":"a", "runner_id":"a", "provider_id":"provider_test", "spec_id":"a",
            "resource_id":"r", "gitea_runner_name":"rm-a", "gitea_url":"https://git.test", "labels":[],
            "create_op_id":"c", "create_authorized":true, "start_authorized":true,
            "release_op_id":"rel", "cleanup_pending":false, "session_phase":"releasing", "started_at":"time"
        })).unwrap()
    }

    fn evidence() -> Value {
        json!({"client_ref":"a", "resource_id":"r", "spec_id":"a", "runner_contract":1, "state":"released",
            "runner_runtime":{"phase":"exited", "cleanup":"pending", "gitea_runner_id":12,
                "target":{"url":"https://git.test", "name":"rm-a"},
                "operations":{"create":{"id":"c"}, "release":{"id":"rel"}}}})
    }

    #[test]
    fn retired_runner_plan_only_targets_the_exact_one_shot_host() {
        let a: AllocationRecord = serde_json::from_value(json!({
            "allocation_id":"a","runner_id":"a","provider_id":"provider_circleci","spec_id":"linux-x64",
            "resource_id":"resource-a","gitea_url":"https://gitea.example","gitea_runner_id":589,
            "gitea_runner_name":"rm-a","create_op_id":"op-cr-a","create_authorized":true,
            "start_authorized":true,"labels":[],"cleanup_pending":false,"session_phase":"executing",
            "started_at":"2026-12-10T21:16:08Z"
        })).unwrap();
        let mut row = json!({
            "runner_contract":RUNNER_CONTRACT,"lifecycle_mode":"ephemeral","client_ref":"a",
            "spec_id":"linux-x64","resource_id":"resource-a",
            "runner_runtime":{"phase":"running","gitea_runner_id":589,
                "target":{"name":"rm-a","url":"https://gitea.example"},
                "operations":{"create":{"id":"op-cr-a"},"start":{"id":"op-start-a"}}}
        });
        let plan = a.terminal_host_release_plan(&row).unwrap();
        assert_eq!(plan.session_phase, "releasing");
        assert_eq!(plan.release_op_id.as_deref(), Some("op-rel-a"));
        assert_eq!(plan.stop_mode, Some(StopMode::HardLimit));
        row["runner_runtime"]["phase"] = json!("exited");
        assert!(a.terminal_host_release_plan(&row).unwrap().stop_mode.is_none());
        row["runner_runtime"]["gitea_runner_id"] = json!(590);
        assert!(a.terminal_host_release_plan(&row).is_none());
        row["runner_runtime"]["gitea_runner_id"] = json!(589);
        row["resource_id"] = json!("different-cloud-host");
        assert!(a.terminal_host_release_plan(&row).is_none());
    }

    #[test]
    fn receipt_cannot_close_another_allocator_or_an_unknown_release() {
        let a=allocation();
        let mut wrong=evidence();
        wrong["client_ref"]=json!("another");
        assert!(!a.owns(&wrong));
        let mut pending=evidence();
        pending["runner_runtime"]["phase"]=json!("stopping");
        assert!(!ClusterService::close_if_released(&mut allocation(), &pending));
        let mut late=evidence();
        late["runner_runtime"]["operations"]["release"]["id"]=json!("not-this-operation");
        assert!(!ClusterService::close_if_released(&mut allocation(), &late));
    }

    #[test]
    fn waiting_registration_requires_exact_accepted_start_and_ownership() {
        let mut a = allocation();
        a.session_phase = "executing".into();
        let mut row = evidence();
        row["state"] = json!("creating");
        let rt = &mut row["runner_runtime"];
        rt["phase"] = json!("registering");
        rt["registration_accepted"] = json!(true);
        rt["operations"].as_object_mut().unwrap().remove("release");
        rt.as_object_mut().unwrap().remove("gitea_runner_id");
        rt["operations"]["start"]["id"] = json!("op-start-a");
        assert!(a.owns_waiting_registration(&row));
        for (path, replacement) in [
            ("/runner_runtime/registration_accepted", json!(false)),
            ("/runner_runtime/phase", json!("registration_unknown")),
            ("/runner_runtime/operations/start/id", json!("wrong-start")),
            ("/runner_runtime/target/name", json!("other-runner")),
            ("/resource_id", json!("some-other-resource")),
        ] {
            let mut wrong = row.clone();
            *wrong.pointer_mut(path).unwrap() = replacement;
            assert!(!a.owns_waiting_registration(&wrong), "{path}");
        }
    }

    #[test]
    fn compute_closes_before_identity_cleanup_without_job_terminal_input() {
        let mut a=allocation();
        let row=evidence();
        assert!(a.owns(&row) && a.project_identity(&row));
        assert!(ClusterService::close_if_released(&mut a, &row));
        assert_eq!(a.session_phase,"closed");
        assert!(a.cleanup_pending);
        assert_eq!(a.gitea_runner_id,Some(12));
        let mut conflict=row;
        conflict["runner_runtime"]["gitea_runner_id"]=json!(13);
        assert!(!a.project_identity(&conflict));
        assert_eq!(a.gitea_runner_id,Some(12));
    }
}
