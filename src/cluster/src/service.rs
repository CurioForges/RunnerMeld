//! Core `ClusterService` state container, bootstrap recovery, and single-source
//! kernel storage/notification helpers.
//!
//! All reads and writes to `store_cluster` (and read-only queries to `store_provider_*`)
//! flow through this module so error handling, `limit` bounds, and record schemas stay
//! strictly consistent across handlers and background loops.

use crate::allocation::AllocationRecord;
use crate::daemon_manager::{DaemonEvent, DaemonManager};
use crate::peer_watcher::{extract_observed_domain_states, PeerRegistrationTracker, PeerTransition};
use crate::reconciler::{build_settings_schema, ClusterConfig, RunnerRecord};
use atelier_sdk::{AtelierDomain, DomainExecutionFailed, DomainRequestError};
use chrono::Utc;
use serde_json::{json, Value};
use std::{collections::HashMap, time::Duration};
use tokio::sync::{
    mpsc::{unbounded_channel, UnboundedReceiver, UnboundedSender},
    Mutex,
};

pub fn now_iso() -> String {
    Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

pub fn fail(code: &str, message: impl Into<String>, retryable: bool) -> DomainExecutionFailed {
    DomainExecutionFailed(json!({
        "error": {
            "code": code,
            "message": message.into(),
            "retryable": retryable,
            "details": {}
        }
    }))
}

pub fn extract_rows(val: &Value) -> Vec<Value> {
    let raw = val
        .get("records")
        .or_else(|| val.get("rows"))
        .or_else(|| val.get("items"))
        .and_then(Value::as_array);
    let Some(arr) = raw else { return Vec::new() };
    arr.iter()
        .filter_map(|item| {
            if let Some(d) = item.get("data").filter(|d| d.is_object()) {
                Some(d.clone())
            } else if item.is_object() {
                Some(item.clone())
            } else {
                None
            }
        })
        .collect()
}

pub struct ClusterState {
    pub config: ClusterConfig,
    pub runners: HashMap<String, RunnerRecord>,
    pub allocations: HashMap<String, AllocationRecord>,
    pub op_dedup: HashMap<String, Value>,
    pub failed_job_cooldowns: HashMap<(u64, String), tokio::time::Instant>,
    pub daemons: DaemonManager,
}

pub struct ClusterService {
    pub sdk: AtelierDomain,
    pub state: Mutex<ClusterState>,
    pub reconcile_lock: Mutex<()>,
    pub peers: Mutex<PeerRegistrationTracker>,
    pub daemon_tx: UnboundedSender<DaemonEvent>,
}

impl ClusterService {
    pub fn new(sdk: AtelierDomain) -> (Self, UnboundedReceiver<DaemonEvent>) {
        let (daemon_tx, daemon_rx) = unbounded_channel();
        (
            Self {
                sdk,
                state: Mutex::new(ClusterState {
                    config: ClusterConfig::default(),
                    runners: HashMap::new(),
                    allocations: HashMap::new(),
                    op_dedup: HashMap::new(),
                    failed_job_cooldowns: HashMap::new(),
                    daemons: DaemonManager::new(),
                }),
                reconcile_lock: Mutex::new(()),
                peers: Mutex::new(PeerRegistrationTracker::new()),
                daemon_tx,
            },
            daemon_rx,
        )
    }

    /// Hydrates authoritative cluster state from `store_cluster`.
    /// Propagates kernel storage errors for `global`, `allocation`, and `runner` so a transient
    /// storage failure can never silently overwrite saved configuration or runner identities.
    pub async fn bootstrap(&self) -> Result<(), DomainRequestError> {
        let mut st = self.state.lock().await;

        let cfg_res = self
            .sdk
            .storage_query(json!({ "record_id": "global", "limit": 1 }))
            .await?;
        let has_saved_config = if let Some(first) = extract_rows(&cfg_res).into_iter().next() {
            if let Ok(cfg) = serde_json::from_value::<ClusterConfig>(first) {
                st.config = cfg;
                true
            } else {
                false
            }
        } else {
            false
        };

        // Kernel's storage filter is exact-match. Load each outstanding phase without history.
        for phase in ["requesting", "waiting_capacity", "executing", "uncertain", "releasing"] {
            let res = self
                .sdk
                .storage_query(json!({
                    "category": "allocation",
                    "filter": { "session_phase": phase },
                    "limit": u32::MAX,
                }))
                .await?;
            for row in extract_rows(&res) {
                if let Ok(alloc) = serde_json::from_value::<AllocationRecord>(row) {
                    st.allocations.insert(alloc.allocation_id.clone(), alloc);
                }
            }
        }

        let runners_res = self
            .sdk
            .storage_query(json!({ "category": "runner", "limit": u32::MAX }))
            .await?;
        for row in extract_rows(&runners_res) {
            if let Ok(mut rec) = serde_json::from_value::<RunnerRecord>(row) {
                let active_cloud_job = rec.provider_id != "provider_local"
                    && rec
                        .active_allocation_id
                        .as_ref()
                        .and_then(|id| st.allocations.get(id))
                        .is_some_and(|allocation| {
                            allocation.gitea_job_id.is_some()
                                && !matches!(allocation.session_phase.as_str(), "releasing" | "uncertain")
                        });
                // A cloud job can outlive Cluster. Keep its binding until Gitea can be queried.
                if !active_cloud_job
                    && matches!(
                        rec.daemon_state.as_str(),
                        "online_idle" | "online_busy" | "starting" | "draining"
                    )
                {
                    rec.daemon_state = "offline".to_string();
                    rec.active_allocation_id = None;
                }
                st.runners.insert(rec.runner_id.clone(), rec);
            }
        }

        if let Ok(res) = self
            .sdk
            .storage_query(json!({ "category": "op_dedup", "limit": 500 }))
            .await
        {
            for row in extract_rows(&res) {
                if let (Some(op_id), Some(result)) = (
                    row.get("operation_id").and_then(Value::as_str),
                    row.get("result"),
                ) {
                    st.op_dedup.insert(op_id.to_string(), result.clone());
                }
            }
        }

        let _ = self.persist_meta_locked(&st).await;
        if !has_saved_config {
            let _ = self
                .sdk
                .storage_insert("global", "config", json!(st.config), true)
                .await;
        }
        Ok(())
    }

    pub async fn persist_meta_locked(&self, st: &ClusterState) -> Result<(), DomainExecutionFailed> {
        let meta = json!({
            "cluster_status": "ready",
            "gitea_url": st.config.gitea_url,
            "updated_at": now_iso(),
        });
        self.sdk
            .storage_insert("state", "cluster_meta", meta, true)
            .await
            .map_err(|e| fail("storage_error", e.to_string(), true))?;
        Ok(())
    }

    pub async fn persist_config_locked(&self, cfg: &ClusterConfig) -> Result<(), DomainExecutionFailed> {
        self.sdk
            .storage_insert("global", "config", json!(cfg), true)
            .await
            .map_err(|e| fail("storage_error", e.to_string(), true))?;
        Ok(())
    }

    pub async fn persist_runner_strict(&self, runner: &RunnerRecord) -> Result<(), DomainExecutionFailed> {
        self.sdk
            .storage_insert(&format!("runner:{}", runner.runner_id), "runner", json!(runner), true)
            .await
            .map_err(|e| fail("storage_error", e.to_string(), true))?;
        Ok(())
    }

    pub async fn persist_runner_best_effort(&self, runner: &RunnerRecord) {
        if let Err(err) = self
            .sdk
            .storage_insert(&format!("runner:{}", runner.runner_id), "runner", json!(runner), true)
            .await
        {
            let _ = self
                .sdk
                .log(
                    "WARN",
                    &format!("Could not persist runner {}: {err}", runner.runner_id),
                    json!({}),
                )
                .await;
        }
    }

    pub async fn delete_runner_record_strict(&self, runner_id: &str) -> Result<(), DomainExecutionFailed> {
        self.sdk
            .storage_delete(json!({ "record_id": format!("runner:{runner_id}") }))
            .await
            .map_err(|e| fail("storage_error", e.to_string(), true))?;
        Ok(())
    }

    pub async fn persist_allocation(&self, allocation: &AllocationRecord) -> bool {
        match self
            .sdk
            .storage_insert(
                &format!("alloc:{}", allocation.allocation_id),
                "allocation",
                json!(allocation),
                true,
            )
            .await
        {
            Ok(_) => true,
            Err(err) => {
                let _ = self
                    .sdk
                    .log(
                        "WARN",
                        &format!("Could not persist allocation {}: {err}", allocation.allocation_id),
                        json!({}),
                    )
                    .await;
                false
            }
        }
    }

    pub async fn lookup_op_dedup_locked(&self, st: &mut ClusterState, op_id: &str) -> Option<Value> {
        if op_id.is_empty() {
            return None;
        }
        if let Some(cached) = st.op_dedup.get(op_id) {
            return Some(cached.clone());
        }
        let res = self
            .sdk
            .storage_query(json!({ "record_id": format!("op:{op_id}"), "limit": 1 }))
            .await
            .ok()?;
        let row = extract_rows(&res).into_iter().next()?;
        let result = row.get("result")?.clone();
        st.op_dedup.insert(op_id.to_string(), result.clone());
        Some(result)
    }

    pub async fn record_op_dedup_locked(&self, st: &mut ClusterState, op_id: &str, action: &str, result: &Value) {
        if op_id.is_empty() {
            return;
        }
        st.op_dedup.insert(op_id.to_string(), result.clone());
        let _ = self
            .sdk
            .storage_insert(
                &format!("op:{op_id}"),
                "op_dedup",
                json!({ "operation_id": op_id, "action": action, "result": result, "updated_at": now_iso() }),
                true,
            )
            .await;
    }

    /// Read the authoritative `state` field of a provider resource from `store_<provider_id>`.
    pub async fn read_provider_resource_state(&self, provider_id: &str, resource_id: &str) -> Option<String> {
        let res = self
            .sdk
            .storage_query(json!({
                "domain": provider_id,
                "record_id": format!("res:{resource_id}"),
                "limit": 1
            }))
            .await
            .ok()?;
        let row = extract_rows(&res).into_iter().next()?;
        row.get("state")
            .and_then(Value::as_str)
            .map(|s| s.trim().to_ascii_lowercase())
    }

    pub async fn find_created_resource(
        &self,
        allocation: &AllocationRecord,
    ) -> Result<Option<Value>, DomainRequestError> {
        let result = self
            .sdk
            .storage_query(json!({
                "domain": allocation.provider_id,
                "category": "resource",
                "filter": { "client_ref": allocation.allocation_id },
                "limit": 1,
            }))
            .await;
        match result {
            Ok(rows) => Ok(extract_rows(&rows).pop()),
            Err(err) => {
                let _ = self
                    .sdk
                    .log(
                        "WARN",
                        &format!("Could not recover resource for {}: {err}", allocation.allocation_id),
                        json!({}),
                    )
                    .await;
                Err(err)
            }
        }
    }

    pub async fn notify_changed(&self, category: &str, record_id: Option<&str>) {
        let _ = self
            .sdk
            .notify(
                "info",
                &format!("cluster {category} updated"),
                "StateChanged",
                json!({ "category": category, "record_id": record_id }),
            )
            .await;
    }

    pub async fn register_settings_with_ui(&self, generation: Option<u64>) -> bool {
        let gen = match generation {
            Some(g) => g,
            None => self.lookup_domain_generation("web").await.unwrap_or(0),
        };
        if self
            .sdk
            .request(
                "web.register_settings_schema",
                "RegisterSettingsSchema",
                json!({}),
                build_settings_schema(),
                Some(Duration::from_secs(3)),
            )
            .await
            .is_ok()
        {
            self.peers.lock().await.mark_registered("web", gen);
            let _ = self
                .sdk
                .log("INFO", "Registered cluster settings schema with web host", json!({}))
                .await;
            true
        } else {
            self.peers.lock().await.mark_unregistered("web");
            false
        }
    }

    async fn lookup_domain_generation(&self, target_domain: &str) -> Option<u64> {
        let rt = self.sdk.query_runtime(json!({})).await.ok()?;
        extract_observed_domain_states(&rt)
            .into_iter()
            .find(|s| s.domain_id == target_domain && s.status == "active")
            .map(|s| s.generation)
    }

    /// Handles `KernelObserver` lifecycle events (`DomainStatusChanged` / `DomainStateSnapshot`):
    /// - Re-registers cluster settings whenever `web` comes online or restarts (new `generation`).
    /// - Reconciles supply whenever any `provider_*` goes offline or restarts.
    pub async fn handle_observer_event(&self, payload: Value) {
        let states = extract_observed_domain_states(&payload);
        if states.is_empty() {
            return;
        }
        let mut need_web_register: Option<u64> = None;
        let mut need_reconcile = false;
        let mut provider_online_gens: Vec<(String, u64)> = Vec::new();
        {
            let mut tracker = self.peers.lock().await;
            for st in &states {
                if st.domain_id == "web" {
                    if let Some(PeerTransition::NeedsRegister { generation }) = tracker.observe(st) {
                        need_web_register = Some(generation);
                    }
                } else if st.domain_id.starts_with("provider_") {
                    match tracker.observe(st) {
                        Some(PeerTransition::NeedsRegister { generation }) => {
                            need_reconcile = true;
                            provider_online_gens.push((st.domain_id.clone(), generation));
                        }
                        Some(PeerTransition::WentOffline) => {
                            need_reconcile = true;
                        }
                        None => {}
                    }
                }
            }
        }
        if let Some(gen) = need_web_register {
            let _ = self.register_settings_with_ui(Some(gen)).await;
        }
        if need_reconcile {
            if self.run_reconcile().await.is_ok() {
                let mut tracker = self.peers.lock().await;
                for (pid, gen) in provider_online_gens {
                    tracker.mark_registered(&pid, gen);
                }
            }
        }
    }

    /// Standard handler invoked by provider domains upon startup or cluster restart.
    pub async fn register_provider(&self, data: Value) -> Result<Value, DomainExecutionFailed> {
        let provider_id = data
            .get("provider_id")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string();
        if !provider_id.starts_with("provider_") {
            return Err(fail("invalid_request", "register_provider 必须提供合法的 provider_id", false));
        }
        let _ = self
            .sdk
            .log("INFO", &format!("Provider {provider_id} registered with cluster"), json!({}))
            .await;
        let _ = self.run_reconcile().await;
        Ok(json!({ "registered": true, "provider_id": provider_id }))
    }

    /// Standard reliable handler invoked by provider domains on authoritative state/quota changes
    /// (including `hard_limit` transitions), replacing best-effort `kernel.notify` subscriptions.
    pub async fn notify_provider_changed(&self, data: Value) -> Result<Value, DomainExecutionFailed> {
        let provider_id = data
            .get("provider_id")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string();
        if !provider_id.starts_with("provider_") {
            return Err(fail("invalid_request", "notify_provider_changed 必须提供合法的 provider_id", false));
        }
        let _ = self.run_reconcile().await;
        Ok(json!({ "acknowledged": true, "provider_id": provider_id }))
    }
}
