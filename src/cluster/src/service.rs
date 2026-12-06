//! Core `ClusterService` state container, bootstrap recovery, and single-source
//! kernel storage/notification helpers.
//!
//! All reads and writes to `store_cluster` (and read-only queries to `store_provider_*`)
//! flow through this module so error handling, `limit` bounds, and record schemas stay
//! strictly consistent across handlers and background loops.

use crate::allocation::AllocationRecord;
use crate::daemon_manager::{DaemonEvent, DaemonManager};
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

    pub async fn register_settings_with_ui(&self) {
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
            let _ = self
                .sdk
                .log("INFO", "Registered cluster settings schema with web host", json!({}))
                .await;
        }
    }
}
