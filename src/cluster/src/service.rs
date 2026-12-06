//! Core `ClusterService` state container, bootstrap recovery, and single-source
//! kernel storage/notification helpers.
//!
//! All reads and writes to `store_cluster` (and read-only queries to `store_provider_*`)
//! flow through this module so error handling, `limit` bounds, and record schemas stay
//! strictly consistent across handlers and background loops.

use crate::allocation::AllocationRecord;
use crate::daemon_manager::{DaemonEvent, DaemonManager};
use crate::peer_watcher::{
    extract_observation_envelope, extract_observed_domain_states, PeerRegistrationTracker, PeerTransition,
};
use crate::reconciler::{build_settings_schema, ClusterConfig, RunnerRecord};
use atelier_sdk::{AtelierDomain, DomainExecutionFailed, DomainRequestError};
use chrono::Utc;
use serde_json::{json, Value};
use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::sync::{
    mpsc::{unbounded_channel, UnboundedReceiver, UnboundedSender},
    Mutex, Notify,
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
    pub op_dedup: HashMap<String, OpDedupEntry>,
    pub failed_job_cooldowns: HashMap<(u64, String), tokio::time::Instant>,
    pub daemons: DaemonManager,
}

#[derive(Clone, Debug)]
pub struct OpDedupEntry {
    pub action: String,
    pub fingerprint: String,
    pub result: Value,
}

pub enum OpDedupLookup {
    Hit(Value),
    Miss,
    Conflict,
}

pub struct ClusterService {
    pub sdk: AtelierDomain,
    pub state: Mutex<ClusterState>,
    pub reconcile_lock: Mutex<()>,
    pub reconcile_dirty: AtomicBool,
    pub reconcile_wakeup: Notify,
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
                reconcile_dirty: AtomicBool::new(false),
                reconcile_wakeup: Notify::new(),
                peers: Mutex::new(PeerRegistrationTracker::new()),
                daemon_tx,
            },
            daemon_rx,
        )
    }

    /// Signals the event-driven reconcile worker to run (coalescing bursts, zero polling).
    pub fn request_reconcile(&self) {
        self.reconcile_dirty.store(true, Ordering::Release);
        self.reconcile_wakeup.notify_one();
    }

    /// Pure event-driven serial reconcile worker: sleeps on `Notify` with zero polling until woken.
    pub async fn run_reconcile_worker(self: Arc<Self>) {
        loop {
            self.reconcile_wakeup.notified().await;
            while self.reconcile_dirty.swap(false, Ordering::AcqRel) {
                if let Err(err) = self.run_reconcile().await {
                    let _ = self
                        .sdk
                        .log(
                            "WARN",
                            &format!("Event-driven reconcile failed: {}", err.0),
                            json!({}),
                        )
                        .await;
                }
            }
        }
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
                    let action = row
                        .get("action")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string();
                    let fingerprint = row
                        .get("fingerprint")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string();
                    st.op_dedup.insert(
                        op_id.to_string(),
                        OpDedupEntry {
                            action,
                            fingerprint,
                            result: result.clone(),
                        },
                    );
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

    /// Strictly distinguishes Hit / Miss / Conflict / StorageError so a query failure
    /// can NEVER cause a duplicate operation to execute as new (fixes R08).
    pub async fn lookup_op_dedup_locked(
        &self,
        st: &mut ClusterState,
        op_id: &str,
        action: &str,
        fingerprint: &str,
    ) -> Result<OpDedupLookup, DomainExecutionFailed> {
        if op_id.is_empty() {
            return Ok(OpDedupLookup::Miss);
        }
        if let Some(entry) = st.op_dedup.get(op_id) {
            let matches = (entry.action.is_empty() || entry.action == action)
                && (entry.fingerprint.is_empty() || entry.fingerprint == fingerprint);
            return Ok(if matches {
                OpDedupLookup::Hit(entry.result.clone())
            } else {
                OpDedupLookup::Conflict
            });
        }
        let res = self
            .sdk
            .storage_query(json!({ "record_id": format!("op:{op_id}"), "limit": 1 }))
            .await
            .map_err(|e| {
                fail(
                    "storage_error",
                    format!("查询操作幂等记录 op:{op_id} 失败，拒绝按新操作执行: {e}"),
                    true,
                )
            })?;
        let Some(row) = extract_rows(&res).into_iter().next() else {
            return Ok(OpDedupLookup::Miss);
        };
        let Some(result) = row.get("result").cloned() else {
            return Ok(OpDedupLookup::Miss);
        };
        let stored_action = row.get("action").and_then(Value::as_str).unwrap_or("").to_string();
        let stored_fp = row
            .get("fingerprint")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let entry = OpDedupEntry {
            action: stored_action,
            fingerprint: stored_fp,
            result: result.clone(),
        };
        let matches = (entry.action.is_empty() || entry.action == action)
            && (entry.fingerprint.is_empty() || entry.fingerprint == fingerprint);
        st.op_dedup.insert(op_id.to_string(), entry);
        Ok(if matches {
            OpDedupLookup::Hit(result)
        } else {
            OpDedupLookup::Conflict
        })
    }

    /// Persists the idempotency record BEFORE committing it to the in-memory cache;
    /// propagates storage failure rather than silently swallowing it (fixes R08).
    pub async fn record_op_dedup_locked(
        &self,
        st: &mut ClusterState,
        op_id: &str,
        action: &str,
        fingerprint: &str,
        result: &Value,
    ) -> Result<(), DomainExecutionFailed> {
        if op_id.is_empty() {
            return Ok(());
        }
        self.sdk
            .storage_insert(
                &format!("op:{op_id}"),
                "op_dedup",
                json!({
                    "operation_id": op_id,
                    "action": action,
                    "fingerprint": fingerprint,
                    "result": result,
                    "updated_at": now_iso(),
                }),
                true,
            )
            .await
            .map_err(|e| fail("storage_error", format!("持久化操作幂等记录 op:{op_id} 失败: {e}"), true))?;
        st.op_dedup.insert(
            op_id.to_string(),
            OpDedupEntry {
                action: action.to_string(),
                fingerprint: fingerprint.to_string(),
                result: result.clone(),
            },
        );
        Ok(())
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

    /// Establishes `KernelObserver` subscription with bounded backoff so transient startup
    /// subscription errors never leave peer lifecycle tracking silently dead (fixes R02).
    pub async fn ensure_observer_subscribed(&self) -> bool {
        let delays = [500u64, 1000, 2000, 4000, 8000];
        for (attempt, delay_ms) in std::iter::once(0u64).chain(delays).enumerate() {
            if delay_ms > 0 {
                tokio::time::sleep(Duration::from_millis(delay_ms)).await;
            }
            match self.sdk.subscribe_observer().await {
                Ok(_) => return true,
                Err(err) => {
                    let _ = self
                        .sdk
                        .log(
                            "WARN",
                            &format!("subscribe_observer attempt {} failed: {err}", attempt + 1),
                            json!({}),
                        )
                        .await;
                }
            }
        }
        false
    }

    /// Registers cluster settings schema with `web`, verifying the target generation is still
    /// current upon completion (R05) and performing bounded recovery if `web` stays active (R02).
    pub async fn register_settings_with_ui(&self, generation: Option<u64>) -> bool {
        let gen = match generation {
            Some(g) => g,
            None => match self.lookup_domain_generation("web").await {
                Some(g) => g,
                None => return false,
            },
        };
        let delays = [0u64, 500, 1000, 2000, 4000];
        for delay_ms in delays {
            if delay_ms > 0 {
                tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                let tracker = self.peers.lock().await;
                if tracker.is_registered("web", gen) {
                    return true;
                }
                if tracker.current_active_generation("web") != Some(gen) {
                    return false;
                }
            }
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
                let committed = self.peers.lock().await.mark_registered_if_current("web", gen);
                if committed {
                    let _ = self
                        .sdk
                        .log("INFO", "Registered cluster settings schema with web host", json!({}))
                        .await;
                }
                return committed;
            }
            self.peers.lock().await.mark_unregistered("web");
        }
        false
    }

    async fn lookup_domain_generation(&self, target_domain: &str) -> Option<u64> {
        let rt = self.sdk.query_runtime(json!({})).await.ok()?;
        extract_observed_domain_states(&rt)
            .into_iter()
            .find(|s| s.domain_id == target_domain && s.status == "active")
            .map(|s| s.generation)
    }

    /// Handles `KernelObserver` lifecycle events (`DomainStatusChanged` / `DomainStateSnapshot`)
    /// serially with `stream_id` + monotonic `revision` validation (fixes R05).
    pub async fn handle_observer_event(&self, payload: Value) {
        let env = extract_observation_envelope(&payload);
        if env.states.is_empty() {
            return;
        }
        let mut need_web_register: Option<u64> = None;
        let mut need_reconcile = false;
        let mut provider_online_gens: Vec<(String, u64)> = Vec::new();
        {
            let mut tracker = self.peers.lock().await;
            if !tracker.accept_envelope(&env) {
                return;
            }
            for st in &env.states {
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
            {
                let mut tracker = self.peers.lock().await;
                for (pid, gen) in provider_online_gens {
                    let _ = tracker.mark_registered_if_current(&pid, gen);
                }
            }
            self.request_reconcile();
        }
    }

    /// Standard handler invoked by provider domains upon startup or cluster restart.
    /// Enqueues a coalesced event-driven reconcile and explicitly returns `accepted` (fixes R03 & R04).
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
        self.request_reconcile();
        Ok(json!({
            "accepted": true,
            "registered": true,
            "reconcile_queued": true,
            "provider_id": provider_id,
        }))
    }

    /// Standard reliable handler invoked by provider domains on authoritative state/quota changes.
    /// Coalesces reconcile intent via `Notify` and returns immediately without holding `reconcile_lock`,
    /// completely eliminating cross-domain circular wait during `hard_limit` releases (fixes R03 & R04).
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
        self.request_reconcile();
        Ok(json!({
            "accepted": true,
            "acknowledged": true,
            "reconcile_queued": true,
            "provider_id": provider_id,
        }))
    }
}
