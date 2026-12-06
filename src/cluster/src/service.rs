//! Core `ClusterService` runtime container and direct `store_cluster` SSOT access layer.
//!
//! Architecture rule (Single Source of Truth):
//! - `store_cluster` is the sole authoritative store for `config`, `runner`, `allocation`,
//!   `op_dedup`, and `pending_cleanup` records. NO resident in-memory business replicas are kept.
//! - `ClusterRuntime` holds ONLY non-persistable process runtime objects (local `act_runner`
//!   child handles and short-lived failure cooldown timers).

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

pub const OPEN_ALLOCATION_PHASES: [&str; 5] = [
    "requesting",
    "waiting_capacity",
    "executing",
    "uncertain",
    "releasing",
];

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

/// Pure non-persistable runtime objects (never a second copy of business state).
pub struct ClusterRuntime {
    pub daemons: DaemonManager,
    pub failed_job_cooldowns: HashMap<(u64, String), tokio::time::Instant>,
}

pub enum OpDedupLookup {
    Hit(Value),
    InProgress,
    Miss,
    Conflict,
}

pub struct ClusterService {
    pub sdk: AtelierDomain,
    pub runtime: Mutex<ClusterRuntime>,
    /// Serializes read-modify-write mutations against `store_cluster`.
    pub state_lock: Mutex<()>,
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
                runtime: Mutex::new(ClusterRuntime {
                    daemons: DaemonManager::new(),
                    failed_job_cooldowns: HashMap::new(),
                }),
                state_lock: Mutex::new(()),
                reconcile_lock: Mutex::new(()),
                reconcile_dirty: AtomicBool::new(false),
                reconcile_wakeup: Notify::new(),
                peers: Mutex::new(PeerRegistrationTracker::new()),
                daemon_tx,
            },
            daemon_rx,
        )
    }

    /// Signals the event-driven reconcile worker to run (coalescing bursts, zero steady-state polling).
    pub fn request_reconcile(&self) {
        self.reconcile_dirty.store(true, Ordering::Release);
        self.reconcile_wakeup.notify_one();
    }

    /// Pure event-driven serial reconcile worker: sleeps on `Notify` until woken.
    /// If a reconcile pass fails transiently, retains dirty intent and applies bounded backoff
    /// so an `accepted` reconcile intent is never silently dropped (fixes R03/R04).
    pub async fn run_reconcile_worker(self: Arc<Self>) {
        let retry_delays_ms = [1000u64, 2000, 4000, 8000];
        loop {
            self.reconcile_wakeup.notified().await;
            let mut consecutive_failures = 0usize;
            while self.reconcile_dirty.swap(false, Ordering::AcqRel) {
                match self.run_reconcile().await {
                    Ok(_) => {
                        consecutive_failures = 0;
                    }
                    Err(err) => {
                        let _ = self
                            .sdk
                            .log(
                                "WARN",
                                &format!("Event-driven reconcile failed (attempt {}): {}", consecutive_failures + 1, err.0),
                                json!({}),
                            )
                            .await;
                        if consecutive_failures < retry_delays_ms.len() {
                            let delay = retry_delays_ms[consecutive_failures];
                            consecutive_failures += 1;
                            self.reconcile_dirty.store(true, Ordering::Release);
                            tokio::time::sleep(Duration::from_millis(delay)).await;
                        } else {
                            // Bounded retry exhausted; next event or restart will re-trigger.
                            break;
                        }
                    }
                }
            }
        }
    }

    /// Startup initialization against `store_cluster`:
    /// - Ensures initial `global` config exists only when truly absent (never overwrites saved config).
    /// - Resets non-active-cloud runner daemon states from previous process lifetime back to `offline`
    ///   directly in `store_cluster`.
    pub async fn bootstrap(&self) -> Result<(), DomainRequestError> {
        let _guard = self.state_lock.lock().await;

        let cfg_res = self
            .sdk
            .storage_query(json!({ "record_id": "global", "limit": 1 }))
            .await?;
        let (cfg, has_saved_config) = if let Some(first) = extract_rows(&cfg_res).into_iter().next() {
            match serde_json::from_value::<ClusterConfig>(first) {
                Ok(c) => (c, true),
                Err(_) => (ClusterConfig::default(), false),
            }
        } else {
            (ClusterConfig::default(), false)
        };

        let mut open_allocs: HashMap<String, AllocationRecord> = HashMap::new();
        for phase in OPEN_ALLOCATION_PHASES {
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
                    open_allocs.insert(alloc.allocation_id.clone(), alloc);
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
                        .and_then(|id| open_allocs.get(id))
                        .is_some_and(|allocation| {
                            allocation.gitea_job_id.is_some()
                                && !matches!(allocation.session_phase.as_str(), "releasing" | "uncertain")
                        });
                if !active_cloud_job
                    && matches!(
                        rec.daemon_state.as_str(),
                        "online_idle" | "online_busy" | "starting" | "draining"
                    )
                {
                    rec.daemon_state = "offline".to_string();
                    rec.active_allocation_id = None;
                    rec.updated_at = now_iso();
                    let _ = self
                        .sdk
                        .storage_insert(&format!("runner:{}", rec.runner_id), "runner", json!(rec), true)
                        .await;
                }
            }
        }

        let _ = self.persist_meta(&cfg).await;
        if !has_saved_config {
            let _ = self
                .sdk
                .storage_insert("global", "config", json!(cfg), true)
                .await;
        }
        Ok(())
    }

    // -------------------------------------------------------------------------
    // Direct `store_cluster` SSOT read/write helpers (zero resident replicas)
    // -------------------------------------------------------------------------

    pub async fn load_config(&self) -> Result<ClusterConfig, DomainExecutionFailed> {
        let res = self
            .sdk
            .storage_query(json!({ "record_id": "global", "limit": 1 }))
            .await
            .map_err(|e| fail("storage_error", format!("读取集群配置失败: {e}"), true))?;
        if let Some(row) = extract_rows(&res).into_iter().next() {
            serde_json::from_value::<ClusterConfig>(row)
                .map_err(|e| fail("storage_error", format!("解析集群配置失败: {e}"), false))
        } else {
            Ok(ClusterConfig::default())
        }
    }

    pub async fn load_runner(&self, runner_id: &str) -> Result<Option<RunnerRecord>, DomainExecutionFailed> {
        let res = self
            .sdk
            .storage_query(json!({ "record_id": format!("runner:{runner_id}"), "limit": 1 }))
            .await
            .map_err(|e| fail("storage_error", format!("读取运行器 {runner_id} 失败: {e}"), true))?;
        let Some(row) = extract_rows(&res).into_iter().next() else {
            return Ok(None);
        };
        serde_json::from_value::<RunnerRecord>(row)
            .map(Some)
            .map_err(|e| fail("storage_error", format!("解析运行器 {runner_id} 失败: {e}"), false))
    }

    pub async fn load_all_runners(&self) -> Result<HashMap<String, RunnerRecord>, DomainExecutionFailed> {
        let res = self
            .sdk
            .storage_query(json!({ "category": "runner", "limit": u32::MAX }))
            .await
            .map_err(|e| fail("storage_error", format!("读取运行器列表失败: {e}"), true))?;
        let mut map = HashMap::new();
        for row in extract_rows(&res) {
            if let Ok(rec) = serde_json::from_value::<RunnerRecord>(row) {
                map.insert(rec.runner_id.clone(), rec);
            }
        }
        Ok(map)
    }

    pub async fn load_allocation(&self, allocation_id: &str) -> Result<Option<AllocationRecord>, DomainExecutionFailed> {
        let res = self
            .sdk
            .storage_query(json!({ "record_id": format!("alloc:{allocation_id}"), "limit": 1 }))
            .await
            .map_err(|e| fail("storage_error", format!("读取分配记录 {allocation_id} 失败: {e}"), true))?;
        let Some(row) = extract_rows(&res).into_iter().next() else {
            return Ok(None);
        };
        serde_json::from_value::<AllocationRecord>(row)
            .map(Some)
            .map_err(|e| fail("storage_error", format!("解析分配记录 {allocation_id} 失败: {e}"), false))
    }

    pub async fn load_allocations_by_phases(
        &self,
        phases: &[&str],
    ) -> Result<Vec<AllocationRecord>, DomainExecutionFailed> {
        let mut out = Vec::new();
        for phase in phases {
            let res = self
                .sdk
                .storage_query(json!({
                    "category": "allocation",
                    "filter": { "session_phase": phase },
                    "limit": u32::MAX,
                }))
                .await
                .map_err(|e| fail("storage_error", format!("读取阶段 {phase} 分配记录失败: {e}"), true))?;
            for row in extract_rows(&res) {
                if let Ok(alloc) = serde_json::from_value::<AllocationRecord>(row) {
                    out.push(alloc);
                }
            }
        }
        Ok(out)
    }

    pub async fn load_open_allocations(&self) -> Result<Vec<AllocationRecord>, DomainExecutionFailed> {
        self.load_allocations_by_phases(&OPEN_ALLOCATION_PHASES).await
    }

    pub async fn persist_meta(&self, cfg: &ClusterConfig) -> Result<(), DomainExecutionFailed> {
        let meta = json!({
            "cluster_status": "ready",
            "gitea_url": cfg.gitea_url,
            "updated_at": now_iso(),
        });
        self.sdk
            .storage_insert("state", "cluster_meta", meta, true)
            .await
            .map_err(|e| fail("storage_error", e.to_string(), true))?;
        Ok(())
    }

    pub async fn persist_config(&self, cfg: &ClusterConfig) -> Result<(), DomainExecutionFailed> {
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

    /// Directly queries `store_cluster/op:{op_id}` (no memory cache).
    /// Distinguishes `Hit` / `InProgress` / `Miss` / `Conflict` / `StorageError` (fixes R08).
    pub async fn lookup_op_dedup(
        &self,
        op_id: &str,
        action: &str,
        fingerprint: &str,
    ) -> Result<OpDedupLookup, DomainExecutionFailed> {
        if op_id.is_empty() {
            return Ok(OpDedupLookup::Miss);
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
        let stored_action = row.get("action").and_then(Value::as_str).unwrap_or("");
        let stored_fp = row.get("fingerprint").and_then(Value::as_str).unwrap_or("");
        let matches = (stored_action.is_empty() || stored_action == action)
            && (stored_fp.is_empty() || stored_fp == fingerprint);
        if !matches {
            return Ok(OpDedupLookup::Conflict);
        }
        let status = row.get("status").and_then(Value::as_str).unwrap_or("completed");
        if status == "in_progress" {
            return Ok(OpDedupLookup::InProgress);
        }
        match row.get("result").cloned() {
            Some(result) => Ok(OpDedupLookup::Hit(result)),
            None => Ok(OpDedupLookup::InProgress),
        }
    }

    /// Records an `in_progress` idempotency marker BEFORE executing external side effects (R08).
    pub async fn mark_op_in_progress(
        &self,
        op_id: &str,
        action: &str,
        fingerprint: &str,
        metadata: &Value,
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
                    "status": "in_progress",
                    "metadata": metadata,
                    "updated_at": now_iso(),
                }),
                true,
            )
            .await
            .map_err(|e| fail("storage_error", format!("写入进行中幂等记录 op:{op_id} 失败: {e}"), true))?;
        Ok(())
    }

    /// Persists the final `completed` idempotency result directly to `store_cluster` (R08).
    pub async fn record_op_completed(
        &self,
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
                    "status": "completed",
                    "result": result,
                    "updated_at": now_iso(),
                }),
                true,
            )
            .await
            .map_err(|e| fail("storage_error", format!("持久化操作幂等记录 op:{op_id} 失败: {e}"), true))?;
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
