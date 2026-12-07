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
    oneshot,
    Mutex, Notify,
};

pub const OPEN_ALLOCATION_PHASES: [&str; 6] = [
    "requesting",
    "waiting_capacity",
    "executing",
    "uncertain",
    "unresolved_uncertain",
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

/// Strictly extracts JSON object rows from a kernel `storage_query` response (R14).
/// Distinguishes a valid empty list from malformed payloads, non-object rows, and
/// (when `require_complete` is true) truncated/paginated collections.
pub fn extract_rows_strict(val: &Value, context: &str, require_complete: bool) -> Result<Vec<Value>, String> {
    let arr = val
        .get("records")
        .or_else(|| val.get("rows"))
        .or_else(|| val.get("items"))
        .and_then(Value::as_array)
        .ok_or_else(|| format!("{context}: 存储查询响应缺少记录数组"))?;
    if require_complete {
        if val.get("truncated").and_then(Value::as_bool) == Some(true)
            || val.get("has_more").and_then(Value::as_bool) == Some(true)
        {
            return Err(format!("{context}: 存储查询响应被截断，拒绝按不完整快照决策"));
        }
        if let Some(total) = val.get("total").and_then(Value::as_u64) {
            if (arr.len() as u64) < total {
                return Err(format!(
                    "{context}: 存储查询仅返回 {}/{} 条记录，拒绝按不完整快照决策",
                    arr.len(),
                    total
                ));
            }
        }
    }
    let mut rows = Vec::with_capacity(arr.len());
    for (idx, item) in arr.iter().enumerate() {
        let obj = if let Some(data) = item.get("data") {
            if !data.is_object() {
                return Err(format!("{context}: 第 {idx} 条记录的 data 字段不是 JSON 对象"));
            }
            data.clone()
        } else if item.is_object() {
            item.clone()
        } else {
            return Err(format!("{context}: 第 {idx} 条记录不是 JSON 对象"));
        };
        rows.push(obj);
    }
    Ok(rows)
}

pub fn parse_rows_strict<T: serde::de::DeserializeOwned>(
    val: &Value,
    context: &str,
    require_complete: bool,
) -> Result<Vec<T>, String> {
    let rows = extract_rows_strict(val, context, require_complete)?;
    let mut out = Vec::with_capacity(rows.len());
    for (idx, row) in rows.into_iter().enumerate() {
        let parsed = serde_json::from_value::<T>(row)
            .map_err(|e| format!("{context}: 第 {idx} 条记录反序列化失败: {e}"))?;
        out.push(parsed);
    }
    Ok(out)
}

/// Pure non-persistable runtime objects (never a second copy of business state).
pub struct ClusterRuntime {
    pub daemons: DaemonManager,
    /// Ephemeral `(provider_id, spec_id)` supply failure cooldowns (A01 — replaces per-job cooldowns).
    pub spec_failure_cooldowns: HashMap<(String, String), tokio::time::Instant>,
}

pub enum OpDedupLookup {
    Hit(Value),
    InProgress,
    Miss,
    Conflict,
}

type ReconcileResult = Result<Value, DomainExecutionFailed>;

#[derive(Default)]
struct ReconcileWaiters(std::sync::Mutex<Vec<oneshot::Sender<ReconcileResult>>>);

impl ReconcileWaiters {
    fn subscribe(&self) -> oneshot::Receiver<ReconcileResult> {
        let (tx, rx) = oneshot::channel();
        let mut pending = self.0.lock().expect("reconcile waiter lock");
        pending.retain(|waiter| !waiter.is_closed());
        pending.push(tx);
        rx
    }

    fn begin_pass(&self) -> Vec<oneshot::Sender<ReconcileResult>> {
        std::mem::take(&mut *self.0.lock().expect("reconcile waiter lock"))
    }
}

pub struct ClusterService {
    pub sdk: AtelierDomain,
    pub runtime: Mutex<ClusterRuntime>,
    /// Serializes read-modify-write mutations against `store_cluster`.
    pub state_lock: Mutex<()>,
    pub reconcile_lock: Mutex<()>,
    pub reconcile_dirty: AtomicBool,
    reconcile_waiters: ReconcileWaiters,
    /// Explicitly tracks an `accepted` reconcile intent whose fast retries exhausted (R13/FI-18).
    pub reconcile_unconverged: AtomicBool,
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
                    spec_failure_cooldowns: HashMap::new(),
                }),
                state_lock: Mutex::new(()),
                reconcile_lock: Mutex::new(()),
                reconcile_dirty: AtomicBool::new(false),
                reconcile_waiters: ReconcileWaiters::default(),
                reconcile_unconverged: AtomicBool::new(false),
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

    pub async fn request_reconcile_result(&self) -> ReconcileResult {
        let rx = self.reconcile_waiters.subscribe();
        self.request_reconcile();
        rx.await.unwrap_or_else(|_| Err(fail("worker_stopped", "协调工作线程已停止", true)))
    }

    /// Pure event-driven serial reconcile worker: sleeps on `Notify` until woken.
    /// If a reconcile pass fails transiently, retains dirty intent and applies bounded backoff
    /// so an `accepted` reconcile intent is never silently dropped (fixes R03/R04).
    pub async fn run_reconcile_worker(self: Arc<Self>) {
        let retry_delays_ms = [1000u64, 2000, 4000, 8000];
        let mut recovery_tick = tokio::time::interval(Duration::from_secs(5));
        recovery_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut ticks = 0u64;
        loop {
            tokio::select! {
                _ = self.reconcile_wakeup.notified() => {},
                _ = recovery_tick.tick() => {
                    // This reads only durable unfinished allocations, not Gitea demand.
                    self.retry_pending_releases_and_uncertain().await;
                    ticks = ticks.wrapping_add(1);
                    if ticks % 6 != 0 || !self.reconcile_unconverged.load(Ordering::Acquire) {
                        continue;
                    }
                }
            }
            let mut consecutive_failures = 0usize;
            while self.reconcile_dirty.swap(false, Ordering::AcqRel) {
                let callers = self.reconcile_waiters.begin_pass();
                let result = self.run_reconcile().await;
                for caller in callers {
                    let reply = result.as_ref().map(Clone::clone).map_err(|err| DomainExecutionFailed(err.0.clone()));
                    let _ = caller.send(reply);
                }
                let outcome = match result {
                    Ok(val) if val.get("reconciled").and_then(Value::as_bool) == Some(true) => Ok(()),
                    Ok(val) => {
                        let incomplete = val
                            .get("incomplete_actions")
                            .cloned()
                            .unwrap_or_else(|| json!([]));
                        Err(format!("partial convergence: incomplete_actions={incomplete}"))
                    }
                    Err(err) => Err(err.0.to_string()),
                };
                match outcome {
                    Ok(()) => {
                        consecutive_failures = 0;
                        if self.reconcile_unconverged.swap(false, Ordering::AcqRel) {
                            if let Ok(cfg) = self.load_config().await {
                                let _ = self.persist_meta(&cfg).await;
                            }
                        }
                    }
                    Err(err_msg) => {
                        let _ = self
                            .sdk
                            .log(
                                "WARN",
                                &format!("Event-driven reconcile unconverged (attempt {}): {err_msg}", consecutive_failures + 1),
                                json!({}),
                            )
                            .await;
                        if consecutive_failures < retry_delays_ms.len() {
                            let delay = retry_delays_ms[consecutive_failures];
                            consecutive_failures += 1;
                            self.reconcile_dirty.store(true, Ordering::Release);
                            tokio::time::sleep(Duration::from_millis(delay)).await;
                        } else {
                            // R13/FI-18: Fast backoff exhausted — retain dirty intent, explicitly
                            // expose `degraded_unconverged` status, and let slow supervision tick recover.
                            self.reconcile_dirty.store(true, Ordering::Release);
                            self.reconcile_unconverged.store(true, Ordering::Release);
                            if let Ok(cfg) = self.load_config().await {
                                let _ = self
                                    .sdk
                                    .storage_insert(
                                        "state",
                                        "cluster_meta",
                                        json!({
                                            "cluster_status": "degraded_unconverged",
                                            "gitea_url": cfg.gitea_url,
                                            "last_reconcile_error": err_msg,
                                            "updated_at": now_iso(),
                                        }),
                                        true,
                                    )
                                    .await;
                            }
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
        let to_err = |e: String| DomainRequestError {
            status: "storage_error".into(),
            data: json!({ "error": e }),
            message_id: None,
        };

        let cfg_res = self
            .sdk
            .storage_query(json!({ "record_id": "global", "limit": 1 }))
            .await?;
        let cfg_rows = parse_rows_strict::<ClusterConfig>(&cfg_res, "bootstrap global config", false)
            .map_err(to_err)?;
        let (cfg, has_saved_config) = if let Some(saved) = cfg_rows.into_iter().next() {
            (saved, true)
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
            let parsed = parse_rows_strict::<AllocationRecord>(&res, &format!("bootstrap alloc phase={phase}"), true)
                .map_err(to_err)?;
            for alloc in parsed {
                open_allocs.insert(alloc.allocation_id.clone(), alloc);
            }
        }

        let runners_res = self
            .sdk
            .storage_query(json!({ "category": "runner", "limit": u32::MAX }))
            .await?;
        let runners = parse_rows_strict::<RunnerRecord>(&runners_res, "bootstrap runners", true)
            .map_err(to_err)?;
        for mut rec in runners {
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
        let mut rows = parse_rows_strict::<ClusterConfig>(&res, "load_config", false)
            .map_err(|e| fail("storage_error", e, false))?;
        Ok(rows.pop().unwrap_or_default())
    }

    pub async fn load_runner(&self, runner_id: &str) -> Result<Option<RunnerRecord>, DomainExecutionFailed> {
        let res = self
            .sdk
            .storage_query(json!({ "record_id": format!("runner:{runner_id}"), "limit": 1 }))
            .await
            .map_err(|e| fail("storage_error", format!("读取运行器 {runner_id} 失败: {e}"), true))?;
        let mut rows = parse_rows_strict::<RunnerRecord>(&res, &format!("load_runner({runner_id})"), false)
            .map_err(|e| fail("storage_error", e, false))?;
        Ok(rows.pop())
    }

    pub async fn load_all_runners(&self) -> Result<HashMap<String, RunnerRecord>, DomainExecutionFailed> {
        let res = self
            .sdk
            .storage_query(json!({ "category": "runner", "limit": u32::MAX }))
            .await
            .map_err(|e| fail("storage_error", format!("读取运行器列表失败: {e}"), true))?;
        let records = parse_rows_strict::<RunnerRecord>(&res, "load_all_runners", true)
            .map_err(|e| fail("storage_error", e, false))?;
        let mut map = HashMap::with_capacity(records.len());
        for rec in records {
            map.insert(rec.runner_id.clone(), rec);
        }
        Ok(map)
    }

    pub async fn load_allocation(&self, allocation_id: &str) -> Result<Option<AllocationRecord>, DomainExecutionFailed> {
        let res = self
            .sdk
            .storage_query(json!({ "record_id": format!("alloc:{allocation_id}"), "limit": 1 }))
            .await
            .map_err(|e| fail("storage_error", format!("读取分配记录 {allocation_id} 失败: {e}"), true))?;
        let mut rows = parse_rows_strict::<AllocationRecord>(&res, &format!("load_allocation({allocation_id})"), false)
            .map_err(|e| fail("storage_error", e, false))?;
        Ok(rows.pop())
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
            let records = parse_rows_strict::<AllocationRecord>(
                &res,
                &format!("load_allocations_by_phases({phase})"),
                true,
            )
            .map_err(|e| fail("storage_error", e, false))?;
            out.extend(records);
        }
        Ok(out)
    }

    pub async fn load_open_allocations(&self) -> Result<Vec<AllocationRecord>, DomainExecutionFailed> {
        let res = self.sdk.storage_query(json!({ "category": "allocation", "limit": u32::MAX }))
            .await.map_err(|e| fail("storage_error", e.to_string(), true))?;
        let mut allocations = parse_rows_strict::<AllocationRecord>(&res, "open allocation evidence", true)
            .map_err(|e| fail("storage_error", e, true))?;
        allocations.retain(|row| row.session_phase != "closed");
        Ok(allocations)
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

    pub async fn persist_runner_checked(&self, runner: &RunnerRecord) -> bool {
        match self
            .sdk
            .storage_insert(&format!("runner:{}", runner.runner_id), "runner", json!(runner), true)
            .await
        {
            Ok(_) => true,
            Err(err) => {
                let _ = self
                    .sdk
                    .log(
                        "WARN",
                        &format!("Failed to persist runner {}: {err}", runner.runner_id),
                        json!({}),
                    )
                    .await;
                false
            }
        }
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
        let rows = extract_rows_strict(&res, &format!("lookup_op_dedup({op_id})"), false)
            .map_err(|e| fail("storage_error", e, true))?;
        let Some(row) = rows.into_iter().next() else {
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
        let row = extract_rows_strict(&res, &format!("read_provider_resource_state({provider_id}/{resource_id})"), false)
            .ok()?
            .into_iter()
            .next()?;
        row.get("state")
            .and_then(Value::as_str)
            .map(|s| s.trim().to_ascii_lowercase())
    }

    pub async fn find_created_resource(
        &self,
        allocation: &AllocationRecord,
    ) -> Result<Option<Value>, String> {
        let result = self
            .sdk
            .storage_query(json!({
                "domain": allocation.provider_id,
                "category": "resource",
                "filter": { "client_ref": allocation.allocation_id },
                "limit": 2,
            }))
            .await;
        match result {
            Ok(rows) => {
                let mut records = extract_rows_strict(&rows,
                    &format!("find_created_resource({})", allocation.allocation_id), true)?;
                if records.len() > 1 {
                    return Err("多个厂商资源使用同一个分配 client_ref".into());
                }
                if let Some(row) = records.first() {
                    if row.get("client_ref").and_then(Value::as_str) != Some(allocation.allocation_id.as_str())
                        || row.get("spec_id").and_then(Value::as_str) != Some(allocation.spec_id.as_str())
                        || !row.get("resource_id").and_then(Value::as_str).is_some_and(|id| !id.trim().is_empty())
                    {
                        return Err("厂商资源身份与创建意图不一致".into());
                    }
                }
                Ok(records.pop())
            }
            Err(err) => {
                let _ = self
                    .sdk
                    .log(
                        "WARN",
                        &format!("Could not recover resource for {}: {err}", allocation.allocation_id),
                        json!({}),
                    )
                    .await;
                Err(err.to_string())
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
        if env.states.is_empty() && !env.is_snapshot {
            return;
        }
        let mut need_web_register: Option<u64> = None;
        let mut need_reconcile = false;
        let mut provider_online_gens: Vec<(String, u64)> = Vec::new();
        let accepted_stream: Option<String>;
        {
            let mut tracker = self.peers.lock().await;
            if !tracker.accept_envelope(&env) {
                return;
            }
            accepted_stream = tracker.current_stream_id();
            let mut present_domains: std::collections::HashSet<&str> = std::collections::HashSet::new();
            for st in &env.states {
                present_domains.insert(st.domain_id.as_str());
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
            if env.is_snapshot {
                let pruned = tracker.prune_missing_from_snapshot(&present_domains);
                if pruned.iter().any(|id| id.starts_with("provider_")) {
                    need_reconcile = true;
                }
            }
        }
        if let Some(gen) = need_web_register {
            let _ = self.register_settings_with_ui(Some(gen)).await;
        }
        if need_reconcile {
            {
                let mut tracker = self.peers.lock().await;
                if tracker.current_stream_id() == accepted_stream {
                    for (pid, gen) in provider_online_gens {
                        let _ = tracker.mark_registered_if_current(&pid, gen);
                    }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fi19_strict_storage_readers_reject_malformed_non_object_truncated_and_corrupt_records() {
        // 1. Valid empty collection succeeds
        assert!(extract_rows_strict(&json!({"records": []}), "empty", true).unwrap().is_empty());

        // 2. Missing records array fails (never silently treated as empty)
        assert!(extract_rows_strict(&json!({}), "missing", false).is_err());
        assert!(extract_rows_strict(&json!({"records": "bad"}), "non_array", false).is_err());

        // 3. Non-object rows fail
        assert!(extract_rows_strict(&json!({"records": [123]}), "primitive", false).is_err());
        assert!(extract_rows_strict(&json!({"records": [{"data": "not_obj"}]}), "bad_data", false).is_err());

        // 4. Truncated/paginated full-collection reads fail
        assert!(extract_rows_strict(&json!({"records": [], "truncated": true}), "trunc", true).is_err());
        assert!(extract_rows_strict(&json!({"records": [], "has_more": true}), "more", true).is_err());
        assert!(extract_rows_strict(&json!({"records": [{"a": 1}], "total": 2}), "short", true).is_err());
        // Single-record lookup (require_complete = false) allows total > 1
        assert_eq!(extract_rows_strict(&json!({"records": [{"a": 1}], "total": 2}), "one", false).unwrap().len(), 1);

        // 5. Corrupt RunnerRecord / ClusterConfig deserialization fails instead of skipping or defaulting
        let bad_runner = json!({"records": [{"data": {"runner_id": "r1"}}]});
        assert!(parse_rows_strict::<RunnerRecord>(&bad_runner, "runners", true).is_err());
        let bad_cfg = json!({"records": [{"data": {"reconcile_interval_seconds": "not_a_number"}}]});
        assert!(parse_rows_strict::<ClusterConfig>(&bad_cfg, "config", false).is_err());
    }
}

#[cfg(test)]
mod reconcile_waiter_tests {
    use super::*;

    #[tokio::test]
    async fn pass_serves_existing_callers_and_timeout_does_not_drop_other_callers() {
        let waiters = ReconcileWaiters::default();
        let expired = waiters.subscribe();
        let first = waiters.subscribe();
        let active_pass = waiters.begin_pass();
        let arriving_during_pass = waiters.subscribe();
        drop(expired);
        assert_eq!(active_pass.len(), 2);
        for tx in active_pass {
            let _ = tx.send(Ok(json!({"round": 1})));
        }
        assert_eq!(first.await.unwrap().unwrap()["round"], 1);
        let mut next_pass = waiters.begin_pass();
        assert_eq!(next_pass.len(), 1);
        assert!(next_pass.pop().unwrap().send(Ok(json!({"round": 2}))).is_ok());
        assert_eq!(arriving_during_pass.await.unwrap().unwrap()["round"], 2);
    }
}
