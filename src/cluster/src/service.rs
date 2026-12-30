//! Core `ClusterService` runtime container and direct `store_cluster` SSOT access layer.
//!
//! Architecture rule (Single Source of Truth):
//! - `store_cluster` is the sole authoritative store for `config`, `runner`, `allocation`,
//!   `op_dedup`, and `pending_cleanup` records. NO resident in-memory business replicas are kept.
//! - Cluster keeps only transient cooldowns and no Runner process or host state.

use crate::allocation::AllocationRecord;
use crate::peer_watcher::{
    extract_observation_envelope, extract_observed_domain_states, PeerRegistrationTracker, PeerTransition,
};
use crate::reconciler::{build_settings_schema, gitea_setup_status, ClusterConfig};
use crate::web_view::HistoryDelivery;
use crate::abi::{AtelierDomain, DomainExecutionFailed, DomainRequestError};
use chrono::Utc;
use serde_json::{json, Value};
use std::{
    collections::{HashMap, HashSet},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::sync::{
    oneshot,
    Mutex, Notify, OnceCell, RwLock,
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
        if ["truncated", "has_more"].iter().any(|key|
            val.get(*key).is_some_and(|flag| flag.as_bool() != Some(false)))
            || ["total", "count"].iter().any(|key|
                val.get(*key).is_some_and(|count| count.as_u64() != Some(arr.len() as u64)))
        {
            return Err(format!("{context}: 存储响应不完整或计数不一致"));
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

const OPEN_PHASES: &[&str] = &["requesting", "uncertain", "unresolved_uncertain", "executing", "releasing"];

fn valid_allocation_phase(phase: &str) -> bool {
    phase == "closed" || OPEN_PHASES.contains(&phase)
}

fn decode_allocation_rows(response: &Value, scope: &str) -> Result<Vec<(i64, AllocationRecord)>, String> {
    let rows = parse_rows_strict::<AllocationRecord>(response, scope, true)?;
    let envelopes = response.get("records").or_else(|| response.get("rows"))
        .or_else(|| response.get("items")).and_then(Value::as_array).ok_or("missing allocation envelopes")?;
    let mut seen = HashSet::new();
    rows.into_iter().zip(envelopes).map(|(record, envelope)| {
        let id = record.allocation_id.as_str();
        let created_at = envelope["created_at"].as_i64()
            .ok_or_else(|| format!("{scope}: missing native allocation timestamp"))?;
        if id.is_empty() || id.trim() != id || envelope["record_id"].as_str() != Some(format!("alloc:{id}").as_str())
            || !valid_allocation_phase(&record.session_phase) || !seen.insert(id.to_owned())
        {
            return Err(format!("{scope}: invalid allocation identity or phase"));
        }
        Ok((created_at, record))
    }).collect()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AllocationReadMode {
    NeedsAudit,
    Scoped,
    // A lost/cancelled write may complete after its local guard drops.
    // Use atomic whole-ledger reads for this generation after such a failure.
    WholeLedger,
}

#[cfg(test)]
mod allocation_audit_tests {
    use super::*;

    fn row(id: &str, phase: &str) -> Value {
        json!({"record_id":format!("alloc:{id}"), "created_at":1, "data":{
            "allocation_id":id, "runner_id":id, "provider_id":"provider_local", "spec_id":"linux-x64",
            "labels":[], "create_op_id":"op", "create_authorized":false, "start_authorized":false,
            "cleanup_pending":false, "session_phase":phase, "started_at":"2026-12-11T00:00:00Z"
        }})
    }

    #[test]
    fn audit_must_prove_unknown_phases_and_duplicate_or_aliased_ids_are_not_hidden() {
        let correct = [row("a", "unresolved_uncertain"), row("b", "closed")];
        assert_eq!(decode_allocation_rows(&json!({"items": correct}), "audit").unwrap().len(), 2);
        for bad in [row("bad", "future_active"), row("a", "closed")] {
            assert!(decode_allocation_rows(&json!({"items":[correct[0], bad]}), "audit").is_err());
        }
        let mut wrong = row("a", "executing");
        wrong["record_id"] = json!("alloc:other");
        assert!(decode_allocation_rows(&json!({"items":[wrong]}), "audit").is_err());
    }
}

/// Pure non-persistable runtime objects (never a second copy of business state).
pub struct ClusterRuntime {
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
    /// Tracks only whether this generation can prove scoped reads. The gate
    /// serializes allocation I/O, never Gitea or Provider RPCs.
    allocation_ledger: RwLock<AllocationReadMode>,
    pub reconcile_lock: Mutex<()>,
    pub reconcile_dirty: AtomicBool,
    reconcile_waiters: ReconcileWaiters,
    /// Explicitly tracks an `accepted` reconcile intent whose fast retries exhausted (R13/FI-18).
    pub reconcile_unconverged: AtomicBool,
    pub reconcile_wakeup: Notify,
    pub peers: Mutex<PeerRegistrationTracker>,
    // Terminal observation deduplication is independent of the capacity state lock.
    pub(crate) resource_job_write_lock: Mutex<()>,
    pub(crate) history_order_ready: OnceCell<()>,
    pub(crate) web_enabled: AtomicBool,
    pub(crate) web_dirty: Notify,
    pub(crate) web_view_pending: AtomicBool,
    pub(crate) web_revision: Mutex<i64>,
    pub(crate) web_task_patch: Mutex<HistoryDelivery>,
    pub(crate) supply_errors: Mutex<HashMap<String, String>>,
}

impl ClusterService {
    pub fn new(sdk: AtelierDomain) -> Self {
        Self {
                sdk,
                runtime: Mutex::new(ClusterRuntime {
                    spec_failure_cooldowns: HashMap::new(),
                }),
                state_lock: Mutex::new(()),
                allocation_ledger: RwLock::new(AllocationReadMode::NeedsAudit),
                reconcile_lock: Mutex::new(()),
                reconcile_dirty: AtomicBool::new(false),
                reconcile_waiters: ReconcileWaiters::default(),
                reconcile_unconverged: AtomicBool::new(false),
                reconcile_wakeup: Notify::new(),
                peers: Mutex::new(PeerRegistrationTracker::new()),
                resource_job_write_lock: Mutex::new(()),
                history_order_ready: OnceCell::new(),
                web_enabled: AtomicBool::new(false),
                web_dirty: Notify::new(),
                web_view_pending: AtomicBool::new(false),
                web_revision: Mutex::new(0),
                web_task_patch: Mutex::new(HistoryDelivery::default()),
                supply_errors: Mutex::new(HashMap::new()),
        }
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

    /// Event waits do not cause a fresh full-demand pass. Durable operations
    /// are supervised separately; transient snapshot failures still back off.
    fn waits_on_event_or_recovery(result: &Value) -> bool {
        result["incomplete_actions"].as_array().is_some_and(|actions|
            !actions.is_empty() && actions.iter().all(|reason|
                reason.as_str().is_some_and(|reason| matches!(
                    reason.split(':').next().unwrap_or(""),
                    "runner_start_pending" | "allocation_release_pending" | "hard_limit_release_pending"
                    | "withdraw_release_pending"
                    | "runner_idle_unverified" | "allocation_ownership_unknown"
                    | "runner_graceful_exit_pending" | "runner_graceful_signal_unverified" | "runner_graceful_exit_deadline_exceeded"
                    | "runner_capability_unsupported" | "allocation_create_pending"
                    | "missing_registration_token" | "gitea_configuration_missing"
                    | "instance_token_lookup_not_authorized" | "instance_token_mismatch"
                    | "pending_cleanup_identity_unverified" | "pending_cleanup_registration_unverified"
                ))
            )
        )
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
            let mut recovery_ran = false;
            tokio::select! {
                _ = self.reconcile_wakeup.notified() => {},
                _ = recovery_tick.tick() => {
                    // This reads only durable unfinished allocations, not Gitea demand.
                    self.retry_pending_releases_and_uncertain().await;
                    recovery_ran = true;
                    ticks = ticks.wrapping_add(1);
                    if ticks % 6 != 0 || !self.reconcile_unconverged.load(Ordering::Acquire) {
                        continue;
                    }
                }
            }
            let mut consecutive_failures = 0usize;
            while self.reconcile_dirty.swap(false, Ordering::AcqRel) {
                let callers = self.reconcile_waiters.begin_pass();
                // Make progress on persisted withdrawals even when the bounded
                // reconcile loop repeatedly wakes ahead of the supervision tick.
                if !recovery_ran {
                    self.retry_pending_releases_and_uncertain().await;
                }
                recovery_ran = false;
                let result = self.run_reconcile().await;
                for caller in callers {
                    let reply = result.as_ref().map(Clone::clone).map_err(|err| DomainExecutionFailed(err.0.clone()));
                    let _ = caller.send(reply);
                }
                let outcome = match result {
                    Ok(val) if val.get("reconciled").and_then(Value::as_bool) == Some(true)
                        || Self::waits_on_event_or_recovery(&val) => Ok(()),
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
    /// - Leaves existing Runner and Allocation ownership untouched.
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

        // The cutover is offline and explicit. Never consume a pre-cutover
        // runtime schema, even if it consists only of historical closed rows.
        let schema = self.sdk.storage_query(json!({ "record_id": "runtime_schema", "category": "cluster_runtime", "limit": 1 })).await?;
        let versions = extract_rows_strict(&schema, "Cluster runtime schema", false).map_err(to_err)?;
        if versions.is_empty() {
            for category in ["runner", "allocation", "pending_cleanup"] {
                let old = self.sdk.storage_query(json!({ "category": category, "limit": 1 })).await?;
                if !extract_rows_strict(&old, "pre-cutover runtime presence", false).map_err(to_err)?.is_empty() {
                    return Err(to_err("Cluster runtime cutover required: verify no active work/resources or cleanup obligations, back up, and use a fresh runtime store; preserve saved credentials".into()));
                }
            }
            self.sdk.storage_insert("runtime_schema", "cluster_runtime", json!({"version": 3}), true).await?;
        } else if versions[0]["version"].as_u64() != Some(3) {
            return Err(to_err("Unsupported Cluster runtime schema".into()));
        }
        // Bootstrap preserves saved credentials and does not rewrite runtime rows.
        if !has_saved_config {
            self.sdk.storage_insert("global", "config", json!(cfg), true).await?;
        }
        self.prepare_history_order().await?;
        self.persist_meta(&cfg).await.map_err(|e| to_err(e.0.to_string()))?;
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
        let mut seen = std::collections::HashSet::new();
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
            let records = decode_allocation_rows(&res, &format!("allocation phase {phase}"))
                .map_err(|e| fail("storage_error", e, true))?;
            for (created_at, record) in records {
                // Kernel can match top-level params or data. This reader owns
                // decisions about persisted data, never a params-only match.
                if record.session_phase != *phase || !seen.insert(record.allocation_id.clone()) {
                    return Err(fail("storage_error", "分配阶段查询不一致，等待重新读取", true));
                }
                out.push((created_at, record));
            }
        }
        // Preserve the order of a single native category scan across phases.
        out.sort_unstable_by(|(ta, a), (tb, b)| ta.cmp(tb).then(a.allocation_id.cmp(&b.allocation_id)));
        Ok(out.into_iter().map(|(_, record)| record).collect())
    }

    pub async fn load_open_allocations(&self) -> Result<Vec<AllocationRecord>, DomainExecutionFailed> {
        self.load_allocation_snapshot(OPEN_PHASES).await
    }

    pub(crate) async fn load_allocation_snapshot(&self, phases: &[&str]) -> Result<Vec<AllocationRecord>, DomainExecutionFailed> {
        let guard = self.allocation_ledger.read().await;
        match *guard {
            AllocationReadMode::Scoped => return self.load_allocations_by_phases(phases).await,
            AllocationReadMode::WholeLedger => return self.load_whole_allocation_snapshot(phases).await,
            AllocationReadMode::NeedsAudit => {}
        }
        drop(guard);
        let mut audit = self.allocation_ledger.write().await;
        match *audit {
            AllocationReadMode::Scoped => self.load_allocations_by_phases(phases).await,
            AllocationReadMode::WholeLedger => self.load_whole_allocation_snapshot(phases).await,
            AllocationReadMode::NeedsAudit => {
                let rows = self.load_whole_allocation_snapshot(phases).await?;
                *audit = AllocationReadMode::Scoped;
                Ok(rows)
            }
        }
    }

    async fn load_whole_allocation_snapshot(&self, phases: &[&str]) -> Result<Vec<AllocationRecord>, DomainExecutionFailed> {
        // Verify all persisted identities and phases before relying on an
        // equality allow-list. A bad existing row never enables scoped reads.
        let res = self.sdk.storage_query(json!({ "category": "allocation", "limit": u32::MAX }))
            .await.map_err(|e| fail("storage_error", e.to_string(), true))?;
        let rows = decode_allocation_rows(&res, "allocation ledger audit")
            .map_err(|e| fail("storage_error", e, true))?;
        Ok(rows.into_iter().filter_map(|(_, row)| phases.contains(&row.session_phase.as_str()).then_some(row)).collect())
    }

    pub async fn persist_meta(&self, cfg: &ClusterConfig) -> Result<(), DomainExecutionFailed> {
        let meta = json!({
            "cluster_status": "ready",
            "gitea_url": cfg.gitea_url,
            "gitea_setup": gitea_setup_status(cfg),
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

    pub async fn persist_allocation(&self, allocation: &AllocationRecord) -> bool {
        if allocation.allocation_id.is_empty() || allocation.allocation_id.trim() != allocation.allocation_id
            || !valid_allocation_phase(&allocation.session_phase) { return false; }
        let mut writer = self.allocation_ledger.write().await;
        let previous = std::mem::replace(&mut *writer, AllocationReadMode::WholeLedger);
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
            Ok(_) => {
                *writer = previous;
                true
            }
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
        self.notify_view_changed(category, record_id, None).await;
    }

    pub(crate) async fn notify_view_changed(&self, category: &str, record_id: Option<&str>, history_changed: Option<bool>) {
        if self.web_enabled.load(Ordering::Acquire) {
            if category == "resource_jobs" && history_changed == Some(true) {
                if let Some(key) = record_id {
                    self.web_task_patch.lock().await.insert(key.to_owned());
                }
            }
            self.mark_web_view_pending();
        }
        let _ = self
            .sdk
            .notify(
                "info",
                &format!("cluster {category} updated"),
                "StateChanged",
                json!({ "category": category, "record_id": record_id, "history_changed": history_changed }),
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
            None => match self.lookup_domain_generation("runnermeld_web").await {
                Some(g) => g,
                None => return false,
            },
        };
        let delays = [0u64, 500, 1000, 2000, 4000];
        for delay_ms in delays {
            if delay_ms > 0 {
                tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                let tracker = self.peers.lock().await;
                if tracker.is_registered("runnermeld_web", gen) {
                    return true;
                }
                if tracker.current_active_generation("runnermeld_web") != Some(gen) {
                    return false;
                }
            }
            if self
                .sdk
                .request(
                    "runnermeld_web.register_settings_schema",
                    "RegisterSettingsSchema",
                    json!({}),
                    build_settings_schema(),
                    Some(Duration::from_secs(3)),
                )
                .await
                .is_ok()
            {
                let committed = self.peers.lock().await.mark_registered_if_current("runnermeld_web", gen);
                if committed {
                    let _ = self
                        .sdk
                        .log("INFO", "Registered cluster settings schema with web host", json!({}))
                        .await;
                }
                return committed;
            }
            self.peers.lock().await.mark_unregistered("runnermeld_web");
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
                if st.domain_id == "runnermeld_web" {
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
            if self.web_enabled.load(Ordering::Acquire) {
                self.mark_web_view_pending();
            }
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

    pub async fn notify_provider_changed(&self, source_domain: &str, data: Value) -> Result<Value, DomainExecutionFailed> {
        let provider_id = data
            .get("provider_id")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string();
        if !provider_id.starts_with("provider_") {
            return Err(fail("invalid_request", "notify_provider_changed 必须提供合法的 provider_id", false));
        }
        let has_fact = data.get("resource_fact").is_some();
        if has_fact && source_domain != provider_id {
            return Err(fail("unauthorized", "Resource facts must come from their owning Provider", false));
        }
        self.request_reconcile();
        if self.web_enabled.load(Ordering::Acquire) {
            self.mark_web_view_pending();
        }
        let result = if has_fact {
            Some(self.record_provider_resource_fact(&provider_id, &data).await?)
        } else {
            None
        };
        Ok(json!({
            "accepted": true,
            "acknowledged": true,
            "reconcile_queued": true,
            "provider_id": provider_id,
            "resource_fact_status": result,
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
        assert!(extract_rows_strict(&json!({"items": [], "count": 1}), "bad count", true).is_err());
        assert!(extract_rows_strict(&json!({"items": [], "has_more": null}), "bad flag", true).is_err());
        assert!(extract_rows_strict(&json!({"items": [], "count": 0}), "empty actual", true).is_ok());
        // Single-record lookup (require_complete = false) allows total > 1
        assert_eq!(extract_rows_strict(&json!({"records": [{"a": 1}], "total": 2}), "one", false).unwrap().len(), 1);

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
