//! RunnerMeld `cluster` domain (Rust + packaged `atelier-sdk` 0.0.4).
//!
//! Owns logical Runner registration records, daemon availability states, and
//! execution session allocation ledgers in `store_cluster`. Reads provider specs
//! directly from `store_provider_*` via `kernel.storage` — zero state replicas
//! and zero secondary scheduling.

mod daemon_manager;
mod reconciler;

use atelier_sdk::{AtelierDomain, DomainExecutionFailed};
use chrono::Utc;
use daemon_manager::{
    build_ephemeral_bootstrap_script, cleanup_permanent_runner_identity, list_gitea_actions_jobs,
    runner_work_dir, DaemonEvent, DaemonManager, GiteaActionJob,
};
use reconciler::{
    build_settings_schema, normalize_arch, normalize_os, parse_runner_index, reconcile_runners,
    redacted_config_json, validate_config_update, ClusterConfig, RunnerRecord, SharedPoolSnapshot,
    SpecSupply,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::Duration,
};
use tokio::sync::{
    mpsc::{unbounded_channel, UnboundedReceiver, UnboundedSender},
    Mutex,
};
use uuid::Uuid;

fn now_iso() -> String {
    Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

fn fail(code: &str, message: impl Into<String>, retryable: bool) -> DomainExecutionFailed {
    DomainExecutionFailed(json!({
        "error": {
            "code": code,
            "message": message.into(),
            "retryable": retryable,
            "details": {}
        }
    }))
}

fn extract_rows(val: &Value) -> Vec<Value> {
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

#[derive(Clone, Debug, Serialize, Deserialize)]
struct AllocationRecord {
    allocation_id: String,
    runner_id: String,
    provider_id: String,
    spec_id: String,
    resource_id: Option<String>,
    #[serde(default)]
    gitea_job_id: Option<u64>,
    create_op_id: String,
    release_op_id: Option<String>,
    session_phase: String,
    started_at: String,
    finished_at: Option<String>,
}

struct ClusterState {
    config: ClusterConfig,
    runners: HashMap<String, RunnerRecord>,
    allocations: HashMap<String, AllocationRecord>,
    op_dedup: HashMap<String, Value>,
    failed_job_cooldowns: HashMap<(u64, String), tokio::time::Instant>,
    daemons: DaemonManager,
}

struct ClusterService {
    sdk: AtelierDomain,
    state: Mutex<ClusterState>,
    reconcile_lock: Mutex<()>,
    daemon_tx: UnboundedSender<DaemonEvent>,
}

impl ClusterService {
    fn new(sdk: AtelierDomain) -> (Self, UnboundedReceiver<DaemonEvent>) {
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

    async fn bootstrap(&self) {
        let mut st = self.state.lock().await;

        if let Ok(res) = self.sdk.storage_query(json!({ "record_id": "global" })).await {
            if let Some(first) = extract_rows(&res).into_iter().next() {
                if let Ok(cfg) = serde_json::from_value::<ClusterConfig>(first) {
                    st.config = cfg;
                }
            }
        }

        if let Ok(res) = self.sdk.storage_query(json!({ "category": "runner", "limit": 500 })).await {
            for row in extract_rows(&res) {
                if let Ok(mut rec) = serde_json::from_value::<RunnerRecord>(row) {
                    // Reset live daemon states from any prior crashed generation before reconciling
                    if matches!(
                        rec.daemon_state.as_str(),
                        "online_idle" | "online_busy" | "starting" | "draining"
                    ) {
                        rec.daemon_state = "offline".to_string();
                        rec.active_allocation_id = None;
                    }
                    st.runners.insert(rec.runner_id.clone(), rec);
                }
            }
        }

        if let Ok(res) = self.sdk.storage_query(json!({ "category": "allocation", "limit": 200 })).await {
            for row in extract_rows(&res) {
                if let Ok(alloc) = serde_json::from_value::<AllocationRecord>(row) {
                    st.allocations.insert(alloc.allocation_id.clone(), alloc);
                }
            }
        }

        if let Ok(res) = self.sdk.storage_query(json!({ "category": "op_dedup", "limit": 500 })).await {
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
        let _ = self
            .sdk
            .storage_insert("global", "config", json!(st.config), true)
            .await;
    }

    async fn persist_meta_locked(&self, st: &ClusterState) -> Result<(), DomainExecutionFailed> {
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

    async fn notify_changed(&self, category: &str, record_id: Option<&str>) {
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

    async fn register_settings_with_ui(&self) {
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

    /// Read authoritative supply status & shared concurrency pools directly from each active `store_provider_*` table.
    async fn read_live_supply(
        &self,
    ) -> (
        HashSet<String>,
        HashMap<(String, String), SpecSupply>,
        HashMap<(String, String), SharedPoolSnapshot>,
    ) {
        let mut active_set = HashSet::new();
        let mut supply_map = HashMap::new();
        let mut shared_pools = HashMap::new();
        let Ok(rt) = self.sdk.query_runtime(json!({})).await else {
            return (active_set, supply_map, shared_pools);
        };

        let mut active_providers = Vec::new();
        if let Some(arr) = rt.get("domains").and_then(Value::as_array) {
            for item in arr {
                let did = item
                    .get("domain_id")
                    .or_else(|| item.get("domain"))
                    .and_then(Value::as_str)
                    .unwrap_or("");
                let status = item
                    .get("status")
                    .or_else(|| item.get("state"))
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_lowercase();
                if did.starts_with("provider_") && status == "active" {
                    active_providers.push(did.to_string());
                }
            }
        } else if let Some(obj) = rt.get("domains").and_then(Value::as_object) {
            for (did, item) in obj {
                let status = item
                    .get("status")
                    .or_else(|| item.get("state"))
                    .and_then(Value::as_str)
                    .or_else(|| item.as_str())
                    .unwrap_or("")
                    .to_lowercase();
                if did.starts_with("provider_") && status == "active" {
                    active_providers.push(did.clone());
                }
            }
        }

        for pid in active_providers {
            active_set.insert(pid.clone());
            let mut meta_ok = false;
            let mut display_name = pid.clone();
            let mut spec_to_pool: HashMap<String, String> = HashMap::new();

            if let Ok(res) = self
                .sdk
                .storage_query(json!({ "domain": pid, "record_id": "state" }))
                .await
            {
                if let Some(m) = extract_rows(&res).first() {
                    meta_ok = m.get("enabled").and_then(Value::as_bool).unwrap_or(false)
                        && m.get("status").and_then(Value::as_str).unwrap_or("") != "disabled";
                    if let Some(dn) = m.get("display_name").and_then(Value::as_str) {
                        if !dn.trim().is_empty() {
                            display_name = dn.trim().to_string();
                        }
                    }
                    if let Some(arr) = m.get("shared_pools").and_then(Value::as_array) {
                        for pval in arr {
                            if let Ok(pool) = serde_json::from_value::<SharedPoolSnapshot>(pval.clone()) {
                                for s in &pool.spec_ids {
                                    spec_to_pool.insert(s.clone(), pool.pool_id.clone());
                                }
                                shared_pools.insert((pid.clone(), pool.pool_id.clone()), pool);
                            }
                        }
                    }
                }
            }

            if let Ok(res) = self
                .sdk
                .storage_query(json!({ "domain": pid, "category": "spec", "limit": 200 }))
                .await
            {
                for spec in extract_rows(&res) {
                    let Some(sid) = spec.get("spec_id").and_then(Value::as_str) else {
                        continue;
                    };
                    let os = spec.get("os").and_then(Value::as_str).unwrap_or("");
                    let arch = spec.get("arch").and_then(Value::as_str).unwrap_or("");
                    let gpu = spec
                        .get("hardware")
                        .and_then(|h| h.get("gpu"))
                        .and_then(Value::as_str)
                        .map(ToString::to_string);
                    let pool_id = spec
                        .get("pool_id")
                        .and_then(Value::as_str)
                        .map(ToString::to_string)
                        .or_else(|| spec_to_pool.get(sid).cloned());
                    supply_map.insert(
                        (pid.clone(), sid.to_string()),
                        SpecSupply {
                            provider_id: pid.clone(),
                            provider_display_name: display_name.clone(),
                            spec_id: sid.to_string(),
                            os: normalize_os(os, sid),
                            arch: normalize_arch(arch, sid),
                            gpu,
                            provider_enabled: meta_ok,
                            spec_enabled: spec.get("enabled").and_then(Value::as_bool).unwrap_or(false),
                            allocatable: spec.get("allocatable").and_then(Value::as_bool).unwrap_or(false),
                            supply_stage: spec
                                .get("supply_stage")
                                .and_then(Value::as_str)
                                .unwrap_or("blocked")
                                .to_string(),
                            allocatable_reason: spec
                                .get("allocatable_reason")
                                .and_then(Value::as_str)
                                .map(ToString::to_string),
                            capacity: spec.get("capacity").and_then(Value::as_u64).unwrap_or(0) as usize,
                            active_count: spec.get("active_count").and_then(Value::as_u64).unwrap_or(0) as usize,
                            pool_id,
                        },
                    );
                }
            }
        }

        (active_set, supply_map, shared_pools)
    }

    async fn run_reconcile(&self) -> Result<Value, DomainExecutionFailed> {
        let _reconcile_guard = self.reconcile_lock.lock().await;
        let (active_providers, supply, shared_pools) = self.read_live_supply().await;
        let now = now_iso();

        // Phase 1: Plan auto-creates, scale-downs, and state transitions
        let (to_create, to_remove, initial_changed, native_mode, runner_bin, gitea_url, default_token) = {
            let mut st = self.state.lock().await;
            let cfg_snap = st.config.clone();
            let outcome = reconcile_runners(
                &mut st.runners,
                &active_providers,
                &supply,
                &shared_pools,
                &cfg_snap,
                &now,
            );
            (
                outcome.to_create,
                outcome.to_remove,
                outcome.changed,
                cfg_snap.runner_mode == "native",
                cfg_snap.runner_binary,
                cfg_snap.gitea_url,
                cfg_snap.default_registration_token,
            )
        };

        // Phase 2: Register newly derived logical runners outside the state lock
        // Only `provider_local` registers & hosts a persistent local `act_runner` on this machine;
        // cloud providers execute via on-demand ephemeral cloud `act_runner --ephemeral` instances.
        let mut created_records: Vec<RunnerRecord> = Vec::new();
        for mut rec in to_create {
            let is_local = rec.provider_id == "provider_local";
            if native_mode && is_local {
                let already_has_identity = runner_work_dir(&rec.runner_id).join(".runner").exists();
                if already_has_identity {
                    rec.registration_state = "registered".to_string();
                    rec.last_error = None;
                } else if default_token.trim().is_empty() {
                    rec.registration_state = "unregistered".to_string();
                    rec.daemon_state = "offline".to_string();
                    rec.matrix_state = "offline".to_string();
                    rec.constrained_reason = Some("缺少默认 Gitea 注册令牌".to_string());
                    rec.last_error = Some("请在 Cluster 设置中配置默认 Gitea 注册令牌".to_string());
                } else {
                    let tmp_mgr = DaemonManager::new();
                    match tmp_mgr
                        .register_native(
                            &self.sdk,
                            &runner_bin,
                            &gitea_url,
                            &rec.runner_id,
                            &rec.gitea_runner_name,
                            &rec.labels,
                            &default_token,
                        )
                        .await
                    {
                        Ok(()) => {
                            rec.registration_state = "registered".to_string();
                            rec.last_error = None;
                            let _ = self
                                .sdk
                                .log(
                                    "INFO",
                                    &format!("Auto-registered local runner {} ({}/{})", rec.runner_id, rec.provider_id, rec.spec_id),
                                    json!({}),
                                )
                                .await;
                        }
                        Err(err_msg) => {
                            rec.registration_state = "failed".to_string();
                            rec.daemon_state = "error".to_string();
                            rec.matrix_state = "offline".to_string();
                            rec.constrained_reason = Some("自动注册失败".to_string());
                            rec.last_error = Some(err_msg.clone());
                            let _ = self
                                .sdk
                                .log("WARN", &format!("Auto-register {} failed: {err_msg}", rec.runner_id), json!({}))
                                .await;
                        }
                    }
                }
            } else {
                rec.registration_state = "registered".to_string();
            }
            created_records.push(rec);
        }

        // Phase 3: Commit created/removed runners, evaluate final states, and sync daemons
        let (changed_vec, removed_ids, total, online, admin_token_for_cleanup) = {
            let mut st = self.state.lock().await;
            let mut changed_ids: HashSet<String> = initial_changed.into_iter().collect();
            let mut removed_ids: Vec<String> = Vec::new();

            for rec in created_records {
                if !st.runners.contains_key(&rec.runner_id) {
                    changed_ids.insert(rec.runner_id.clone());
                    st.runners.insert(rec.runner_id.clone(), rec);
                }
            }

            for rid in &to_remove {
                if let Some(r) = st.runners.get(rid) {
                    if r.active_allocation_id.is_some() || r.daemon_state == "online_busy" {
                        continue;
                    }
                }
                st.daemons.stop_daemon(rid).await;
                let _ = self
                    .sdk
                    .storage_delete(json!({ "record_id": format!("runner:{rid}") }))
                    .await;
                if st.runners.remove(rid).is_some() {
                    removed_ids.push(rid.clone());
                    changed_ids.remove(rid);
                }
            }

            let cfg_snap = st.config.clone();
            let admin_tok = cfg_snap.admin_api_token.clone();
            let pass2 = reconcile_runners(
                &mut st.runners,
                &active_providers,
                &supply,
                &shared_pools,
                &cfg_snap,
                &now,
            );
            for rid in pass2.changed {
                changed_ids.insert(rid);
            }

            if native_mode {
                let runner_list: Vec<(String, Vec<String>, bool)> = st
                    .runners
                    .values()
                    .map(|r| {
                        let should_run = r.provider_id == "provider_local"
                            && matches!(
                                r.daemon_state.as_str(),
                                "online_idle" | "online_busy" | "starting" | "draining"
                            );
                        (r.runner_id.clone(), r.labels.clone(), should_run)
                    })
                    .collect();
                for (rid, labels, should_run) in runner_list {
                    if let Err(err_msg) = st
                        .daemons
                        .sync_daemon(&self.sdk, &runner_bin, &rid, &labels, should_run, &self.daemon_tx)
                        .await
                    {
                        if let Some(rec) = st.runners.get_mut(&rid) {
                            rec.daemon_state = "error".to_string();
                            rec.matrix_state = "offline".to_string();
                            rec.constrained_reason = Some("守护进程启动失败".to_string());
                            rec.last_error = Some(err_msg);
                            rec.updated_at = now.clone();
                            changed_ids.insert(rid);
                        }
                    }
                }
            } else {
                st.daemons.stop_all().await;
            }

            for rid in &changed_ids {
                if let Some(rec) = st.runners.get(rid) {
                    self.sdk
                        .storage_insert(&format!("runner:{rid}"), "runner", json!(rec), true)
                        .await
                        .map_err(|e| fail("storage_error", e.to_string(), true))?;
                }
            }
            let total = st.runners.len();
            let online = st
                .runners
                .values()
                .filter(|r| matches!(r.matrix_state.as_str(), "idle" | "busy"))
                .count();
            let mut changed_vec: Vec<String> = changed_ids.into_iter().collect();
            changed_vec.sort();
            (changed_vec, removed_ids, total, online, admin_tok)
        };

        // Clean up remote Gitea runner records & local `.runner` files for permanently scaled-down runners
        for rid in &removed_ids {
            match cleanup_permanent_runner_identity(&gitea_url, &admin_token_for_cleanup, rid).await {
                Ok(Some(gid)) => {
                    let _ = self
                        .sdk
                        .log("INFO", &format!("Removed scaled-down runner {rid} from Gitea (id={gid})"), json!({}))
                        .await;
                }
                Ok(None) => {}
                Err(e) => {
                    let _ = self
                        .sdk
                        .log("WARN", &format!("Remote Gitea cleanup for {rid} failed: {e}"), json!({}))
                        .await;
                }
            }
        }

        if !changed_vec.is_empty() || !removed_ids.is_empty() {
            self.notify_changed("runner", None).await;
        }

        Ok(json!({
            "reconciled": true,
            "total_runners": total,
            "online_runners": online,
            "changed_runners": changed_vec,
            "observed_at": now,
        }))
    }

    async fn get_config(&self) -> Value {
        let st = self.state.lock().await;
        json!({ "values": redacted_config_json(&st.config) })
    }

    async fn set_config(&self, data: Value) -> Result<Value, DomainExecutionFailed> {
        let op_id = data.get("operation_id").and_then(Value::as_str).unwrap_or("").to_string();
        let values = data.get("values").unwrap_or(&data);

        let (result, mode_changed) = {
            let mut st = self.state.lock().await;
            if !op_id.is_empty() {
                if let Some(cached) = st.op_dedup.get(&op_id) {
                    return Ok(cached.clone());
                }
            }
            let prev_mode = st.config.runner_mode.clone();
            let next_cfg = validate_config_update(&st.config, values)
                .map_err(|e| fail("invalid_request", e, false))?;
            let mode_changed = prev_mode != next_cfg.runner_mode;
            st.config = next_cfg;
            self.sdk
                .storage_insert("global", "config", json!(st.config), true)
                .await
                .map_err(|e| fail("storage_error", e.to_string(), true))?;
            self.persist_meta_locked(&st).await?;

            let out = json!({ "updated": true, "values": redacted_config_json(&st.config) });
            if !op_id.is_empty() {
                st.op_dedup.insert(op_id.clone(), out.clone());
                let _ = self
                    .sdk
                    .storage_insert(
                        &format!("op:{op_id}"),
                        "op_dedup",
                        json!({ "operation_id": op_id, "action": "set_config", "result": out, "updated_at": now_iso() }),
                        true,
                    )
                    .await;
            }
            (out, mode_changed)
        };

        if mode_changed {
            let _ = self.run_reconcile().await;
        }
        self.notify_changed("cluster_meta", Some("state")).await;
        Ok(result)
    }

    async fn register_runner(&self, data: Value) -> Result<Value, DomainExecutionFailed> {
        let op_id = data.get("operation_id").and_then(Value::as_str).unwrap_or("").trim().to_string();
        let provider_id = data.get("provider_id").and_then(Value::as_str).unwrap_or("").trim().to_string();
        let spec_id = data.get("spec_id").and_then(Value::as_str).unwrap_or("").trim().to_string();
        let explicit_token = data
            .get("registration_token")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string();

        if !provider_id.starts_with("provider_") || spec_id.is_empty() {
            return Err(fail("invalid_request", "必须指定合法的 provider_id 与 spec_id", false));
        }

        // Verify target spec exists in authoritative store_provider_<id>
        let spec_check = self
            .sdk
            .storage_query(json!({ "domain": provider_id, "record_id": format!("spec:{spec_id}") }))
            .await
            .map_err(|e| fail("provider_unavailable", e.to_string(), true))?;
        if extract_rows(&spec_check).is_empty() {
            return Err(fail(
                "not_found",
                format!("厂商 '{provider_id}' 中不存在规格 '{spec_id}'"),
                false,
            ));
        }

        let labels: Vec<String> = data
            .get("labels")
            .and_then(Value::as_array)
            .map(|a| {
                a.iter()
                    .filter_map(Value::as_str)
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .collect()
            })
            .unwrap_or_default();
        if labels.is_empty() {
            return Err(fail("invalid_request", "至少需要提供一个 Gitea 标签", false));
        }

        let raw_runners = data
            .get("runners")
            .and_then(Value::as_array)
            .ok_or_else(|| fail("invalid_request", "runners 必须为非空数组", false))?;
        if raw_runners.is_empty() {
            return Err(fail("invalid_request", "runners 不能为空", false));
        }
        let admin_enabled = data.get("admin_enabled").and_then(Value::as_bool).unwrap_or(true);

        let created_ids = {
            let mut st = self.state.lock().await;
            if !op_id.is_empty() {
                if let Some(cached) = st.op_dedup.get(&op_id) {
                    return Ok(cached.clone());
                }
            }

            let acquire_timeout = data
                .get("acquire_timeout_seconds")
                .and_then(Value::as_u64)
                .unwrap_or(st.config.default_acquire_timeout_seconds);
            let max_exec = data
                .get("max_exec_seconds")
                .and_then(Value::as_u64)
                .unwrap_or(st.config.default_max_exec_seconds);

            let mut to_insert = Vec::new();
            for item in raw_runners {
                let rid = item
                    .get("runner_id")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .trim()
                    .to_string();
                if rid.is_empty() {
                    return Err(fail("invalid_request", "每个 runner 必须包含非空 runner_id", false));
                }
                if st.runners.contains_key(&rid) {
                    return Err(fail("conflict", format!("逻辑 Runner '{rid}' 已存在"), false));
                }
                let display_name = item
                    .get("display_name")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .unwrap_or(&rid)
                    .to_string();
                to_insert.push(RunnerRecord {
                    runner_id: rid.clone(),
                    provider_id: provider_id.clone(),
                    spec_id: spec_id.clone(),
                    display_name,
                    gitea_runner_name: format!("rm-{rid}"),
                    labels: labels.clone(),
                    admin_enabled,
                    registration_state: "registered".to_string(),
                    daemon_state: "offline".to_string(),
                    matrix_state: "offline".to_string(),
                    constrained_reason: None,
                    os: normalize_os("", &spec_id),
                    arch: normalize_arch("", &spec_id),
                    index: parse_runner_index(&rid).unwrap_or(1),
                    pool_id: None,
                    managed: true,
                    acquire_timeout_seconds: acquire_timeout,
                    max_exec_seconds: max_exec,
                    active_allocation_id: None,
                    last_error: None,
                    updated_at: now_iso(),
                });
            }

            let native_mode = st.config.runner_mode == "native";
            let runner_bin = st.config.runner_binary.clone();
            let gitea_url = st.config.gitea_url.clone();
            let effective_token = if !explicit_token.is_empty() {
                explicit_token.clone()
            } else {
                st.config.default_registration_token.clone()
            };
            if native_mode && effective_token.is_empty() {
                return Err(fail(
                    "invalid_request",
                    "native 模式需要提供 Gitea Runner 注册令牌（可在注册弹窗填写，或在 cluster 设置中配置默认注册令牌）",
                    false,
                ));
            }

            let mut ids = Vec::new();
            for rec in to_insert {
                if native_mode {
                    st.daemons
                        .register_native(
                            &self.sdk,
                            &runner_bin,
                            &gitea_url,
                            &rec.runner_id,
                            &rec.gitea_runner_name,
                            &rec.labels,
                            &effective_token,
                        )
                        .await
                        .map_err(|e| fail("provider_error", e, false))?;
                }
                self.sdk
                    .storage_insert(&format!("runner:{}", rec.runner_id), "runner", json!(rec), true)
                    .await
                    .map_err(|e| fail("storage_error", e.to_string(), true))?;
                ids.push(rec.runner_id.clone());
                st.runners.insert(rec.runner_id.clone(), rec);
            }

            let out = json!({ "registered": true, "runner_ids": ids });
            if !op_id.is_empty() {
                st.op_dedup.insert(op_id.clone(), out.clone());
                let _ = self
                    .sdk
                    .storage_insert(
                        &format!("op:{op_id}"),
                        "op_dedup",
                        json!({ "operation_id": op_id, "action": "register_runner", "result": out, "updated_at": now_iso() }),
                        true,
                    )
                    .await;
            }
            ids
        };

        let _ = self.run_reconcile().await;
        self.notify_changed("runner", None).await;
        Ok(json!({ "registered": true, "runner_ids": created_ids }))
    }

    async fn update_runner(&self, data: Value) -> Result<Value, DomainExecutionFailed> {
        let rid = data.get("runner_id").and_then(Value::as_str).unwrap_or("").trim().to_string();
        if rid.is_empty() {
            return Err(fail("invalid_request", "update_runner 必须提供 runner_id", false));
        }
        if data.get("provider_id").is_some() || data.get("spec_id").is_some() {
            return Err(fail("invalid_request", "逻辑 Runner 的 (provider_id, spec_id) 静态绑定不可更改", false));
        }

        let updated = {
            let mut st = self.state.lock().await;
            let rec = st
                .runners
                .get_mut(&rid)
                .ok_or_else(|| fail("not_found", format!("未找到逻辑 Runner '{rid}'"), false))?;

            if let Some(name) = data.get("display_name").and_then(Value::as_str).map(str::trim) {
                if !name.is_empty() {
                    rec.display_name = name.to_string();
                }
            }
            if let Some(arr) = data.get("labels").and_then(Value::as_array) {
                let labels: Vec<String> = arr
                    .iter()
                    .filter_map(Value::as_str)
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .collect();
                if labels.is_empty() {
                    return Err(fail("invalid_request", "labels 不能为空", false));
                }
                rec.labels = labels;
            }
            if let Some(t) = data.get("acquire_timeout_seconds").and_then(Value::as_u64) {
                rec.acquire_timeout_seconds = t;
            }
            if let Some(t) = data.get("max_exec_seconds").and_then(Value::as_u64) {
                rec.max_exec_seconds = t;
            }
            rec.updated_at = now_iso();
            let snapshot = rec.clone();
            self.sdk
                .storage_insert(&format!("runner:{rid}"), "runner", json!(snapshot), true)
                .await
                .map_err(|e| fail("storage_error", e.to_string(), true))?;
            snapshot
        };

        self.notify_changed("runner", Some(&format!("runner:{rid}"))).await;
        Ok(json!({ "updated": true, "runner": updated }))
    }

    async fn remove_runner(&self, data: Value) -> Result<Value, DomainExecutionFailed> {
        let rid = data.get("runner_id").and_then(Value::as_str).unwrap_or("").trim().to_string();
        if rid.is_empty() {
            return Err(fail("invalid_request", "remove_runner 必须提供 runner_id", false));
        }

        {
            let mut st = self.state.lock().await;
            let rec = st
                .runners
                .get(&rid)
                .ok_or_else(|| fail("not_found", format!("未找到逻辑 Runner '{rid}'"), false))?;
            if !matches!(rec.daemon_state.as_str(), "offline" | "offline_supply" | "error")
                || rec.active_allocation_id.is_some()
            {
                return Err(fail(
                    "conflict",
                    format!("逻辑 Runner '{rid}' 当前处于 {}，请先停用排空后再移除", rec.daemon_state),
                    false,
                ));
            }
            st.daemons.stop_daemon(&rid).await;
            self.sdk
                .storage_delete(json!({ "record_id": format!("runner:{rid}") }))
                .await
                .map_err(|e| fail("storage_error", e.to_string(), true))?;
            st.runners.remove(&rid);
        }

        self.notify_changed("runner", Some(&format!("runner:{rid}"))).await;
        Ok(json!({ "removed": true, "runner_id": rid }))
    }

    async fn set_runner_enabled(&self, data: Value) -> Result<Value, DomainExecutionFailed> {
        let Some(enabled) = data.get("enabled").and_then(Value::as_bool) else {
            return Err(fail("invalid_request", "enabled 必须为布尔值", false));
        };
        let rid_opt = data.get("runner_id").and_then(Value::as_str).map(str::trim).filter(|s| !s.is_empty());
        let pid_opt = data.get("provider_id").and_then(Value::as_str).map(str::trim).filter(|s| !s.is_empty());
        let sid_opt = data.get("spec_id").and_then(Value::as_str).map(str::trim).filter(|s| !s.is_empty());

        if rid_opt.is_none() && pid_opt.is_none() {
            return Err(fail("invalid_request", "必须指定 runner_id 或 provider_id", false));
        }

        let matched = {
            let mut st = self.state.lock().await;
            let mut targets = Vec::new();
            for rec in st.runners.values_mut() {
                let hit = if let Some(rid) = rid_opt {
                    rec.runner_id == rid
                } else {
                    let pid_match = pid_opt.map(|p| rec.provider_id == p).unwrap_or(true);
                    let sid_match = sid_opt.map(|s| rec.spec_id == s).unwrap_or(true);
                    pid_match && sid_match
                };
                if hit {
                    rec.admin_enabled = enabled;
                    rec.updated_at = now_iso();
                    targets.push(rec.clone());
                }
            }
            if targets.is_empty() {
                return Err(fail("not_found", "未找到匹配的逻辑 Runner", false));
            }
            for rec in &targets {
                self.sdk
                    .storage_insert(&format!("runner:{}", rec.runner_id), "runner", json!(rec), true)
                    .await
                    .map_err(|e| fail("storage_error", e.to_string(), true))?;
            }
            targets.into_iter().map(|r| r.runner_id).collect::<Vec<_>>()
        };

        let _ = self.run_reconcile().await;
        self.notify_changed("runner", None).await;
        Ok(json!({ "updated": true, "enabled": enabled, "runner_ids": matched }))
    }

    /// Invoked when a native `act_runner` picks up a Gitea Actions job.
    /// Executes the on-demand compute session flow: write-ahead allocation ->
    /// `provider.create_resource` -> wait `ready` -> `provider.acquire_access`.
    async fn handle_task_started(&self, runner_id: &str, trigger_line: &str) {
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
                create_op_id,
                release_op_id: None,
                session_phase: "requesting".to_string(),
                started_at: now_iso(),
                finished_at: None,
            };
            rec.daemon_state = "online_busy".to_string();
            rec.matrix_state = "busy".to_string();
            rec.constrained_reason = None;
            rec.active_allocation_id = Some(alloc_id.clone());
            rec.updated_at = now_iso();
            let rec_snap = rec.clone();
            let pid = rec.provider_id.clone();
            let sid = rec.spec_id.clone();
            let acq_timeout = rec.acquire_timeout_seconds.max(30);
            st.allocations.insert(alloc_id.clone(), alloc.clone());

            let _ = self
                .sdk
                .storage_insert(&format!("runner:{runner_id}"), "runner", json!(rec_snap), true)
                .await;
            let _ = self
                .sdk
                .storage_insert(&format!("alloc:{alloc_id}"), "allocation", json!(alloc), true)
                .await;
            (alloc, pid, sid, acq_timeout)
        };

        let _ = self
            .sdk
            .log(
                "INFO",
                &format!("[{runner_id}] Gitea dispatched job ({trigger_line}); requesting {provider_id}/{spec_id} ({})", alloc.allocation_id),
                json!({}),
            )
            .await;
        self.notify_changed("runner", Some(&format!("runner:{runner_id}"))).await;
        // Immediately reconcile sibling runners in any shared concurrency pool so they stop accepting new jobs
        let _ = self.run_reconcile().await;

        // Safe-wait loop for shared-pool / capacity contention windows
        let deadline = tokio::time::Instant::now() + Duration::from_secs(acquire_timeout);
        let mut resource_id: Option<String> = None;
        loop {
            {
                let st = self.state.lock().await;
                if let Some(a) = st.allocations.get(&alloc.allocation_id) {
                    if a.session_phase == "releasing" || a.session_phase == "closed" {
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
                                if a.session_phase != "waiting_capacity"
                                    && a.session_phase != "releasing"
                                    && a.session_phase != "closed"
                                {
                                    a.session_phase = "waiting_capacity".to_string();
                                    let _ = self
                                        .sdk
                                        .storage_insert(&format!("alloc:{}", a.allocation_id), "allocation", json!(a), true)
                                        .await;
                                }
                            }
                        }
                        self.notify_changed("allocation", Some(&format!("alloc:{}", alloc.allocation_id)))
                            .await;
                        tokio::time::sleep(Duration::from_secs(2)).await;
                        continue;
                    }
                    let _ = self
                        .sdk
                        .log("WARN", &format!("[{runner_id}] create_resource failed: {err_text}"), json!({}))
                        .await;
                    break;
                }
            }
        }

        let Some(res_id) = resource_id else {
            return;
        };

        let already_closing = {
            let mut st = self.state.lock().await;
            if let Some(a) = st.allocations.get_mut(&alloc.allocation_id) {
                a.resource_id = Some(res_id.clone());
                let closing = a.session_phase == "releasing" || a.session_phase == "closed";
                let rel_op = a
                    .release_op_id
                    .clone()
                    .unwrap_or_else(|| format!("op-rel-{}", a.allocation_id));
                let _ = self
                    .sdk
                    .storage_insert(&format!("alloc:{}", a.allocation_id), "allocation", json!(a), true)
                    .await;
                if closing {
                    Some(rel_op)
                } else {
                    None
                }
            } else {
                None
            }
        };

        if let Some(rel_op) = already_closing {
            let _ = self
                .sdk
                .log(
                    "INFO",
                    &format!("[{runner_id}] Job already finished while {res_id} was creating; releasing immediately"),
                    json!({}),
                )
                .await;
            let _ = self
                .sdk
                .request(
                    &format!("{provider_id}.release_resource"),
                    "ReleaseResource",
                    json!({}),
                    json!({ "operation_id": rel_op, "resource_id": res_id }),
                    Some(Duration::from_secs(15)),
                )
                .await;
            return;
        }

        // Poll store_provider_<id> until resource reaches `ready`
        for _ in 0..40 {
            {
                let st = self.state.lock().await;
                if let Some(a) = st.allocations.get(&alloc.allocation_id) {
                    if a.session_phase == "releasing" || a.session_phase == "closed" {
                        break;
                    }
                }
            }
            if let Ok(q) = self
                .sdk
                .storage_query(json!({ "domain": provider_id, "record_id": format!("res:{res_id}") }))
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
                            let _ = self
                                .sdk
                                .storage_insert(&format!("alloc:{}", a.allocation_id), "allocation", json!(a), true)
                                .await;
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

    /// Invoked when a native `act_runner` completes a Gitea Actions job.
    /// Releases the bound compute resource and reconciles runner back to idle/offline.
    async fn handle_task_finished(&self, runner_id: &str, trigger_line: &str) {
        let release_ctx = {
            let mut st = self.state.lock().await;
            let Some(rec) = st.runners.get_mut(runner_id) else {
                return;
            };
            let Some(alloc_id) = rec.active_allocation_id.take() else {
                return;
            };
            rec.daemon_state = "online_idle".to_string();
            rec.updated_at = now_iso();
            let rec_snap = rec.clone();
            let _ = self
                .sdk
                .storage_insert(&format!("runner:{runner_id}"), "runner", json!(rec_snap), true)
                .await;

            if let Some(a) = st.allocations.get_mut(&alloc_id) {
                let rel_op = format!("op-rel-{alloc_id}");
                a.release_op_id = Some(rel_op.clone());
                a.session_phase = "releasing".to_string();
                let _ = self
                    .sdk
                    .storage_insert(&format!("alloc:{alloc_id}"), "allocation", json!(a), true)
                    .await;
                Some((alloc_id, a.provider_id.clone(), a.resource_id.clone(), rel_op))
            } else {
                None
            }
        };

        if let Some((alloc_id, provider_id, res_id_opt, rel_op)) = release_ctx {
            if let Some(res_id) = res_id_opt {
                let _ = self
                    .sdk
                    .request(
                        &format!("{provider_id}.release_resource"),
                        "ReleaseResource",
                        json!({}),
                        json!({ "operation_id": rel_op, "resource_id": res_id }),
                        Some(Duration::from_secs(15)),
                    )
                    .await;
            }
            {
                let mut st = self.state.lock().await;
                if let Some(a) = st.allocations.get_mut(&alloc_id) {
                    a.session_phase = "closed".to_string();
                    a.finished_at = Some(now_iso());
                    let _ = self
                        .sdk
                        .storage_insert(&format!("alloc:{alloc_id}"), "allocation", json!(a), true)
                        .await;
                }
            }
            let _ = self
                .sdk
                .log(
                    "INFO",
                    &format!("[{runner_id}] Gitea job finished ({trigger_line}); released compute allocation {alloc_id}"),
                    json!({}),
                )
                .await;
        }

        let _ = self.run_reconcile().await;
        self.notify_changed("runner", Some(&format!("runner:{runner_id}"))).await;
    }

    /// Read the authoritative `state` field of a provider resource from `store_<provider_id>`.
    async fn read_provider_resource_state(&self, provider_id: &str, resource_id: &str) -> Option<String> {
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

    /// Reconcile any unclosed cloud allocations persisted prior to a `cluster` restart:
    /// - If the Gitea job is still live and the provider resource is still active, rebind runner.
    /// - Otherwise release any lingering provider resource and close the orphan allocation.
    async fn recover_inflight_cloud_allocations(&self) {
        let (gitea_url, admin_tok, unclosed) = {
            let st = self.state.lock().await;
            let list: Vec<AllocationRecord> = st
                .allocations
                .values()
                .filter(|a| a.provider_id != "provider_local" && a.session_phase != "closed")
                .cloned()
                .collect();
            (st.config.gitea_url.clone(), st.config.admin_api_token.clone(), list)
        };
        if unclosed.is_empty() {
            return;
        }
        let mut live_job_ids: HashSet<u64> = HashSet::new();
        if let Ok(q) = list_gitea_actions_jobs(&gitea_url, &admin_tok, Some("queued")).await {
            for j in q {
                live_job_ids.insert(j.id);
            }
        }
        if let Ok(ip) = list_gitea_actions_jobs(&gitea_url, &admin_tok, Some("in_progress")).await {
            for j in ip {
                live_job_ids.insert(j.id);
            }
        }

        for alloc in unclosed {
            let job_live = alloc.gitea_job_id.map(|jid| live_job_ids.contains(&jid)).unwrap_or(false);
            let res_state = match alloc.resource_id.as_deref() {
                Some(rid) => self.read_provider_resource_state(&alloc.provider_id, rid).await,
                None => None,
            };
            let res_active = matches!(res_state.as_deref(), Some("creating") | Some("ready"));

            if job_live && res_active {
                let mut st = self.state.lock().await;
                if let Some(rec) = st.runners.get_mut(&alloc.runner_id) {
                    rec.active_allocation_id = Some(alloc.allocation_id.clone());
                    rec.daemon_state = "online_busy".to_string();
                    rec.matrix_state = "busy".to_string();
                    rec.updated_at = now_iso();
                    let snap = rec.clone();
                    let _ = self
                        .sdk
                        .storage_insert(&format!("runner:{}", alloc.runner_id), "runner", json!(snap), true)
                        .await;
                }
                let _ = self
                    .sdk
                    .log(
                        "INFO",
                        &format!(
                            "[{}] Recovered in-flight cloud allocation {} (resource {:?}) after restart",
                            alloc.runner_id, alloc.allocation_id, alloc.resource_id
                        ),
                        json!({}),
                    )
                    .await;
            } else {
                if let Some(ref res_id) = alloc.resource_id {
                    if res_active {
                        let rel_op = alloc
                            .release_op_id
                            .clone()
                            .unwrap_or_else(|| format!("op-rel-{}", alloc.allocation_id));
                        let _ = self
                            .sdk
                            .request(
                                &format!("{}.release_resource", alloc.provider_id),
                                "ReleaseResource",
                                json!({}),
                                json!({ "operation_id": rel_op, "resource_id": res_id }),
                                Some(Duration::from_secs(15)),
                            )
                            .await;
                    }
                }
                {
                    let mut st = self.state.lock().await;
                    if let Some(a) = st.allocations.get_mut(&alloc.allocation_id) {
                        a.session_phase = "closed".to_string();
                        a.finished_at = Some(now_iso());
                        let _ = self
                            .sdk
                            .storage_insert(&format!("alloc:{}", a.allocation_id), "allocation", json!(a), true)
                            .await;
                    }
                }
                let _ = self
                    .sdk
                    .log(
                        "INFO",
                        &format!(
                            "[{}] Cleaned up stale cloud allocation {} on startup (job_live={job_live}, res_state={:?})",
                            alloc.runner_id, alloc.allocation_id, res_state
                        ),
                        json!({}),
                    )
                    .await;
            }
        }
    }

    /// Poll Gitea global Actions job queue (`GET /api/v1/admin/actions/jobs`) every 5s:
    /// 1. Release cloud compute allocations whose Gitea job has completed/cancelled, OR whose
    ///    cloud resource died/timed-out before picking up the still-queued Gitea job (with failover).
    /// 2. Provision an ephemeral cloud `act_runner --ephemeral` via `provider.create_resource`
    ///    for each `queued` job that matches an `idle` cloud logical runner.
    async fn poll_gitea_cloud_demand(self: &Arc<Self>) {
        let (gitea_url, admin_tok, reg_tok, native_mode) = {
            let st = self.state.lock().await;
            (
                st.config.gitea_url.clone(),
                st.config.admin_api_token.clone(),
                st.config.default_registration_token.clone(),
                st.config.runner_mode == "native",
            )
        };
        if !native_mode || admin_tok.trim().is_empty() || reg_tok.trim().is_empty() {
            return;
        }

        let Ok(queued_jobs) = list_gitea_actions_jobs(&gitea_url, &admin_tok, Some("queued")).await else {
            return;
        };
        let Ok(in_progress_jobs) = list_gitea_actions_jobs(&gitea_url, &admin_tok, Some("in_progress")).await else {
            return;
        };
        let mut queued_job_ids: HashSet<u64> = HashSet::new();
        let mut live_job_ids: HashSet<u64> = HashSet::new();
        for j in &queued_jobs {
            queued_job_ids.insert(j.id);
            live_job_ids.insert(j.id);
        }
        for j in &in_progress_jobs {
            live_job_ids.insert(j.id);
        }

        // 1. Detect completed cloud jobs OR dead/timed-out cloud resources while job is still queued
        let active_cloud_runners: Vec<(String, String, u64, Option<String>, String, String)> = {
            let st = self.state.lock().await;
            let mut out = Vec::new();
            for r in st.runners.values() {
                if r.provider_id == "provider_local" {
                    continue;
                }
                let Some(ref alloc_id) = r.active_allocation_id else {
                    continue;
                };
                let Some(alloc) = st.allocations.get(alloc_id) else {
                    continue;
                };
                let Some(jid) = alloc.gitea_job_id else {
                    continue;
                };
                out.push((
                    r.runner_id.clone(),
                    r.provider_id.clone(),
                    jid,
                    alloc.resource_id.clone(),
                    alloc.session_phase.clone(),
                    alloc.started_at.clone(),
                ));
            }
            out
        };

        let now_utc = Utc::now();
        for (rid, pid, jid, res_id_opt, phase, started_at) in active_cloud_runners {
            if !live_job_ids.contains(&jid) {
                self.handle_task_finished(&rid, &format!("gitea job #{jid} completed"))
                    .await;
                continue;
            }
            // If Gitea job is still queued (never picked up by act_runner) and cloud resource died or timed out,
            // release and cool down this provider so another eligible provider can take over.
            if queued_job_ids.contains(&jid) && phase == "executing" {
                let mut failover_reason: Option<String> = None;
                if let Some(ref res_id) = res_id_opt {
                    if let Some(res_state) = self.read_provider_resource_state(&pid, res_id).await {
                        if matches!(res_state.as_str(), "failed" | "released") {
                            failover_reason = Some(format!(
                                "cloud resource {res_id} ended with '{res_state}' before Gitea job #{jid} started"
                            ));
                        }
                    }
                }
                if failover_reason.is_none() {
                    if let Ok(ts) = chrono::DateTime::parse_from_rfc3339(&started_at) {
                        let age_secs = (now_utc - ts.with_timezone(&Utc)).num_seconds();
                        if age_secs > 1200 {
                            failover_reason = Some(format!(
                                "cloud runner did not pick up queued Gitea job #{jid} within 20m ({age_secs}s)"
                            ));
                        }
                    }
                }
                if let Some(reason) = failover_reason {
                    {
                        let mut st = self.state.lock().await;
                        st.failed_job_cooldowns.insert(
                            (jid, pid.clone()),
                            tokio::time::Instant::now() + Duration::from_secs(600),
                        );
                    }
                    let _ = self
                        .sdk
                        .log("WARN", &format!("[{rid}] {reason}; releasing for failover"), json!({}))
                        .await;
                    self.handle_task_finished(&rid, &reason).await;
                }
            }
        }

        // 2. Match queued jobs to idle cloud logical runners
        if queued_jobs.is_empty() {
            return;
        }
        let waiting_jobs = queued_jobs;

        let provider_priority = |pid: &str| match pid {
            "provider_cnb" => 0,
            "provider_blacksmith" => 1,
            "provider_circleci" => 2,
            "provider_codemagic" => 3,
            "provider_azure_pipelines" => 4,
            "provider_getmac" => 5,
            _ => 9,
        };

        let mut to_dispatch: Vec<(String, GiteaActionJob)> = Vec::new();
        {
            let mut st = self.state.lock().await;
            let now_inst = tokio::time::Instant::now();
            st.failed_job_cooldowns.retain(|_, exp| *exp > now_inst);

            let active_job_ids: HashSet<u64> = st
                .allocations
                .values()
                .filter(|a| a.session_phase != "closed")
                .filter_map(|a| a.gitea_job_id)
                .collect();
            let mut claimed_runners: HashSet<String> = HashSet::new();

            for job in waiting_jobs {
                if active_job_ids.contains(&job.id) || job.labels.is_empty() {
                    continue;
                }
                let mut candidates: Vec<&RunnerRecord> = st
                    .runners
                    .values()
                    .filter(|r| {
                        r.provider_id != "provider_local"
                            && r.matrix_state == "idle"
                            && r.active_allocation_id.is_none()
                            && !claimed_runners.contains(&r.runner_id)
                            && !st
                                .failed_job_cooldowns
                                .contains_key(&(job.id, r.provider_id.clone()))
                            && job.labels.iter().all(|jl| {
                                r.labels.iter().any(|rl| rl.eq_ignore_ascii_case(jl))
                            })
                    })
                    .collect();
                candidates.sort_by(|a, b| {
                    provider_priority(&a.provider_id)
                        .cmp(&provider_priority(&b.provider_id))
                        .then_with(|| a.index.cmp(&b.index))
                        .then_with(|| a.runner_id.cmp(&b.runner_id))
                });
                if let Some(chosen) = candidates.first() {
                    claimed_runners.insert(chosen.runner_id.clone());
                    to_dispatch.push((chosen.runner_id.clone(), job));
                }
            }
        }

        for (rid, job) in to_dispatch {
            let s = self.clone();
            tokio::spawn(async move {
                s.dispatch_cloud_job(&rid, job).await;
            });
        }
    }

    /// Provision an ephemeral cloud compute instance running `act_runner --ephemeral`
    /// for a waiting Gitea job.
    async fn dispatch_cloud_job(&self, runner_id: &str, job: GiteaActionJob) {
        let (alloc, provider_id, spec_id, os, arch, labels, gitea_url, reg_tok, gitea_name, acquire_timeout) = {
            let mut st = self.state.lock().await;
            let Some(rec) = st.runners.get_mut(runner_id) else {
                return;
            };
            if rec.active_allocation_id.is_some() || rec.matrix_state != "idle" {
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
                gitea_job_id: Some(job.id),
                create_op_id,
                release_op_id: None,
                session_phase: "requesting".to_string(),
                started_at: now_iso(),
                finished_at: None,
            };
            rec.daemon_state = "online_busy".to_string();
            rec.matrix_state = "busy".to_string();
            rec.constrained_reason = None;
            rec.active_allocation_id = Some(alloc_id.clone());
            rec.updated_at = now_iso();
            let rec_snap = rec.clone();
            let pid = rec.provider_id.clone();
            let sid = rec.spec_id.clone();
            let os = rec.os.clone();
            let arch = rec.arch.clone();
            let labels = rec.labels.clone();
            let gname = format!("{}-j{}", rec.gitea_runner_name, job.id);
            let acq_timeout = rec.acquire_timeout_seconds.max(60);
            let gurl = st.config.gitea_url.clone();
            let rtok = st.config.default_registration_token.clone();
            st.allocations.insert(alloc_id.clone(), alloc.clone());

            let _ = self
                .sdk
                .storage_insert(&format!("runner:{runner_id}"), "runner", json!(rec_snap), true)
                .await;
            let _ = self
                .sdk
                .storage_insert(&format!("alloc:{alloc_id}"), "allocation", json!(alloc), true)
                .await;
            (alloc, pid, sid, os, arch, labels, gurl, rtok, gname, acq_timeout)
        };

        let _ = self
            .sdk
            .log(
                "INFO",
                &format!(
                    "[{runner_id}] Waiting Gitea job #{} ({}) matched; provisioning ephemeral cloud runner on {provider_id}/{spec_id}",
                    job.id, job.name
                ),
                json!({}),
            )
            .await;
        self.notify_changed("runner", Some(&format!("runner:{runner_id}"))).await;
        let _ = self.run_reconcile().await;

        let startup_script = build_ephemeral_bootstrap_script(&os, &arch);
        let startup_env = json!({
            "RM_ENDPOINT": gitea_url,
            "RM_TOKEN": reg_tok,
            "RM_LABELS": labels.join(","),
            "RM_INSTANCE_NAME": gitea_name,
        });

        let deadline = tokio::time::Instant::now() + Duration::from_secs(acquire_timeout);
        let mut resource_id: Option<String> = None;
        loop {
            {
                let st = self.state.lock().await;
                if let Some(a) = st.allocations.get(&alloc.allocation_id) {
                    if a.session_phase == "releasing" || a.session_phase == "closed" {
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
                        "startup_script": startup_script,
                        "startup_env": startup_env,
                    }),
                    Some(Duration::from_secs(20)),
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
                    if err_text.contains("capacity_unavailable") && tokio::time::Instant::now() < deadline {
                        {
                            let mut st = self.state.lock().await;
                            if let Some(a) = st.allocations.get_mut(&alloc.allocation_id) {
                                a.session_phase = "waiting_capacity".to_string();
                                let _ = self
                                    .sdk
                                    .storage_insert(&format!("alloc:{}", a.allocation_id), "allocation", json!(a), true)
                                    .await;
                            }
                        }
                        tokio::time::sleep(Duration::from_secs(2)).await;
                        continue;
                    }
                    let _ = self
                        .sdk
                        .log("WARN", &format!("[{runner_id}] cloud create_resource failed for job #{}: {err_text}", job.id), json!({}))
                        .await;
                    break;
                }
            }
        }

        let Some(res_id) = resource_id else {
            {
                let mut st = self.state.lock().await;
                st.failed_job_cooldowns.insert(
                    (job.id, provider_id.clone()),
                    tokio::time::Instant::now() + Duration::from_secs(600),
                );
            }
            self.handle_task_finished(runner_id, "cloud create_resource failed").await;
            return;
        };

        let already_closing = {
            let mut st = self.state.lock().await;
            if let Some(a) = st.allocations.get_mut(&alloc.allocation_id) {
                a.resource_id = Some(res_id.clone());
                let closing = a.session_phase == "releasing" || a.session_phase == "closed";
                if !closing {
                    a.session_phase = "executing".to_string();
                }
                let rel_op = a.release_op_id.clone().unwrap_or_else(|| format!("op-rel-{}", a.allocation_id));
                let _ = self
                    .sdk
                    .storage_insert(&format!("alloc:{}", a.allocation_id), "allocation", json!(a), true)
                    .await;
                if closing { Some(rel_op) } else { None }
            } else {
                None
            }
        };

        if let Some(rel_op) = already_closing {
            let _ = self
                .sdk
                .request(
                    &format!("{provider_id}.release_resource"),
                    "ReleaseResource",
                    json!({}),
                    json!({ "operation_id": rel_op, "resource_id": res_id }),
                    Some(Duration::from_secs(15)),
                )
                .await;
            return;
        }
        self.notify_changed("allocation", Some(&format!("alloc:{}", alloc.allocation_id)))
            .await;
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let domain = AtelierDomain::new("cluster");
    let (svc_raw, mut daemon_rx) = ClusterService::new(domain.clone());
    let svc = Arc::new(svc_raw);

    // Spawn lightweight 5s Gitea waiting-job demand watcher for cloud providers
    {
        let s = svc.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(4)).await;
            loop {
                s.poll_gitea_cloud_demand().await;
                tokio::time::sleep(Duration::from_secs(5)).await;
            }
        });
    }

    // Spawn daemon stdout/stderr event consumer for Gitea job lifecycle tracking
    {
        let s = svc.clone();
        let d = domain.clone();
        tokio::spawn(async move {
            while let Some(ev) = daemon_rx.recv().await {
                match ev {
                    DaemonEvent::TaskStarted { runner_id, line } => {
                        let s2 = s.clone();
                        tokio::spawn(async move {
                            s2.handle_task_started(&runner_id, &line).await;
                        });
                    }
                    DaemonEvent::TaskFinished { runner_id, line } => {
                        let s2 = s.clone();
                        tokio::spawn(async move {
                            s2.handle_task_finished(&runner_id, &line).await;
                        });
                    }
                    DaemonEvent::LogLine { runner_id, line } => {
                        let _ = d.log("INFO", &format!("[{runner_id}] {line}"), json!({})).await;
                    }
                }
            }
        });
    }

    {
        domain.handler("get_config_schema", "Return cluster declarative settings schema", |_msg| async {
            Ok(build_settings_schema())
        });
    }
    {
        let s = svc.clone();
        domain.handler("get_config", "Return redacted cluster configuration", move |_msg| {
            let s = s.clone();
            async move { Ok(s.get_config().await) }
        });
    }
    {
        let s = svc.clone();
        domain.handler("set_config", "Validate and persist cluster configuration", move |msg| {
            let s = s.clone();
            async move { s.set_config(msg.data).await }
        });
    }
    {
        let s = svc.clone();
        domain.handler("register_runner", "Register 1..N logical runners bound to (provider_id, spec_id)", move |msg| {
            let s = s.clone();
            async move { s.register_runner(msg.data).await }
        });
    }
    {
        let s = svc.clone();
        domain.handler("update_runner", "Update logical runner metadata or labels", move |msg| {
            let s = s.clone();
            async move { s.update_runner(msg.data).await }
        });
    }
    {
        let s = svc.clone();
        domain.handler("remove_runner", "Remove an offline logical runner", move |msg| {
            let s = s.clone();
            async move { s.remove_runner(msg.data).await }
        });
    }
    {
        let s = svc.clone();
        domain.handler("set_runner_enabled", "Update runner.admin_enabled and trigger reconciliation", move |msg| {
            let s = s.clone();
            async move { s.set_runner_enabled(msg.data).await }
        });
    }
    {
        let s = svc.clone();
        domain.handler("reconcile", "Reconcile runner availability directly from store_provider_*", move |_msg| {
            let s = s.clone();
            async move { s.run_reconcile().await }
        });
    }

    // React to provider StateChanged notifications by re-reading authoritative tables
    {
        let s = svc.clone();
        domain.on_notify(move |payload| {
            let text = payload.to_string();
            if text.contains("StateChanged") || text.contains("provider_") {
                let s = s.clone();
                tokio::spawn(async move {
                    let _ = s.run_reconcile().await;
                });
            }
        });
    }

    let svc_start = svc.clone();
    let svc_close = svc.clone();
    let d_start = domain.clone();
    domain
        .run_with(
            move || async move {
                svc_start.bootstrap().await;
                let s_bg = svc_start.clone();
                let d_bg = d_start.clone();
                tokio::spawn(async move {
                    let _ = d_bg.subscribe_notify().await;
                    s_bg.register_settings_with_ui().await;
                    s_bg.recover_inflight_cloud_allocations().await;
                    let _ = s_bg.run_reconcile().await;
                });
                Ok(())
            },
            move || async move {
                let mut st = svc_close.state.lock().await;
                st.daemons.stop_all().await;
                Ok(())
            },
        )
        .await?;

    Ok(())
}
