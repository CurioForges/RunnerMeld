//! Live provider supply reader and target-state runner convergence orchestrator.
//!
//! Reads authoritative `store_provider_*` and `store_cluster` records directly per pass
//! with zero resident business replicas. Persists remote Gitea cleanup obligations bound
//! to the specific external `gitea_runner_id` BEFORE deleting logical runner records (R06).

use crate::allocation::AllocationRecord;
use crate::capacity_solver::{
    quota_priority, solve_capacity, QueuedJobDemand, QuotaSupplyInfo, SharedPoolCapacityInput, SpecCapacityInput,
};
use crate::daemon_manager::{
    inspect_local_runner_identity, inspect_local_runner_identity_in_dir, normalize_gitea_url,
    runner_work_dir,
};
use crate::gitea_client::{
    delete_gitea_runner_if_exists, list_gitea_actions_jobs, list_gitea_runners,
    pause_gitea_runner, resume_gitea_runner, GiteaActionJob, GiteaRunner,
};
use crate::management::{ExternalRegistrationMode, ExternalRegistrationOutcome};
use crate::reconciler::{
    derive_runner_labels, is_busy_runner, normalize_arch, normalize_os, reconcile_runners,
    ClusterConfig, RunnerRecord, SharedPoolSnapshot, SpecSupply,
};
use crate::service::{extract_rows_strict, fail, now_iso, ClusterService};
use atelier_sdk::DomainExecutionFailed;
use chrono::Utc;
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

pub struct LiveSupplySnapshot {
    pub active_providers: HashSet<String>,
    pub supply_map: HashMap<(String, String), SpecSupply>,
    pub shared_pools: HashMap<(String, String), SharedPoolSnapshot>,
    pub spec_quotas: HashMap<(String, String), QuotaSupplyInfo>,
}

/// Strictly parses active `provider_*` domain IDs from a `query_runtime` response.
pub(crate) fn parse_active_providers_from_runtime(rt: &Value) -> Result<Vec<String>, String> {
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
        Ok(active_providers)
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
        Ok(active_providers)
    } else {
        Err("query_runtime 响应缺少合法的 domains 字段".to_string())
    }
}

fn parse_shared_pools(
    meta: &Value,
) -> Result<(Vec<SharedPoolSnapshot>, HashMap<String, String>), String> {
    let Some(raw) = meta.get("shared_pools") else {
        return Ok((Vec::new(), HashMap::new()));
    };
    let pools: Vec<SharedPoolSnapshot> = serde_json::from_value(raw.clone())
        .map_err(|err| format!("invalid shared_pools: {err}"))?;
    let mut ids = HashSet::new();
    let mut membership = HashMap::new();
    for pool in &pools {
        if pool.pool_id.trim().is_empty() || !ids.insert(&pool.pool_id) {
            return Err("empty or duplicate shared pool ID".into());
        }
        for spec in &pool.spec_ids {
            if spec.trim().is_empty() || membership.insert(spec.clone(), pool.pool_id.clone()).is_some() {
                return Err(format!("empty or ambiguous shared pool membership: {spec}"));
            }
        }
    }
    Ok((pools, membership))
}

/// Status-filtered lists are read separately. Reject visible pagination drift rather
/// than mistaking the same job for both pending demand and an active assignment.
fn validate_gitea_capacity_snapshot(
    queued: &[GiteaActionJob],
    running: &[GiteaActionJob],
    runners: &[GiteaRunner],
) -> Result<(), String> {
    let mut ids = HashSet::new();
    let mut names = HashSet::new();
    if runners.iter().any(|r| r.id == 0 || r.name.trim().is_empty() || !names.insert(r.name.as_str())) {
        return Err("empty or ambiguous runner identity".into());
    }
    if queued.iter().any(|j| j.id == 0 || j.status != "queued" || !ids.insert(j.id)) {
        return Err("queued jobs snapshot is inconsistent".into());
    }
    if running.iter().any(|j| {
        j.id == 0 || j.status != "in_progress" || !ids.insert(j.id)
            || !j.runner_name.as_deref().is_some_and(|name| names.contains(name))
    }) {
        return Err("in_progress jobs snapshot is inconsistent or missing a runner identity".into());
    }
    Ok(())
}

/// Strictly parses a provider's spec query response; rejects malformed/truncated payloads
/// so a read/parse error can never be mistaken for "all specs deleted" (R01).
pub(crate) fn parse_provider_specs(
    pid: &str,
    display_name: &str,
    meta_ok: bool,
    spec_to_pool: &HashMap<String, String>,
    raw_res: &Value,
) -> Result<Vec<((String, String), SpecSupply)>, String> {
    let raw_arr = raw_res
        .get("records")
        .or_else(|| raw_res.get("rows"))
        .or_else(|| raw_res.get("items"))
        .and_then(Value::as_array)
        .ok_or_else(|| format!("厂商 {pid} 的 spec 查询响应缺少列表字段"))?;
    if raw_res.get("has_more").and_then(Value::as_bool) == Some(true)
        || raw_res.get("truncated").and_then(Value::as_bool) == Some(true)
    {
        return Err(format!("厂商 {pid} 的 spec 查询结果被截断，拒绝基于不完整快照对账"));
    }
    let mut out = Vec::with_capacity(raw_arr.len());
    let mut seen = HashSet::new();
    for item in raw_arr {
        let spec = item.get("data").filter(|d| d.is_object()).unwrap_or(item);
        let sid = spec
            .get("spec_id")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| format!("厂商 {pid} 存在缺少有效 spec_id 的规格记录"))?;
        let os = spec.get("os").and_then(Value::as_str).unwrap_or("");
        let arch = spec.get("arch").and_then(Value::as_str).unwrap_or("");
        let gpu = spec
            .get("hardware")
            .and_then(|h| h.get("gpu"))
            .and_then(Value::as_str)
            .map(ToString::to_string);
        if !seen.insert(sid) {
            return Err(format!("厂商 {pid} 有重复规格 {sid}"));
        }
        let pool_id = spec_to_pool.get(sid);
        if let Some(declared_pool) = spec.get("pool_id").filter(|v| !v.is_null()) {
            if pool_id.map(String::as_str) != declared_pool.as_str() || !declared_pool.is_string() {
                return Err(format!("厂商 {pid} 的规格 {sid} 与共享池成员列表不一致"));
            }
        }
        out.push((
            (pid.to_string(), sid.to_string()),
            SpecSupply {
                provider_id: pid.to_string(),
                provider_display_name: display_name.to_string(),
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
                pool_id: pool_id.cloned(),
            },
        ));
    }
    if spec_to_pool.keys().any(|sid| !seen.contains(sid.as_str())) {
        return Err(format!("厂商 {pid} 的共享池包含未知规格"));
    }
    Ok(out)
}

/// Removes local `.runner` file inside `dir` ONLY if its full external identity
/// `(gitea_runner_id, normalized_gitea_url, gitea_runner_name)` still matches the cleanup target,
/// preventing a delayed cleanup from deleting a newly re-created or cross-instance runner's
/// identity even when numeric IDs and logical `runner_id`s collide (R06/R12).
/// Propagates non-NotFound I/O errors so callers retain the durable cleanup obligation.
pub(crate) async fn remove_local_runner_identity_in_dir_if_matches(
    dir: &std::path::Path,
    expected_gid: u64,
    expected_url: &str,
    expected_name: &str,
) -> Result<bool, String> {
    let Some(ident) = inspect_local_runner_identity_in_dir(dir) else {
        return Ok(false);
    };
    if !ident.matches_cleanup(expected_gid, expected_url, expected_name) {
        return Ok(false);
    }
    match tokio::fs::remove_file(dir.join(".runner")).await {
        Ok(()) => Ok(true),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(err) => Err(format!("删除本地 .runner 失败: {err}")),
    }
}

pub(crate) async fn remove_local_runner_identity_if_matches(
    runner_id: &str,
    expected_gid: u64,
    expected_url: &str,
    expected_name: &str,
) -> Result<bool, String> {
    remove_local_runner_identity_in_dir_if_matches(
        &runner_work_dir(runner_id),
        expected_gid,
        expected_url,
        expected_name,
    )
    .await
}

/// Enforces durable registration intent persistence BEFORE any external registration side effect.
/// If persisting the `pending` runner record fails, external registration MUST NOT execute.
pub(crate) async fn execute_with_durable_intent<F, Fut, G, GFut, Out, E>(
    needs_intent_persist: bool,
    persist_intent: F,
    run_external: G,
) -> Result<Out, E>
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = Result<(), E>>,
    G: FnOnce() -> GFut,
    GFut: std::future::Future<Output = Result<Out, E>>,
{
    if needs_intent_persist {
        persist_intent().await?;
    }
    run_external().await
}

/// Stable 64-bit FNV-1a hash used to namespace cleanup obligations by Gitea instance URL (R12).
fn url_namespace_hash(gitea_url: &str) -> String {
    use std::hash::Hasher;
    let norm = normalize_gitea_url(gitea_url);
    let mut hasher = fnv::FnvHasher::default();
    hasher.write(norm.as_bytes());
    format!("{:016x}", hasher.finish())
}

/// Globally unique `store_cluster` record key for an external Gitea runner cleanup obligation (R12).
/// Namespaces `gitea_runner_id` by normalized `gitea_url` so two Gitea instances with the same
/// numeric runner ID never overwrite each other's cleanup obligation.
pub(crate) fn cleanup_record_id(gitea_url: &str, gid: u64) -> String {
    format!("cleanup:{}:{gid}", url_namespace_hash(gitea_url))
}

/// Resolves the storage record key for a `pending_cleanup` row, preserving compatibility with
/// legacy `cleanup:{gid}` records created before URL namespacing (R12).
pub(crate) fn resolve_cleanup_record_id(row: &Value, gid: u64) -> String {
    if let Some(rec_id) = row
        .get("record_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return rec_id.to_string();
    }
    format!("cleanup:{gid}")
}

/// Evaluates whether a `pending_cleanup` obligation must be retained before attempting
/// remote Gitea deletion (R12/FI-16). Once `remote_deleted == true`, remote credentials
/// are no longer required to finish local `.runner` cleanup.
pub(crate) fn cleanup_remote_precondition_block(
    expected_url: &str,
    current_url: &str,
    admin_token: &str,
    remote_deleted: bool,
) -> Option<&'static str> {
    if remote_deleted {
        return None;
    }
    let norm_current = normalize_gitea_url(current_url);
    if norm_current.is_empty() || admin_token.trim().is_empty() {
        return Some("missing_credentials");
    }
    let norm_expected = normalize_gitea_url(expected_url);
    if !norm_expected.is_empty() && norm_expected != norm_current {
        return Some("gitea_url_mismatch");
    }
    None
}

impl ClusterService {
    /// Read authoritative supply status & shared concurrency pools directly from each active `store_provider_*` table.
    pub async fn read_live_supply(&self) -> Result<LiveSupplySnapshot, DomainExecutionFailed> {
        let rt = self
            .sdk
            .query_runtime(json!({}))
            .await
            .map_err(|e| fail("runtime_unavailable", format!("查询内核运行态失败，中止本轮对账: {e}"), true))?;
        let active_providers = parse_active_providers_from_runtime(&rt)
            .map_err(|e| fail("runtime_unavailable", e, true))?;

        let mut active_set = HashSet::new();
        let mut supply_map = HashMap::new();
        let mut shared_pools = HashMap::new();
        let mut spec_quotas = HashMap::new();
        let now_utc = Utc::now();

        for pid in active_providers {
            active_set.insert(pid.clone());
            let mut meta_ok = false;
            let mut display_name = pid.clone();
            let mut spec_to_pool: HashMap<String, String> = HashMap::new();

            let meta_res = self
                .sdk
                .storage_query(json!({ "domain": pid, "record_id": "state", "limit": 1 }))
                .await
                .map_err(|e| fail("storage_error", format!("读取厂商 {pid} 元数据失败，中止本轮对账: {e}"), true))?;
            let meta_rows = extract_rows_strict(&meta_res, &format!("read_live_supply state({pid})"), false)
                .map_err(|e| fail("storage_error", format!("解析厂商 {pid} 元数据失败，中止本轮对账: {e}"), true))?;
            if let Some(m) = meta_rows.first() {
                meta_ok = m.get("enabled").and_then(Value::as_bool).unwrap_or(false)
                    && m.get("status").and_then(Value::as_str).unwrap_or("") != "disabled";
                if let Some(dn) = m.get("display_name").and_then(Value::as_str) {
                    if !dn.trim().is_empty() {
                        display_name = dn.trim().to_string();
                    }
                }
                let (pools, membership) = parse_shared_pools(m)
                    .map_err(|e| fail("invalid_supply_snapshot", format!("{pid}: {e}"), true))?;
                spec_to_pool = membership;
                for pool in pools {
                    shared_pools.insert((pid.clone(), pool.pool_id.clone()), pool);
                }
            }

            let spec_res = self
                .sdk
                .storage_query(json!({ "domain": pid, "category": "spec", "limit": u32::MAX }))
                .await
                .map_err(|e| fail("storage_error", format!("读取厂商 {pid} 规格列表失败，中止本轮对账: {e}"), true))?;
            let parsed_specs = parse_provider_specs(&pid, &display_name, meta_ok, &spec_to_pool, &spec_res)
                .map_err(|e| fail("invalid_supply_snapshot", e, true))?;
            let mut provider_spec_ids = Vec::with_capacity(parsed_specs.len());
            for (k, v) in parsed_specs {
                provider_spec_ids.push(k.1.clone());
                supply_map.insert(k, v);
            }

            // A01: Read authoritative provider quota dimensions for capacity solver prioritization.
            if let Ok(q_res) = self
                .sdk
                .storage_query(json!({ "domain": pid, "category": "quota", "record_id": "current", "limit": 1 }))
                .await
            {
                if let Ok(q_rows) = extract_rows_strict(&q_res, &format!("read_live_supply quota({pid})"), false) {
                    if let Some(q_obj) = q_rows.first() {
                        let authoritative = q_obj
                            .get("status")
                            .and_then(Value::as_str)
                            .is_some_and(|s| s.eq_ignore_ascii_case("authoritative"));
                        if let Some(dims) = q_obj.get("dimensions").and_then(Value::as_array) {
                            for dim in dims {
                                let limit = dim.get("limit").and_then(Value::as_f64).unwrap_or(0.0);
                                let remaining = dim.get("remaining").and_then(Value::as_f64).unwrap_or(0.0);
                                let hard_limit_remaining = dim
                                    .get("hard_limit_remaining")
                                    .and_then(Value::as_f64)
                                    .unwrap_or(0.0);
                                let days_until_reset = dim
                                    .get("reset_at")
                                    .and_then(Value::as_str)
                                    .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
                                    .map(|dt| {
                                        let secs = (dt.with_timezone(&Utc) - now_utc).num_seconds();
                                        (secs as f64 / 86400.0).max(1.0)
                                    });
                                let info = QuotaSupplyInfo {
                                    authoritative,
                                    limit,
                                    remaining,
                                    hard_limit_remaining,
                                    days_until_reset,
                                };
                                let target_sids: Vec<String> = dim
                                    .get("spec_ids")
                                    .and_then(Value::as_array)
                                    .map(|arr| {
                                        arr.iter()
                                            .filter_map(Value::as_str)
                                            .map(ToString::to_string)
                                            .collect()
                                    })
                                    .filter(|v: &Vec<String>| !v.is_empty())
                                    .unwrap_or_else(|| provider_spec_ids.clone());
                                for sid in target_sids {
                                    let stored = spec_quotas.entry((pid.clone(), sid)).or_insert_with(|| info.clone());
                                    if quota_priority(&pid, Some(&info)) < quota_priority(&pid, Some(stored)) {
                                        *stored = info.clone();
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }

        Ok(LiveSupplySnapshot {
            active_providers: active_set,
            supply_map,
            shared_pools,
            spec_quotas,
        })
    }

    pub async fn run_reconcile(self: &Arc<Self>) -> Result<Value, DomainExecutionFailed> {
        let (
            changed_vec,
            removed_count,
            hard_stop_allocations,
            cloud_to_start,
            cloud_to_release,
            capacity_plan_json,
            total,
            online,
            gitea_url,
            admin_token_for_cleanup,
            now,
            incomplete_actions,
        ) = {
            let _reconcile_guard = self.reconcile_lock.lock().await;
            let snapshot = self.read_live_supply().await?;
            let active_providers = snapshot.active_providers;
            let supply = snapshot.supply_map;
            let shared_pools = snapshot.shared_pools;
            let spec_quotas = snapshot.spec_quotas;
            let now = now_iso();

            // Phase 1: Plan auto-creates, unfinished local registrations, scale-downs, and state transitions
            // on a fresh SSOT snapshot (R13)
            let (
                to_create,
                to_register_records,
                to_remove,
                initial_changed,
                cfg_phase1,
            ) = {
                let _guard = self.state_lock.lock().await;
                let cfg_snap = self.load_config().await?;
                let mut runners_snap = self.load_all_runners().await?;
                let outcome = reconcile_runners(
                    &mut runners_snap,
                    &active_providers,
                    &supply,
                    &shared_pools,
                    &cfg_snap,
                    &now,
                );
                let to_register_records: Vec<RunnerRecord> = outcome
                    .to_register
                    .iter()
                    .filter_map(|rid| runners_snap.get(rid).cloned())
                    .collect();
                (
                    outcome.to_create,
                    to_register_records,
                    outcome.to_remove,
                    outcome.changed,
                    cfg_snap,
                )
            };
            let native_mode = cfg_phase1.runner_mode == "native";
            let runner_bin = cfg_phase1.runner_binary.clone();
            let gitea_url = cfg_phase1.gitea_url.clone();

            // Phase 2: Drive newly derived (`to_create`) AND existing unfinished (`to_register`)
            // local runners through the single unified R11/R12/R13 external registration lifecycle.
            let mut created_records: Vec<RunnerRecord> = Vec::new();
            let mut reregistered_records: Vec<RunnerRecord> = Vec::new();
            let mut incomplete_actions: Vec<String> = Vec::new();

            for mut rec in to_create {
                let is_local = rec.provider_id == "provider_local";
                if native_mode && is_local {
                    if !self
                        .drive_reconcile_local_registration(
                            ExternalRegistrationMode::AutoCreate,
                            &cfg_phase1,
                            &mut rec,
                            &mut incomplete_actions,
                        )
                        .await?
                    {
                        continue;
                    }
                } else {
                    rec.registration_state = "registered".to_string();
                }
                created_records.push(rec);
            }

            if native_mode {
                for mut rec in to_register_records {
                    if !self
                        .drive_reconcile_local_registration(
                            ExternalRegistrationMode::ResumeOrRetry,
                            &cfg_phase1,
                            &mut rec,
                            &mut incomplete_actions,
                        )
                        .await?
                    {
                        continue;
                    }
                    reregistered_records.push(rec);
                }
            }

            // Phase 3a (A01): Read authoritative Gitea snapshot & reconcile existing cloud allocations
            // BEFORE mutating capacity targets. Any Gitea API failure fails closed (no destructive
            // scale-down and no blind scale-up) and keeps `reconciled: false`.
            let gitea_authority = if native_mode
                && !cfg_phase1.admin_api_token.trim().is_empty()
                && !gitea_url.trim().is_empty()
            {
                let admin_tok = &cfg_phase1.admin_api_token;
                let q_res = list_gitea_actions_jobs(&gitea_url, admin_tok, Some("queued")).await;
                let p_res = list_gitea_actions_jobs(&gitea_url, admin_tok, Some("in_progress")).await;
                let r_res = list_gitea_runners(&gitea_url, admin_tok).await;
                match (q_res, p_res, r_res) {
                    (Ok(queued_jobs), Ok(in_progress_jobs), Ok(gitea_runners)) => {
                        if let Err(err) = validate_gitea_capacity_snapshot(&queued_jobs, &in_progress_jobs, &gitea_runners) {
                            incomplete_actions.push("gitea_authority_snapshot_failed".to_string());
                            let _ = self.sdk.log("WARN", &err, json!({})).await;
                            None
                        } else {
                            self.reconcile_cloud_allocations_with_gitea(
                                &gitea_url,
                                admin_tok,
                                &in_progress_jobs,
                                &gitea_runners,
                            )
                            .await;
                            Some((queued_jobs, in_progress_jobs, gitea_runners))
                        }
                    }
                    (q_r, p_r, r_r) => {
                        let err_msg = format!(
                            "queued={:?} in_progress={:?} runners={:?}",
                            q_r.err(),
                            p_r.err(),
                            r_r.err()
                        );
                        incomplete_actions.push("gitea_authority_snapshot_failed".to_string());
                        let _ = self
                            .sdk
                            .log(
                                "WARN",
                                &format!("Gitea authority snapshot failed (skipping capacity delta): {err_msg}"),
                                json!({}),
                            )
                            .await;
                        None
                    }
                }
            } else {
                if native_mode {
                    incomplete_actions.push("gitea_configuration_missing".to_string());
                }
                None
            };

            // Phase 3b: Re-read authoritative `store_cluster`, commit creations/registrations/deletions/states,
            // run global capacity solver (A01), execute unified on-demand local/cloud delta, sync daemons
            let (
                changed_vec,
                removed_count,
                hard_stop_allocations,
                cloud_to_start,
                cloud_to_release,
                capacity_plan_json,
                total,
                online,
                admin_token_for_cleanup,
            ) = {
                let _guard = self.state_lock.lock().await;
                let cfg_snap = self.load_config().await?;
                let mut runners = self.load_all_runners().await?;
                let open_allocs = self.load_open_allocations().await?;
                let mut changed_ids: HashSet<String> = initial_changed.into_iter().collect();
                let mut removed_count: usize = 0;

                for rec in created_records {
                    if let Some(existing) = runners.get_mut(&rec.runner_id) {
                        if existing.registration_state != rec.registration_state
                            || existing.last_error != rec.last_error
                            || existing.constrained_reason != rec.constrained_reason
                            || existing.daemon_state != rec.daemon_state
                            || existing.matrix_state != rec.matrix_state
                        {
                            existing.registration_state = rec.registration_state;
                            existing.last_error = rec.last_error;
                            existing.constrained_reason = rec.constrained_reason;
                            existing.daemon_state = rec.daemon_state;
                            existing.matrix_state = rec.matrix_state;
                            existing.updated_at = now.clone();
                            changed_ids.insert(rec.runner_id.clone());
                        }
                    } else {
                        changed_ids.insert(rec.runner_id.clone());
                        runners.insert(rec.runner_id.clone(), rec);
                    }
                }

                for rec in reregistered_records {
                    if to_remove.contains(&rec.runner_id) {
                        continue;
                    }
                    if let Some(existing) = runners.get_mut(&rec.runner_id) {
                        if existing.registration_state != rec.registration_state
                            || existing.last_error != rec.last_error
                            || existing.constrained_reason != rec.constrained_reason
                            || existing.daemon_state != rec.daemon_state
                            || existing.matrix_state != rec.matrix_state
                        {
                            existing.registration_state = rec.registration_state;
                            existing.last_error = rec.last_error;
                            existing.constrained_reason = rec.constrained_reason;
                            existing.daemon_state = rec.daemon_state;
                            existing.matrix_state = rec.matrix_state;
                            existing.updated_at = now.clone();
                            changed_ids.insert(rec.runner_id.clone());
                        }
                    }
                }

                for rid in &to_remove {
                    let Some(r) = runners.get(rid).cloned() else {
                        continue;
                    };
                    if r.active_allocation_id.is_some() || r.daemon_state == "online_busy" {
                        continue;
                    }
                    if let Err(err) = self
                        .retire_and_delete_runner_locked(&cfg_snap.gitea_url, rid, &r.gitea_runner_name)
                        .await
                    {
                        incomplete_actions.push(format!("scale_down_failed:{rid}"));
                        let _ = self
                            .sdk
                            .log(
                                "WARN",
                                &format!("Failed to retire/delete scaled-down runner {rid}: {}; deferring scale-down", err.0),
                                json!({}),
                            )
                            .await;
                        continue;
                    }
                    runners.remove(rid);
                    removed_count += 1;
                    changed_ids.remove(rid);
                }

                let admin_tok = cfg_snap.admin_api_token.clone();
                let pass2 = reconcile_runners(
                    &mut runners,
                    &active_providers,
                    &supply,
                    &shared_pools,
                    &cfg_snap,
                    &now,
                );
                for rid in pass2.changed {
                    changed_ids.insert(rid);
                }
                // R13: Authoritative convergence check based on current runner state (not only
                // errors produced in this pass): any remaining uncreated or unregistered enabled
                // local runner in `native` mode keeps the pass unconverged.
                for rec in &pass2.to_create {
                    if !incomplete_actions.iter().any(|a| a.ends_with(&format!(":{}", rec.runner_id))) {
                        incomplete_actions.push(format!("uncreated_runner:{}", rec.runner_id));
                    }
                }
                for rid in &pass2.to_register {
                    if !incomplete_actions.iter().any(|a| a.ends_with(&format!(":{rid}"))) {
                        incomplete_actions.push(format!("unregistered_runner:{rid}"));
                    }
                }
                let hard_stop_allocations = pass2.hard_stop_allocations;
                let mut cloud_to_start: Vec<String> = Vec::new();
                let mut cloud_to_release: Vec<(AllocationRecord, String, bool)> = Vec::new();
                let mut capacity_plan_json: Value = Value::Null;
                let mut desired_local_rids: Option<HashSet<String>> = None;
                let mut local_to_resume: Vec<GiteaRunner> = Vec::new();
                let mut local_to_pause: Vec<(String, GiteaRunner)> = Vec::new();

                // A01: Solve global capacity targets when authoritative Gitea snapshot is available.
                if let Some((queued_jobs, _in_progress_jobs, gitea_runners)) = &gitea_authority {
                    let gitea_by_name: HashMap<&str, &GiteaRunner> =
                        gitea_runners.iter().map(|r| (r.name.as_str(), r)).collect();
                    let open_alloc_map: HashMap<&str, &AllocationRecord> = open_allocs
                        .iter()
                        .map(|a| (a.allocation_id.as_str(), a))
                        .collect();

                    let demand_jobs: Vec<QueuedJobDemand> = queued_jobs
                        .iter()
                        .map(|j| QueuedJobDemand {
                            job_id: j.id,
                            labels: j.labels.clone(),
                            owner: j.owner.clone(),
                            repo_full_name: j.repo_full_name.clone(),
                        })
                        .collect();

                    let now_inst = tokio::time::Instant::now();
                    let (running_local_set, cooled_specs): (HashSet<String>, HashSet<(String, String)>) = {
                        let mut rt = self.runtime.lock().await;
                        rt.spec_failure_cooldowns.retain(|_, exp| *exp > now_inst);
                        let running_local: HashSet<String> = runners
                            .values()
                            .filter(|r| r.provider_id == "provider_local" && rt.daemons.is_running(&r.runner_id))
                            .map(|r| r.runner_id.clone())
                            .collect();
                        let cooled: HashSet<(String, String)> =
                            rt.spec_failure_cooldowns.keys().cloned().collect();
                        (running_local, cooled)
                    };

                    // Build spec-level lifecycle counts & solver inputs
                    let mut spec_inputs: Vec<SpecCapacityInput> = Vec::with_capacity(supply.len());
                    for ((pid, sid), sup) in &supply {
                        let spec_runners: Vec<&RunnerRecord> = runners
                            .values()
                            .filter(|r| r.provider_id == *pid && r.spec_id == *sid)
                            .collect();
                        let labels = spec_runners
                            .first()
                            .map(|r| r.labels.clone())
                            .unwrap_or_else(|| derive_runner_labels(&sup.os, &sup.arch, sup.gpu.as_deref()));

                        let mut executing = 0usize;
                        let mut idle = 0usize;
                        let mut starting = 0usize;
                        let mut releasing = 0usize;
                        let mut uncertain = 0usize;

                        if pid == "provider_local" {
                            for r in &spec_runners {
                                let gitea_busy = gitea_by_name
                                    .get(r.gitea_runner_name.as_str())
                                    .is_some_and(|gr| gr.busy);
                                if is_busy_runner(r) || gitea_busy {
                                    executing += 1;
                                } else if running_local_set.contains(&r.runner_id)
                                    && r.registration_state == "registered"
                                    && r.admin_enabled
                                {
                                    idle += 1;
                                }
                            }
                        } else {
                            for a in open_allocs.iter().filter(|a| a.provider_id == *pid && a.spec_id == *sid) {
                                match a.session_phase.as_str() {
                                    "requesting" | "waiting_capacity" => starting += 1,
                                    "executing" => {
                                        let g_busy = a
                                            .gitea_runner_name
                                            .as_deref()
                                            .and_then(|n| gitea_by_name.get(n))
                                            .is_some_and(|gr| gr.busy);
                                        if a.assigned_gitea_job_id.is_some() || g_busy {
                                            executing += 1;
                                        } else {
                                            idle += 1;
                                        }
                                    }
                                    "releasing" => releasing += 1,
                                    "uncertain" | "unresolved_uncertain" => uncertain += 1,
                                    _ => {}
                                }
                            }
                        }

                        let in_cooldown = cooled_specs.contains(&(pid.clone(), sid.clone()));
                        let can_alloc = sup.provider_enabled
                            && sup.spec_enabled
                            && sup.allocatable
                            && !in_cooldown
                            && active_providers.contains(pid);

                        spec_inputs.push(SpecCapacityInput {
                            provider_id: pid.clone(),
                            spec_id: sid.clone(),
                            labels,
                            scope: "global".to_string(),
                            enabled: sup.provider_enabled && sup.spec_enabled,
                            allocatable: can_alloc,
                            capacity: sup.capacity,
                            executing,
                            idle,
                            starting,
                            releasing,
                            uncertain,
                            pool_id: sup.pool_id.clone(),
                            quota: spec_quotas.get(&(pid.clone(), sid.clone())).cloned(),
                        });
                    }

                    let pool_inputs: Vec<SharedPoolCapacityInput> = shared_pools
                        .iter()
                        .map(|((pid, _), p)| SharedPoolCapacityInput {
                            provider_id: pid.clone(),
                            pool_id: p.pool_id.clone(),
                            limit: p.limit,
                            external_occupied: 0,
                        })
                        .collect();

                    let solve_out = solve_capacity(&demand_jobs, &spec_inputs, &pool_inputs)
                        .map_err(|reason| fail("invalid_capacity_snapshot", reason, false))?;
                    capacity_plan_json = json!({
                        "matched_jobs": solve_out.matched_jobs,
                        "unfulfilled_demand": solve_out.unfulfilled_demand,
                        "target_capacity": solve_out.target_capacity.iter().map(|t| json!({
                            "provider_id": t.provider_id,
                            "spec_id": t.spec_id,
                            "desired": t.desired,
                        })).collect::<Vec<_>>(),
                    });

                    // 1. Unified On-Demand Local Runner Delta (0 hot standby, preserve busy)
                    let mut local_keep: HashSet<String> = HashSet::new();
                    for sp in spec_inputs.iter().filter(|s| s.provider_id == "provider_local") {
                        let desired = solve_out
                            .target_map
                            .get(&(sp.provider_id.clone(), sp.spec_id.clone()))
                            .copied()
                            .unwrap_or(0);
                        let mut busy_ids = Vec::new();
                        let mut idle_running_ids = Vec::new();
                        let mut idle_stopped_ids = Vec::new();
                        let mut spec_local: Vec<&RunnerRecord> = runners
                            .values()
                            .filter(|r| r.provider_id == "provider_local" && r.spec_id == sp.spec_id)
                            .collect();
                        spec_local.sort_by(|a, b| a.index.cmp(&b.index).then_with(|| a.runner_id.cmp(&b.runner_id)));

                        for r in spec_local {
                            let gitea_busy = gitea_by_name
                                .get(r.gitea_runner_name.as_str())
                                .is_some_and(|gr| gr.busy);
                            if is_busy_runner(r) || gitea_busy {
                                busy_ids.push(r.runner_id.clone());
                            } else if r.admin_enabled && r.registration_state == "registered" {
                                if running_local_set.contains(&r.runner_id) {
                                    idle_running_ids.push(r.runner_id.clone());
                                } else {
                                    idle_stopped_ids.push(r.runner_id.clone());
                                }
                            }
                        }
                        for rid in &busy_ids {
                            local_keep.insert(rid.clone());
                        }
                        let mut remaining_needed = desired.saturating_sub(busy_ids.len());
                        // Prefer keeping already-running idle daemons first (minimize churn)
                        for rid in idle_running_ids.iter().chain(idle_stopped_ids.iter()) {
                            if remaining_needed == 0 {
                                break;
                            }
                            local_keep.insert(rid.clone());
                            remaining_needed -= 1;
                        }
                        // Any running idle local runner NOT in `local_keep` must be paused -> verified -> stopped
                        for rid in &idle_running_ids {
                            if !local_keep.contains(rid) {
                                if let Some(r) = runners.get(rid) {
                                    if let Some(gr) = gitea_by_name.get(r.gitea_runner_name.as_str()) {
                                        local_to_pause.push((rid.clone(), (*gr).clone()));
                                    }
                                }
                            }
                        }
                        // Any runner in `local_keep` that is paused in Gitea must be resumed
                        for rid in &local_keep {
                            if let Some(r) = runners.get(rid) {
                                if let Some(gr) = gitea_by_name.get(r.gitea_runner_name.as_str()) {
                                    if gr.disabled {
                                        local_to_resume.push((*gr).clone());
                                    }
                                }
                            }
                        }
                    }
                    desired_local_rids = Some(local_keep);

                    // 2. Unified Cloud Ephemeral Runner Delta (scale up or immediately release excess idle)
                    for sp in spec_inputs.iter().filter(|s| s.provider_id != "provider_local") {
                        let desired = solve_out
                            .target_map
                            .get(&(sp.provider_id.clone(), sp.spec_id.clone()))
                            .copied()
                            .unwrap_or(0);
                        let current = sp.executing + sp.idle + sp.starting;
                        if desired > current && !cfg_snap.default_registration_token.trim().is_empty() {
                            let mut to_add = desired - current;
                            let mut cands: Vec<&RunnerRecord> = runners
                                .values()
                                .filter(|r| {
                                    r.provider_id == sp.provider_id
                                        && r.spec_id == sp.spec_id
                                        && r.admin_enabled
                                        && r.registration_state == "registered"
                                        && r.active_allocation_id.is_none()
                                        && !crate::allocation::runner_has_blocking_open_allocation(
                                            &open_allocs,
                                            &r.runner_id,
                                        )
                                })
                                .collect();
                            cands.sort_by(|a, b| a.index.cmp(&b.index).then_with(|| a.runner_id.cmp(&b.runner_id)));
                            for r in cands {
                                if to_add == 0 {
                                    break;
                                }
                                cloud_to_start.push(r.runner_id.clone());
                                to_add -= 1;
                            }
                        } else if desired < current {
                            let mut to_drop = current - desired;
                            let mut excess_allocs: Vec<(AllocationRecord, String)> = runners
                                .values()
                                .filter(|r| r.provider_id == sp.provider_id && r.spec_id == sp.spec_id)
                                .filter_map(|r| {
                                    let aid = r.active_allocation_id.as_deref()?;
                                    let a = open_alloc_map.get(aid)?;
                                    if a.session_phase == "executing" && a.assigned_gitea_job_id.is_none() {
                                        let name = a.registered_runner_name(Some(r))?;
                                        Some(((*a).clone(), name))
                                    } else {
                                        None
                                    }
                                })
                                .collect();
                            excess_allocs.sort_by(|a, b| b.0.started_at.cmp(&a.0.started_at));
                            for (alloc, name) in excess_allocs {
                                if to_drop == 0 {
                                    break;
                                }
                                cloud_to_release.push((alloc, name, false));
                                to_drop -= 1;
                            }
                        }
                    }
                }

                // Resume any local runners that are about to start receiving work, and safely pause
                // any excess idle local runners BEFORE stopping their daemons (A01 Section 10.3).
                if !local_to_resume.is_empty() {
                    for gr in &local_to_resume {
                        if let Err(err) = resume_gitea_runner(&cfg_snap.gitea_url, &admin_tok, gr).await {
                            incomplete_actions.push(format!("resume_gitea_runner_failed:{}", gr.name));
                            let _ = self.sdk.log("WARN", &err, json!({})).await;
                        }
                    }
                }
                if !local_to_pause.is_empty() {
                    let mut paused_rids = Vec::new();
                    for (rid, gr) in &local_to_pause {
                        if let Err(err) = pause_gitea_runner(&cfg_snap.gitea_url, &admin_tok, gr).await {
                            incomplete_actions.push(format!("pause_gitea_runner_failed:{rid}"));
                            let _ = self.sdk.log("WARN", &err, json!({})).await;
                            // Keep running conservatively if pause failed!
                            if let Some(ref mut keep) = desired_local_rids {
                                keep.insert(rid.clone());
                            }
                        } else {
                            paused_rids.push((rid.clone(), gr.name.clone()));
                        }
                    }
                    // Re-verify none of the paused local runners picked up a job in the race window!
                    if !paused_rids.is_empty() {
                        match list_gitea_actions_jobs(&cfg_snap.gitea_url, &admin_tok, Some("in_progress")).await {
                            Ok(in_prog) if in_prog.iter().all(|j| {
                                j.status == "in_progress" && j.runner_name.is_some()
                            }) => {
                                let busy_names: HashSet<&str> = in_prog
                                    .iter()
                                    .filter_map(|j| j.runner_name.as_deref())
                                    .collect();
                                for (rid, gname) in paused_rids {
                                    if busy_names.contains(gname.as_str()) {
                                        if let Some(ref mut keep) = desired_local_rids {
                                            keep.insert(rid);
                                        }
                                    }
                                }
                            }
                            ret => {
                                incomplete_actions.push("reverify_local_pause_failed".to_string());
                                if let Err(err) = ret {
                                    let _ = self.sdk.log("WARN", &err, json!({})).await;
                                }
                                // Conservative: keep running if re-verification failed!
                                for (rid, _) in paused_rids {
                                    if let Some(ref mut keep) = desired_local_rids {
                                        keep.insert(rid);
                                    }
                                }
                            }
                        }
                    }
                }

                if native_mode && desired_local_rids.is_some() {
                    let mut rt = self.runtime.lock().await;
                    let runner_list: Vec<_> = runners
                        .values()
                        .map(|r| {
                            let should_run = r.provider_id == "provider_local"
                                && desired_local_rids.as_ref().is_some_and(|keep| keep.contains(&r.runner_id));
                            (r.runner_id.clone(), r.labels.clone(), r.os.clone(), r.arch.clone(), should_run)
                        })
                        .collect();
                    for (rid, labels, os, arch, should_run) in runner_list {
                        if let Err(err_msg) = rt
                            .daemons
                            .sync_daemon(&self.sdk, &runner_bin, &rid, &labels, (&os, &arch), should_run, &self.daemon_tx)
                            .await
                        {
                            incomplete_actions.push(format!("sync_daemon_failed:{rid}"));
                            if let Some(rec) = runners.get_mut(&rid) {
                                rec.daemon_state = "error".to_string();
                                rec.matrix_state = "offline".to_string();
                                rec.constrained_reason = Some("守护进程启动失败".to_string());
                                rec.last_error = Some(err_msg);
                                rec.updated_at = now.clone();
                                changed_ids.insert(rid);
                            }
                        } else if desired_local_rids.is_some() && !should_run {
                            if let Some(rec) = runners.get_mut(&rid) {
                                if rec.provider_id == "provider_local"
                                    && rec.registration_state == "registered"
                                    && rec.admin_enabled
                                    && rec.daemon_state == "online_idle"
                                {
                                    rec.daemon_state = "offline".to_string();
                                    rec.matrix_state = "offline".to_string();
                                    rec.constrained_reason = Some("无排队需求，已按需停止".to_string());
                                    rec.updated_at = now.clone();
                                    changed_ids.insert(rid);
                                }
                            }
                        }
                    }
                } else if !native_mode {
                    self.runtime.lock().await.daemons.stop_all().await;
                }

                // R13: Persist each changed runner independently so already-succeeded updates
                // are preserved while any persistence failure marks the pass unconverged.
                let mut persisted_ids = Vec::new();
                for rid in &changed_ids {
                    if let Some(rec) = runners.get(rid) {
                        if let Err(err) = self.persist_runner_strict(rec).await {
                            incomplete_actions.push(format!("persist_runner_failed:{rid}"));
                            let _ = self
                                .sdk
                                .log(
                                    "WARN",
                                    &format!("Failed to persist reconciled runner {rid}: {}", err.0),
                                    json!({}),
                                )
                                .await;
                        } else {
                            persisted_ids.push(rid.clone());
                        }
                    }
                }
                let total = runners.len();
                let online = runners
                    .values()
                    .filter(|r| matches!(r.matrix_state.as_str(), "idle" | "busy"))
                    .count();
                persisted_ids.sort();
                (
                    persisted_ids,
                    removed_count,
                    hard_stop_allocations,
                    cloud_to_start,
                    cloud_to_release,
                    capacity_plan_json,
                    total,
                    online,
                    admin_tok,
                )
            };
            (
                changed_vec,
                removed_count,
                hard_stop_allocations,
                cloud_to_start,
                cloud_to_release,
                capacity_plan_json,
                total,
                online,
                gitea_url,
                admin_token_for_cleanup,
                now,
                incomplete_actions,
            )
        };

        // Execute cross-domain hard-limit releases AFTER releasing `reconcile_lock` (R04).
        for (rid, alloc_id) in &hard_stop_allocations {
            self.force_release_hard_stop_allocation(rid, alloc_id).await;
        }

        // A01: Execute capacity-driven cloud scale-up and excess idle cloud release AFTER releasing `reconcile_lock`.
        for rid in cloud_to_start {
            let s = self.clone();
            tokio::spawn(async move {
                s.start_cloud_capacity_for_runner(&rid).await;
            });
        }
        if !cloud_to_release.is_empty() {
            self.release_idle_cloud_allocations(&gitea_url, &admin_token_for_cleanup, cloud_to_release)
                .await;
        }

        // Process all durable `pending_cleanup` obligations (both newly scaled-down and crash-recovered; R06/R12).
        // R13: Any remaining actionable cleanup obligation for the current Gitea instance keeps
        // `reconciled: false` so `reconcile_worker` continues driving cleanup retry convergence.
        let mut incomplete_actions = incomplete_actions;
        let remaining_cleanups = self
            .retry_pending_runner_cleanups(&gitea_url, &admin_token_for_cleanup)
            .await;
        incomplete_actions.extend(remaining_cleanups);
        incomplete_actions.sort();
        incomplete_actions.dedup();

        if !changed_vec.is_empty() || removed_count > 0 {
            self.notify_changed("runner", None).await;
        }

        let fully_converged = incomplete_actions.is_empty();
        Ok(json!({
            "reconciled": fully_converged,
            "partial_convergence": !fully_converged,
            "incomplete_actions": incomplete_actions,
            "capacity_plan": capacity_plan_json,
            "total_runners": total,
            "online_runners": online,
            "changed_runners": changed_vec,
            "observed_at": now,
        }))
    }

    /// Executes one local runner registration step for `run_reconcile` (`to_create` or `to_register`)
    /// through the unified `ensure_external_runner_registered_locked` lifecycle under `state_lock`.
    ///
    /// For `AutoCreate`, durably persists the `RunnerRecord` with `registration_state = "pending"`
    /// BEFORE invoking external registration so a crash after remote registration is always
    /// recovered via `ResumeOrRetry` instead of being misidentified as a fresh `AutoCreate`.
    /// Returns `Ok(true)` if `rec` should be committed, or `Ok(false)` if deferred/aborted.
    async fn drive_reconcile_local_registration(
        &self,
        mode: ExternalRegistrationMode,
        cfg: &ClusterConfig,
        rec: &mut RunnerRecord,
        incomplete_actions: &mut Vec<String>,
    ) -> Result<bool, DomainExecutionFailed> {
        let outcome = {
            let _guard = self.state_lock.lock().await;
            let (effective_mode, needs_intent_persist) = if matches!(mode, ExternalRegistrationMode::AutoCreate) {
                let pending_cleanup_rids = self.load_pending_cleanup_runner_ids().await?;
                if pending_cleanup_rids.contains(&rec.runner_id) {
                    incomplete_actions.push(format!("defer_create_pending_cleanup:{}", rec.runner_id));
                    return Ok(false);
                }
                if self.load_runner(&rec.runner_id).await?.is_some() {
                    // Already persisted by an earlier attempt or concurrent path: MUST recover via ResumeOrRetry.
                    (ExternalRegistrationMode::ResumeOrRetry, false)
                } else {
                    (ExternalRegistrationMode::AutoCreate, true)
                }
            } else {
                (mode, false)
            };

            let mut intent_rec = rec.clone();
            intent_rec.registration_state = "pending".to_string();
            intent_rec.daemon_state = "offline".to_string();
            intent_rec.matrix_state = "offline".to_string();
            intent_rec.updated_at = now_iso();

            let mut intent_persisted = !needs_intent_persist;
            let exec_res = execute_with_durable_intent(
                needs_intent_persist,
                || async {
                    self.persist_runner_strict(&intent_rec).await?;
                    intent_persisted = true;
                    Ok(())
                },
                || async {
                    self.ensure_external_runner_registered_locked(
                        effective_mode,
                        cfg,
                        &cfg.default_registration_token,
                        &rec.runner_id,
                        &rec.gitea_runner_name,
                        &rec.labels,
                    )
                    .await
                },
            )
            .await;

            match exec_res {
                Ok(outcome) => outcome,
                Err(err) if !intent_persisted => {
                    incomplete_actions.push(format!("persist_registration_intent_failed:{}", rec.runner_id));
                    let _ = self
                        .sdk
                        .log(
                            "WARN",
                            &format!(
                                "Failed to persist pending registration intent for {}: {}; skipping external registration",
                                rec.runner_id, err.0
                            ),
                            json!({}),
                        )
                        .await;
                    return Ok(false);
                }
                Err(err) => return Err(err),
            }
        };
        match outcome {
            ExternalRegistrationOutcome::Registered => {
                rec.registration_state = "registered".to_string();
                rec.constrained_reason = None;
                rec.last_error = None;
                let _ = self
                    .sdk
                    .log(
                        "INFO",
                        &format!(
                            "Converged local runner registration {} ({}/{})",
                            rec.runner_id, rec.provider_id, rec.spec_id
                        ),
                        json!({}),
                    )
                    .await;
                Ok(true)
            }
            ExternalRegistrationOutcome::CleanupPending(_) => {
                let tag = if matches!(mode, ExternalRegistrationMode::AutoCreate) {
                    "defer_create_pending_cleanup"
                } else {
                    "defer_register_pending_cleanup"
                };
                incomplete_actions.push(format!("{tag}:{}", rec.runner_id));
                Ok(false)
            }
            ExternalRegistrationOutcome::MissingToken(msg) => {
                rec.registration_state = "unregistered".to_string();
                rec.daemon_state = "offline".to_string();
                rec.matrix_state = "offline".to_string();
                rec.constrained_reason = Some("缺少默认 Gitea 注册令牌".to_string());
                rec.last_error = Some(msg);
                incomplete_actions.push(format!("missing_registration_token:{}", rec.runner_id));
                Ok(true)
            }
            ExternalRegistrationOutcome::Conflict(msg) => {
                rec.registration_state = "failed".to_string();
                rec.daemon_state = "error".to_string();
                rec.matrix_state = "offline".to_string();
                rec.constrained_reason = Some("外部注册身份冲突".to_string());
                rec.last_error = Some(msg.clone());
                incomplete_actions.push(format!("registration_conflict:{}", rec.runner_id));
                let _ = self
                    .sdk
                    .log(
                        "WARN",
                        &format!("Local runner {} registration conflict: {msg}", rec.runner_id),
                        json!({}),
                    )
                    .await;
                Ok(true)
            }
            ExternalRegistrationOutcome::Indeterminate(msg) => {
                rec.registration_state = "failed".to_string();
                rec.daemon_state = "error".to_string();
                rec.matrix_state = "offline".to_string();
                rec.constrained_reason = Some("外部注册状态待确认".to_string());
                rec.last_error = Some(msg.clone());
                incomplete_actions.push(format!("uncertain_external_state:{}", rec.runner_id));
                let _ = self
                    .sdk
                    .log(
                        "WARN",
                        &format!("Local runner {} registration indeterminate: {msg}", rec.runner_id),
                        json!({}),
                    )
                    .await;
                Ok(true)
            }
            ExternalRegistrationOutcome::RegisterFailed(err_msg) => {
                rec.registration_state = "failed".to_string();
                rec.daemon_state = "error".to_string();
                rec.matrix_state = "offline".to_string();
                rec.constrained_reason = Some("自动注册失败".to_string());
                rec.last_error = Some(err_msg.clone());
                incomplete_actions.push(format!("auto_register_failed:{}", rec.runner_id));
                let _ = self
                    .sdk
                    .log(
                        "WARN",
                        &format!("Auto-register {} failed: {err_msg}", rec.runner_id),
                        json!({}),
                    )
                    .await;
                Ok(true)
            }
        }
    }

    /// Strictly reads all logical `runner_id`s that currently have an unfinished `pending_cleanup`
    /// obligation. Never treats a storage/parse failure as an empty set (R12).
    pub(crate) async fn load_pending_cleanup_runner_ids(&self) -> Result<HashSet<String>, DomainExecutionFailed> {
        let res = self
            .sdk
            .storage_query(json!({ "category": "pending_cleanup", "limit": u32::MAX }))
            .await
            .map_err(|e| fail("storage_error", format!("读取 pending_cleanup 失败: {e}"), true))?;
        let rows = extract_rows_strict(&res, "load_pending_cleanup", true)
            .map_err(|e| fail("storage_error", e, true))?;
        Ok(rows
            .into_iter()
            .filter_map(|row| row.get("runner_id").and_then(Value::as_str).map(ToString::to_string))
            .filter(|rid| !rid.trim().is_empty())
            .collect())
    }

    /// Permanent retirement used by auto scale-down (R06/R12/R17).
    /// Caller MUST hold `self.state_lock`.
    pub async fn retire_and_delete_runner_locked(
        &self,
        gitea_url: &str,
        rid: &str,
        gitea_runner_name: &str,
    ) -> Result<Option<u64>, DomainExecutionFailed> {
        self.runtime.lock().await.daemons.stop_daemon(rid).await;
        let local_ident = inspect_local_runner_identity(rid);
        let gid = if let Some(ident) = local_ident {
            let effective_url = if !ident.address.trim().is_empty() {
                ident.address.as_str()
            } else {
                gitea_url
            };
            let effective_name = if !ident.name.trim().is_empty() {
                ident.name.as_str()
            } else {
                gitea_runner_name
            };
            let norm_url = normalize_gitea_url(effective_url);
            let rec_id = cleanup_record_id(&norm_url, ident.id);
            self.sdk
                .storage_insert(
                    &rec_id,
                    "pending_cleanup",
                    json!({
                        "record_id": rec_id,
                        "gitea_runner_id": ident.id,
                        "runner_id": rid,
                        "gitea_runner_name": effective_name,
                        "gitea_url": norm_url,
                        "remote_deleted": false,
                        "updated_at": now_iso(),
                    }),
                    true,
                )
                .await
                .map_err(|e| fail("storage_error", format!("持久化清理义务 {rec_id} 失败: {e}"), true))?;
            Some(ident.id)
        } else {
            None
        };
        self.delete_runner_record_strict(rid).await?;
        Ok(gid)
    }

    /// Executes durable `pending_cleanup` obligations bound to full external identity
    /// `(normalized_gitea_url, gitea_runner_name, gitea_runner_id)`.
    /// Retains the obligation on missing credentials, URL mismatch, remote failure, or local `.runner`
    /// removal error; serializes local identity verification/deletion under `state_lock` (R12/FI-16/FI-17).
    /// Returns any remaining actionable obligations for the current Gitea instance so callers
    /// keep `reconciled: false` and continue retry convergence (R13).
    pub async fn retry_pending_runner_cleanups(&self, gitea_url: &str, admin_token: &str) -> Vec<String> {
        let Ok(res) = self
            .sdk
            .storage_query(json!({ "category": "pending_cleanup", "limit": u32::MAX }))
            .await
        else {
            return vec!["pending_cleanup_query_failed".to_string()];
        };
        let Ok(rows) = extract_rows_strict(&res, "retry_pending_runner_cleanups", true) else {
            return vec!["pending_cleanup_query_failed".to_string()];
        };
        if rows.is_empty() {
            return Vec::new();
        }
        let current_url = normalize_gitea_url(gitea_url);
        let mut remaining = Vec::new();
        for mut row in rows {
            let Some(gid) = row.get("gitea_runner_id").and_then(Value::as_u64) else {
                continue;
            };
            let rec_id = resolve_cleanup_record_id(&row, gid);
            let rid = row.get("runner_id").and_then(Value::as_str).unwrap_or("").to_string();
            let expected_name = row
                .get("gitea_runner_name")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .to_string();
            let expected_url = row
                .get("gitea_url")
                .and_then(Value::as_str)
                .map(normalize_gitea_url)
                .unwrap_or_default();
            let mut remote_deleted = row.get("remote_deleted").and_then(Value::as_bool).unwrap_or(false);
            let belongs_to_other_instance =
                !expected_url.is_empty() && !current_url.is_empty() && expected_url != current_url;

            // Check under `state_lock` whether `runner:{rid}` still owns this exact full external
            // identity `(gid, expected_url, expected_name)` (crash between persisting cleanup and
            // deleting `runner:{rid}`; R12).
            {
                let _guard = self.state_lock.lock().await;
                let Ok(existing_runners) = self.load_all_runners().await else {
                    remaining.push(format!("pending_cleanup_ownership_check_failed:{rec_id}"));
                    continue;
                };
                let effective_url_for_check = if expected_url.is_empty() {
                    current_url.as_str()
                } else {
                    expected_url.as_str()
                };
                if !rid.is_empty()
                    && existing_runners.contains_key(&rid)
                    && inspect_local_runner_identity(&rid)
                        .is_some_and(|local| local.matches_cleanup(gid, effective_url_for_check, &expected_name))
                {
                    if !belongs_to_other_instance {
                        remaining.push(format!("pending_cleanup_owned:{rec_id}"));
                    }
                    continue;
                }
            }

            if let Some(reason) =
                cleanup_remote_precondition_block(&expected_url, &current_url, admin_token, remote_deleted)
            {
                let _ = self
                    .sdk
                    .log(
                        "WARN",
                        &format!(
                            "Retaining pending cleanup #{gid} ({rid}): {reason} (target='{expected_url}', current='{current_url}')"
                        ),
                        json!({}),
                    )
                    .await;
                if !belongs_to_other_instance {
                    remaining.push(format!("pending_cleanup_{reason}:{rec_id}"));
                }
                continue;
            }
            if !remote_deleted {
                if let Err(err) = delete_gitea_runner_if_exists(gitea_url, admin_token, gid).await {
                    let _ = self
                        .sdk
                        .log(
                            "WARN",
                            &format!("Remote Gitea cleanup for runner #{gid} ({rid}) failed: {err}; will retry"),
                            json!({}),
                        )
                        .await;
                    remaining.push(format!("pending_cleanup_remote_failed:{rec_id}"));
                    continue;
                }
                remote_deleted = true;
                if let Some(obj) = row.as_object_mut() {
                    obj.insert("remote_deleted".to_string(), json!(true));
                    obj.insert("updated_at".to_string(), json!(now_iso()));
                }
                let _ = self
                    .sdk
                    .storage_insert(&rec_id, "pending_cleanup", row.clone(), true)
                    .await;
            }

            // Serialize full-identity local `.runner` check+delete under `state_lock` so concurrent
            // same-name or cross-instance runner recreation cannot race with delayed cleanup (R12/FI-17).
            if !rid.is_empty() {
                let effective_url_for_local = if expected_url.is_empty() {
                    current_url.as_str()
                } else {
                    expected_url.as_str()
                };
                let local_res = {
                    let _guard = self.state_lock.lock().await;
                    remove_local_runner_identity_if_matches(&rid, gid, effective_url_for_local, &expected_name).await
                };
                if let Err(err) = local_res {
                    let _ = self
                        .sdk
                        .log(
                            "WARN",
                            &format!("Local identity cleanup for #{gid} ({rid}) failed: {err}; retaining obligation"),
                            json!({}),
                        )
                        .await;
                    remaining.push(format!("pending_cleanup_local_failed:{rec_id}"));
                    continue;
                }
            }

            if remote_deleted {
                if let Err(err) = self.sdk.storage_delete(json!({ "record_id": rec_id })).await {
                    let _ = self
                        .sdk
                        .log(
                            "WARN",
                            &format!("Failed to delete completed cleanup record {rec_id}: {err}"),
                            json!({}),
                        )
                        .await;
                    remaining.push(format!("pending_cleanup_delete_failed:{rec_id}"));
                    continue;
                }
                let _ = self
                    .sdk
                    .log("INFO", &format!("Completed durable Gitea runner cleanup #{gid} ({rid})"), json!({}))
                    .await;
            }
        }
        remaining
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fi01_fi02_rejects_malformed_runtime_and_truncated_or_invalid_spec_snapshots() {
        assert!(parse_active_providers_from_runtime(&json!({})).is_err());
        assert!(parse_active_providers_from_runtime(&json!({"domains": "bad"})).is_err());
        assert_eq!(
            parse_active_providers_from_runtime(&json!({"domains": []})).unwrap(),
            Vec::<String>::new()
        );

        let empty_pools = HashMap::new();
        assert!(parse_provider_specs("provider_cnb", "CNB", true, &empty_pools, &json!({})).is_err());
        assert!(parse_provider_specs(
            "provider_cnb",
            "CNB",
            true,
            &empty_pools,
            &json!({"records": [], "has_more": true})
        )
        .is_err());
        assert!(parse_provider_specs(
            "provider_cnb",
            "CNB",
            true,
            &empty_pools,
            &json!({"records": [{"data": {"enabled": true}}]})
        )
        .is_err());
        assert!(parse_provider_specs(
            "provider_cnb",
            "CNB",
            true,
            &empty_pools,
            &json!({"records": []})
        )
        .unwrap()
        .is_empty());
    }

    #[test]
    fn shared_pool_membership_is_not_last_writer_wins() {
        let pool = json!({"pool_id":"a", "limit":1, "active":0, "reserved":0, "spec_ids":["x"]});
        let mut other = pool.clone();
        other["pool_id"] = json!("b");
        assert!(parse_shared_pools(&json!({"shared_pools":[pool.clone(), other]})).is_err());
        assert!(parse_shared_pools(&json!({"shared_pools":[pool.clone(), {}]})).is_err());
        assert!(parse_shared_pools(&json!({"shared_pools":null})).is_err());
        let (_, membership) = parse_shared_pools(&json!({"shared_pools":[pool]})).unwrap();
        for rows in [
            json!({"records":[]}),
            json!({"records":[{"spec_id":"x","pool_id":"b"}]}),
            json!({"records":[{"spec_id":"x"},{"spec_id":"x"}]}),
        ] {
            assert!(parse_provider_specs("p", "P", true, &membership, &rows).is_err());
        }
        let rows = json!({"records":[{"spec_id":"x","pool_id":"a"}]});
        let specs = parse_provider_specs("p", "P", true, &membership, &rows).unwrap();
        assert_eq!(specs[0].1.pool_id.as_deref(), Some("a"));
    }

    #[test]
    fn inconsistent_gitea_views_do_not_feed_the_capacity_solver() {
        let queued = GiteaActionJob {
            id: 1, status: "queued".into(), runner_name: None, name: String::new(),
            labels: vec!["linux".into()], owner: String::new(), repo_full_name: String::new(),
        };
        let mut running = GiteaActionJob {
            id: 2, status: "in_progress".into(),
            runner_name: Some("runner-a".into()), ..queued.clone()
        };
        let runner = GiteaRunner {
            id: 3, busy: true, name: "runner-a".into(), status: "online".into(), disabled: false,
        };
        let q = std::slice::from_ref(&queued);
        let r = std::slice::from_ref(&runner);
        assert!(validate_gitea_capacity_snapshot(q, std::slice::from_ref(&running), r).is_ok());
        assert!(validate_gitea_capacity_snapshot(q, std::slice::from_ref(&running), &[]).is_err());
        assert!(validate_gitea_capacity_snapshot(q, &[], &[runner.clone(), runner.clone()]).is_err());
        running.id = queued.id;
        assert!(validate_gitea_capacity_snapshot(q, std::slice::from_ref(&running), r).is_err());
        running.id = 2;
        running.runner_name = None;
        assert!(validate_gitea_capacity_snapshot(q, &[running], r).is_err());
    }

    #[tokio::test]
    async fn fi08_local_runner_identity_cleanup_never_deletes_recreated_runner_with_new_gid() {
        let dir = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("target")
            .join("test-tmp")
            .join(format!("runnermeld-fi08-{}", uuid::Uuid::new_v4()));
        tokio::fs::create_dir_all(&dir).await.unwrap();
        let dot_runner = dir.join(".runner");
        // Newly recreated runner has gid = 2002 on instance B
        tokio::fs::write(
            &dot_runner,
            r#"{"id":2002,"name":"rm-runner-local-01","address":"https://git.b.test/"}"#,
        )
        .await
        .unwrap();

        // 1. Delayed cleanup for old gid = 1001 MUST NOT delete the recreated `.runner` file
        assert_eq!(
            remove_local_runner_identity_in_dir_if_matches(
                &dir,
                1001,
                "https://git.b.test",
                "rm-runner-local-01",
            )
            .await
            .unwrap(),
            false
        );
        assert!(dot_runner.exists());

        // 2. R12: Cross-Gitea-instance cleanup with SAME numeric gid = 2002 and SAME name
        //    on different URL (git.a.test vs git.b.test) MUST NOT delete git.b.test's `.runner`!
        assert_eq!(
            remove_local_runner_identity_in_dir_if_matches(
                &dir,
                2002,
                "https://git.a.test",
                "rm-runner-local-01",
            )
            .await
            .unwrap(),
            false
        );
        assert!(dot_runner.exists());

        // 3. Same gid & URL but different runner name MUST NOT delete
        assert_eq!(
            remove_local_runner_identity_in_dir_if_matches(
                &dir,
                2002,
                "https://git.b.test",
                "rm-runner-other",
            )
            .await
            .unwrap(),
            false
        );
        assert!(dot_runner.exists());

        // 4. Exact full identity match (gid + normalized URL + name) deletes it
        assert_eq!(
            remove_local_runner_identity_in_dir_if_matches(
                &dir,
                2002,
                "HTTPS://GIT.B.TEST/",
                "rm-runner-local-01",
            )
            .await
            .unwrap(),
            true
        );
        assert!(!dot_runner.exists());

        // 5. Idempotent when already removed
        assert_eq!(
            remove_local_runner_identity_in_dir_if_matches(
                &dir,
                2002,
                "https://git.b.test",
                "rm-runner-local-01",
            )
            .await
            .unwrap(),
            false
        );
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[test]
    fn fi16_cleanup_obligation_retains_on_missing_creds_url_mismatch_and_completes_after_remote_deleted() {
        // Missing token or URL -> MUST retain obligation
        assert_eq!(
            cleanup_remote_precondition_block("https://git.a.test", "https://git.a.test", "", false),
            Some("missing_credentials")
        );
        assert_eq!(
            cleanup_remote_precondition_block("https://git.a.test", "", "tok", false),
            Some("missing_credentials")
        );
        // Switched to a different Gitea instance -> MUST NOT delete numeric ID on wrong instance
        assert_eq!(
            cleanup_remote_precondition_block("https://git.old.test/", "https://git.new.test", "tok", false),
            Some("gitea_url_mismatch")
        );
        // Normalized matching URL + token -> allowed
        assert_eq!(
            cleanup_remote_precondition_block("https://git.a.test/", "https://git.a.test", "tok", false),
            None
        );
        // Once remote_deleted == true, local cleanup may finish even if credentials are now absent
        assert_eq!(
            cleanup_remote_precondition_block("https://git.a.test", "", "", true),
            None
        );
    }

    #[test]
    fn r12_cleanup_keys_namespace_by_gitea_url_and_preserve_legacy_records() {
        let key_a1 = cleanup_record_id("https://git.a.test/", 42);
        let key_a2 = cleanup_record_id("HTTPS://GIT.A.TEST", 42);
        let key_b = cleanup_record_id("https://git.b.test", 42);
        assert_eq!(key_a1, key_a2);
        assert_ne!(key_a1, key_b);
        assert!(key_a1.starts_with("cleanup:") && key_a1.ends_with(":42"));

        // New records use their stored namespaced record_id; legacy rows fall back to cleanup:{gid}
        assert_eq!(
            resolve_cleanup_record_id(&json!({"record_id": key_a1, "gitea_runner_id": 42}), 42),
            key_a1
        );
        assert_eq!(
            resolve_cleanup_record_id(&json!({"gitea_runner_id": 42}), 42),
            "cleanup:42"
        );
    }

    #[tokio::test]
    async fn auto_create_durable_intent_failure_blocks_external_registration() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let external_calls = AtomicUsize::new(0);

        // 1. When persisting the pending registration intent fails, external registration MUST NOT run
        let res: Result<&str, &str> = execute_with_durable_intent(
            true,
            || async { Err("storage_unavailable") },
            || async {
                external_calls.fetch_add(1, Ordering::SeqCst);
                Ok("registered")
            },
        )
        .await;
        assert_eq!(res, Err("storage_unavailable"));
        assert_eq!(external_calls.load(Ordering::SeqCst), 0);

        // 2. When intent persistence succeeds, external registration executes strictly afterwards
        let order = std::sync::Mutex::new(Vec::<&str>::new());
        let ok_res: Result<&str, &str> = execute_with_durable_intent(
            true,
            || async {
                order.lock().unwrap().push("persist_intent");
                Ok(())
            },
            || async {
                order.lock().unwrap().push("external_register");
                external_calls.fetch_add(1, Ordering::SeqCst);
                Ok("registered")
            },
        )
        .await;
        assert_eq!(ok_res, Ok("registered"));
        assert_eq!(external_calls.load(Ordering::SeqCst), 1);
        assert_eq!(*order.lock().unwrap(), vec!["persist_intent", "external_register"]);
    }
}
