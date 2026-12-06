//! Live provider supply reader and runner reconciliation orchestrator.

use crate::daemon_manager::{
    cleanup_permanent_runner_identity, read_gitea_runner_numeric_id, runner_work_dir, DaemonManager,
};
use crate::gitea_client::delete_gitea_runner_if_exists;
use crate::reconciler::{
    normalize_arch, normalize_os, reconcile_runners, RunnerRecord, SharedPoolSnapshot, SpecSupply,
};
use crate::service::{extract_rows, fail, now_iso, ClusterService};
use atelier_sdk::DomainExecutionFailed;
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};

pub struct LiveSupplySnapshot {
    pub active_providers: HashSet<String>,
    pub supply_map: HashMap<(String, String), SpecSupply>,
    pub shared_pools: HashMap<(String, String), SharedPoolSnapshot>,
}

/// Strictly parses active `provider_*` domain IDs from a `query_runtime` response.
/// Rejects malformed responses rather than silently treating them as "all providers offline".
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

/// Strictly parses a provider's spec query response; rejects malformed/truncated payloads
/// so a read/parse error can never be mistaken for "all specs deleted".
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
        let pool_id = spec
            .get("pool_id")
            .and_then(Value::as_str)
            .map(ToString::to_string)
            .or_else(|| spec_to_pool.get(sid).cloned());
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
                pool_id,
            },
        ));
    }
    Ok(out)
}

impl ClusterService {
    /// Read authoritative supply status & shared concurrency pools directly from each active `store_provider_*` table.
    /// Fails explicitly on any runtime, meta, or spec query error so incomplete snapshots can NEVER cause runner deletion.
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
            if let Some(m) = extract_rows(&meta_res).first() {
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

            let spec_res = self
                .sdk
                .storage_query(json!({ "domain": pid, "category": "spec", "limit": u32::MAX }))
                .await
                .map_err(|e| fail("storage_error", format!("读取厂商 {pid} 规格列表失败，中止本轮对账: {e}"), true))?;
            let parsed_specs = parse_provider_specs(&pid, &display_name, meta_ok, &spec_to_pool, &spec_res)
                .map_err(|e| fail("invalid_supply_snapshot", e, true))?;
            for (k, v) in parsed_specs {
                supply_map.insert(k, v);
            }
        }

        Ok(LiveSupplySnapshot {
            active_providers: active_set,
            supply_map,
            shared_pools,
        })
    }

    pub async fn run_reconcile(&self) -> Result<Value, DomainExecutionFailed> {
        let (changed_vec, removed_ids, hard_stop_allocations, total, online, gitea_url, admin_token_for_cleanup, now) = {
            let _reconcile_guard = self.reconcile_lock.lock().await;
            let snapshot = self.read_live_supply().await?;
            let active_providers = snapshot.active_providers;
            let supply = snapshot.supply_map;
            let shared_pools = snapshot.shared_pools;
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

        // Phase 2: Register newly derived logical runners outside the state lock.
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
        let (changed_vec, removed_ids, hard_stop_allocations, total, online, admin_token_for_cleanup) = {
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
                if let Err(err) = self
                    .sdk
                    .storage_delete(json!({ "record_id": format!("runner:{rid}") }))
                    .await
                {
                    let _ = self
                        .sdk
                        .log(
                            "WARN",
                            &format!("Failed to delete scaled-down runner {rid} from store_cluster: {err}; keeping record for retry"),
                            json!({}),
                        )
                        .await;
                    continue;
                }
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
            let hard_stop_allocations = pass2.hard_stop_allocations;

            if native_mode {
                let runner_list: Vec<_> = st
                    .runners
                    .values()
                    .map(|r| {
                        let should_run = r.provider_id == "provider_local"
                            && matches!(
                                r.daemon_state.as_str(),
                                "online_idle" | "online_busy" | "starting" | "draining"
                            );
                        (r.runner_id.clone(), r.labels.clone(), r.os.clone(), r.arch.clone(), should_run)
                    })
                    .collect();
                for (rid, labels, os, arch, should_run) in runner_list {
                    if let Err(err_msg) = st
                        .daemons
                        .sync_daemon(&self.sdk, &runner_bin, &rid, &labels, (&os, &arch), should_run, &self.daemon_tx)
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
                    self.persist_runner_strict(rec).await?;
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
            (changed_vec, removed_ids, hard_stop_allocations, total, online, admin_tok)
        };
            (
                changed_vec,
                removed_ids,
                hard_stop_allocations,
                total,
                online,
                gitea_url,
                admin_token_for_cleanup,
                now,
            )
        };

        // Execute cross-domain hard-limit releases AFTER releasing `reconcile_lock` so provider
        // callbacks cannot create a circular wait (fixes R04).
        for (rid, alloc_id) in &hard_stop_allocations {
            self.force_release_hard_stop_allocation(rid, alloc_id).await;
        }

        // Clean up remote Gitea runner records & local `.runner` files for permanently scaled-down runners.
        // On remote cleanup failure, persist a `pending_cleanup` obligation so restarts can retry idempotently (fixes R06).
        for rid in &removed_ids {
            match cleanup_permanent_runner_identity(&gitea_url, &admin_token_for_cleanup, rid).await {
                Ok(Some(gid)) => {
                    let _ = self
                        .sdk
                        .storage_delete(json!({ "record_id": format!("cleanup:{rid}") }))
                        .await;
                    let _ = self
                        .sdk
                        .log("INFO", &format!("Removed scaled-down runner {rid} from Gitea (id={gid})"), json!({}))
                        .await;
                }
                Ok(None) => {
                    let _ = self
                        .sdk
                        .storage_delete(json!({ "record_id": format!("cleanup:{rid}") }))
                        .await;
                }
                Err(e) => {
                    if let Some(gid) = read_gitea_runner_numeric_id(rid) {
                        let _ = self
                            .sdk
                            .storage_insert(
                                &format!("cleanup:{rid}"),
                                "pending_cleanup",
                                json!({ "runner_id": rid, "gitea_runner_id": gid, "updated_at": now_iso() }),
                                true,
                            )
                            .await;
                    }
                    let _ = self
                        .sdk
                        .log("WARN", &format!("Remote Gitea cleanup for {rid} failed: {e}; persisted pending_cleanup for retry"), json!({}))
                        .await;
                }
            }
        }

        // Retry any previously persisted remote Gitea runner cleanup obligations.
        self.retry_pending_runner_cleanups(&gitea_url, &admin_token_for_cleanup).await;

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

    pub async fn retry_pending_runner_cleanups(&self, gitea_url: &str, admin_token: &str) {
        if gitea_url.trim().is_empty() || admin_token.trim().is_empty() {
            return;
        }
        let Ok(res) = self
            .sdk
            .storage_query(json!({ "category": "pending_cleanup", "limit": u32::MAX }))
            .await
        else {
            return;
        };
        for row in extract_rows(&res) {
            let Some(rid) = row.get("runner_id").and_then(Value::as_str) else {
                continue;
            };
            let Some(gid) = row.get("gitea_runner_id").and_then(Value::as_u64) else {
                continue;
            };
            if delete_gitea_runner_if_exists(gitea_url, admin_token, gid).await.is_ok() {
                let _ = tokio::fs::remove_file(runner_work_dir(rid).join(".runner")).await;
                let _ = self
                    .sdk
                    .storage_delete(json!({ "record_id": format!("cleanup:{rid}") }))
                    .await;
                let _ = self
                    .sdk
                    .log("INFO", &format!("Retried and removed scaled-down runner {rid} from Gitea (id={gid})"), json!({}))
                    .await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fi01_fi02_rejects_malformed_runtime_and_truncated_or_invalid_spec_snapshots() {
        // Missing domains field -> Err (must NOT be interpreted as all providers offline)
        assert!(parse_active_providers_from_runtime(&json!({})).is_err());
        assert!(parse_active_providers_from_runtime(&json!({"domains": "bad"})).is_err());

        // Valid empty array is a legitimate empty runtime
        assert_eq!(parse_active_providers_from_runtime(&json!({"domains": []})).unwrap(), Vec::<String>::new());

        let empty_pools = HashMap::new();
        // Missing records/rows/items -> Err
        assert!(parse_provider_specs("provider_cnb", "CNB", true, &empty_pools, &json!({})).is_err());
        // Truncated snapshot -> Err (cannot delete runners based on incomplete snapshot)
        assert!(parse_provider_specs(
            "provider_cnb",
            "CNB",
            true,
            &empty_pools,
            &json!({"records": [], "has_more": true})
        )
        .is_err());
        // Missing spec_id -> Err
        assert!(parse_provider_specs(
            "provider_cnb",
            "CNB",
            true,
            &empty_pools,
            &json!({"records": [{"data": {"enabled": true}}]})
        )
        .is_err());
        // Legitimate empty spec list (real deletion) -> Ok(empty)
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
}
