//! Live provider supply reader and target-state runner convergence orchestrator.
//!
//! Reads authoritative `store_provider_*` and `store_cluster` records directly per pass
//! with zero resident business replicas. Persists remote Gitea cleanup obligations bound
//! to the specific external `gitea_runner_id` BEFORE deleting logical runner records (R06).

use crate::daemon_manager::{read_gitea_runner_numeric_id, runner_work_dir, DaemonManager};
use crate::gitea_client::delete_gitea_runner_if_exists;
use crate::reconciler::{
    normalize_arch, normalize_os, reconcile_runners, RunnerRecord, SharedPoolSnapshot, SpecSupply,
};
use crate::service::{extract_rows_strict, fail, now_iso, ClusterService};
use atelier_sdk::DomainExecutionFailed;
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};

pub struct LiveSupplySnapshot {
    pub active_providers: HashSet<String>,
    pub supply_map: HashMap<(String, String), SpecSupply>,
    pub shared_pools: HashMap<(String, String), SharedPoolSnapshot>,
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

/// Removes local `.runner` file inside `dir` ONLY if its numeric ID still matches `expected_gid`,
/// preventing a delayed cleanup from deleting a newly re-created runner's identity (R06/R12).
/// Propagates non-NotFound I/O errors so callers retain the durable cleanup obligation.
pub(crate) async fn remove_local_runner_identity_in_dir_if_matches(
    dir: &std::path::Path,
    expected_gid: u64,
) -> Result<bool, String> {
    if crate::daemon_manager::read_gitea_runner_numeric_id_in_dir(dir) != Some(expected_gid) {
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
) -> Result<bool, String> {
    remove_local_runner_identity_in_dir_if_matches(&runner_work_dir(runner_id), expected_gid).await
}

pub(crate) fn normalize_gitea_url(url: &str) -> String {
    url.trim().trim_end_matches('/').to_ascii_lowercase()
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
        let (changed_vec, removed_count, hard_stop_allocations, total, online, gitea_url, admin_token_for_cleanup, now) = {
            let _reconcile_guard = self.reconcile_lock.lock().await;
            let snapshot = self.read_live_supply().await?;
            let active_providers = snapshot.active_providers;
            let supply = snapshot.supply_map;
            let shared_pools = snapshot.shared_pools;
            let now = now_iso();

            // Phase 1: Plan auto-creates, scale-downs, and state transitions on a fresh SSOT snapshot
            let (to_create, to_remove, initial_changed, native_mode, runner_bin, gitea_url, default_token) = {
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

            // Phase 2: Register newly derived local runners outside `state_lock`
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

            // Phase 3: Re-read authoritative `store_cluster`, commit creations/deletions/states, sync daemons
            let (changed_vec, removed_count, hard_stop_allocations, total, online, admin_token_for_cleanup) = {
                let _guard = self.state_lock.lock().await;
                let cfg_snap = self.load_config().await?;
                let mut runners = self.load_all_runners().await?;
                let mut changed_ids: HashSet<String> = initial_changed.into_iter().collect();
                let mut removed_count: usize = 0;

                for rec in created_records {
                    if !runners.contains_key(&rec.runner_id) {
                        changed_ids.insert(rec.runner_id.clone());
                        runners.insert(rec.runner_id.clone(), rec);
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
                let hard_stop_allocations = pass2.hard_stop_allocations;

                if native_mode {
                    let runner_list: Vec<_> = runners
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
                    let mut rt = self.runtime.lock().await;
                    for (rid, labels, os, arch, should_run) in runner_list {
                        if let Err(err_msg) = rt
                            .daemons
                            .sync_daemon(&self.sdk, &runner_bin, &rid, &labels, (&os, &arch), should_run, &self.daemon_tx)
                            .await
                        {
                            if let Some(rec) = runners.get_mut(&rid) {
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
                    self.runtime.lock().await.daemons.stop_all().await;
                }

                for rid in &changed_ids {
                    if let Some(rec) = runners.get(rid) {
                        self.persist_runner_strict(rec).await?;
                    }
                }
                let total = runners.len();
                let online = runners
                    .values()
                    .filter(|r| matches!(r.matrix_state.as_str(), "idle" | "busy"))
                    .count();
                let mut changed_vec: Vec<String> = changed_ids.into_iter().collect();
                changed_vec.sort();
                (changed_vec, removed_count, hard_stop_allocations, total, online, admin_tok)
            };
            (
                changed_vec,
                removed_count,
                hard_stop_allocations,
                total,
                online,
                gitea_url,
                admin_token_for_cleanup,
                now,
            )
        };

        // Execute cross-domain hard-limit releases AFTER releasing `reconcile_lock` (R04).
        for (rid, alloc_id) in &hard_stop_allocations {
            self.force_release_hard_stop_allocation(rid, alloc_id).await;
        }

        // Process all durable `pending_cleanup` obligations (both newly scaled-down and crash-recovered; R06).
        self.retry_pending_runner_cleanups(&gitea_url, &admin_token_for_cleanup).await;

        if !changed_vec.is_empty() || removed_count > 0 {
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

    /// Unified permanent runner retirement path used by BOTH auto scale-down and manual
    /// `remove_runner` (R06/R12/R17). Caller MUST hold `self.state_lock`.
    pub async fn retire_and_delete_runner_locked(
        &self,
        gitea_url: &str,
        rid: &str,
        gitea_runner_name: &str,
    ) -> Result<Option<u64>, DomainExecutionFailed> {
        self.runtime.lock().await.daemons.stop_daemon(rid).await;
        let gid = read_gitea_runner_numeric_id(rid);
        if let Some(gid) = gid {
            let norm_url = normalize_gitea_url(gitea_url);
            self.sdk
                .storage_insert(
                    &format!("cleanup:{gid}"),
                    "pending_cleanup",
                    json!({
                        "gitea_runner_id": gid,
                        "runner_id": rid,
                        "gitea_runner_name": gitea_runner_name,
                        "gitea_url": norm_url,
                        "remote_deleted": false,
                        "updated_at": now_iso(),
                    }),
                    true,
                )
                .await
                .map_err(|e| fail("storage_error", format!("持久化清理义务 cleanup:{gid} 失败: {e}"), true))?;
        }
        self.delete_runner_record_strict(rid).await?;
        Ok(gid)
    }

    /// Executes durable `pending_cleanup` obligations bound to specific `(gitea_url, gitea_runner_id)`.
    /// Retains the obligation on missing credentials, URL mismatch, remote failure, or local `.runner`
    /// removal error; serializes local identity verification/deletion under `state_lock` (R12/FI-16/FI-17).
    pub async fn retry_pending_runner_cleanups(&self, gitea_url: &str, admin_token: &str) {
        let Ok(res) = self
            .sdk
            .storage_query(json!({ "category": "pending_cleanup", "limit": u32::MAX }))
            .await
        else {
            return;
        };
        let Ok(rows) = extract_rows_strict(&res, "retry_pending_runner_cleanups", true) else {
            return;
        };
        if rows.is_empty() {
            return;
        }
        let current_url = normalize_gitea_url(gitea_url);
        for mut row in rows {
            let Some(gid) = row.get("gitea_runner_id").and_then(Value::as_u64) else {
                continue;
            };
            let rid = row.get("runner_id").and_then(Value::as_str).unwrap_or("").to_string();
            let expected_url = row
                .get("gitea_url")
                .and_then(Value::as_str)
                .map(normalize_gitea_url)
                .unwrap_or_default();
            let mut remote_deleted = row.get("remote_deleted").and_then(Value::as_bool).unwrap_or(false);

            // Check under `state_lock` whether `runner:{rid}` still owns this exact `gid`
            // (e.g., crash between persisting `cleanup:{gid}` and `storage_delete(runner:{rid})`).
            {
                let _guard = self.state_lock.lock().await;
                let Ok(existing_runners) = self.load_all_runners().await else {
                    return;
                };
                if !rid.is_empty()
                    && existing_runners.contains_key(&rid)
                    && read_gitea_runner_numeric_id(&rid) == Some(gid)
                {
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
                    continue;
                }
                remote_deleted = true;
                if let Some(obj) = row.as_object_mut() {
                    obj.insert("remote_deleted".to_string(), json!(true));
                    obj.insert("updated_at".to_string(), json!(now_iso()));
                }
                let _ = self
                    .sdk
                    .storage_insert(&format!("cleanup:{gid}"), "pending_cleanup", row.clone(), true)
                    .await;
            }

            // Serialize local `.runner` check+delete under `state_lock` so concurrent same-name
            // runner recreation cannot race with delayed cleanup (FI-17).
            if !rid.is_empty() {
                let local_res = {
                    let _guard = self.state_lock.lock().await;
                    remove_local_runner_identity_if_matches(&rid, gid).await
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
                    continue;
                }
            }

            if remote_deleted {
                let _ = self
                    .sdk
                    .storage_delete(json!({ "record_id": format!("cleanup:{gid}") }))
                    .await;
                let _ = self
                    .sdk
                    .log("INFO", &format!("Completed durable Gitea runner cleanup #{gid} ({rid})"), json!({}))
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

    #[tokio::test]
    async fn fi08_local_runner_identity_cleanup_never_deletes_recreated_runner_with_new_gid() {
        let dir = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("target")
            .join("test-tmp")
            .join(format!("runnermeld-fi08-{}", uuid::Uuid::new_v4()));
        tokio::fs::create_dir_all(&dir).await.unwrap();
        let dot_runner = dir.join(".runner");
        // Newly recreated runner has gid = 2002
        tokio::fs::write(&dot_runner, r#"{"id":2002,"name":"rm-recreated"}"#)
            .await
            .unwrap();

        // Delayed cleanup for old gid = 1001 MUST NOT delete the recreated `.runner` file
        assert_eq!(remove_local_runner_identity_in_dir_if_matches(&dir, 1001).await.unwrap(), false);
        assert!(dot_runner.exists());
        assert_eq!(
            crate::daemon_manager::read_gitea_runner_numeric_id_in_dir(&dir),
            Some(2002)
        );

        // Cleanup for matching gid = 2002 deletes it
        assert_eq!(remove_local_runner_identity_in_dir_if_matches(&dir, 2002).await.unwrap(), true);
        assert!(!dot_runner.exists());
        // Idempotent when already removed
        assert_eq!(remove_local_runner_identity_in_dir_if_matches(&dir, 2002).await.unwrap(), false);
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
}
