//! Live provider supply reader and runner reconciliation orchestrator.

use crate::daemon_manager::{cleanup_permanent_runner_identity, runner_work_dir, DaemonManager};
use crate::reconciler::{
    normalize_arch, normalize_os, reconcile_runners, RunnerRecord, SharedPoolSnapshot, SpecSupply,
};
use crate::service::{extract_rows, now_iso, ClusterService};
use atelier_sdk::DomainExecutionFailed;
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};

impl ClusterService {
    /// Read authoritative supply status & shared concurrency pools directly from each active `store_provider_*` table.
    pub async fn read_live_supply(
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
                .storage_query(json!({ "domain": pid, "record_id": "state", "limit": 1 }))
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
                .storage_query(json!({ "domain": pid, "category": "spec", "limit": u32::MAX }))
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

    pub async fn run_reconcile(&self) -> Result<Value, DomainExecutionFailed> {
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

        // Immediately release in-flight compute allocations for runners that hit a provider `hard_limit`.
        for (rid, alloc_id) in &hard_stop_allocations {
            self.force_release_hard_stop_allocation(rid, alloc_id).await;
        }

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
}
