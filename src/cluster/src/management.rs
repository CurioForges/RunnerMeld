//! Cluster configuration and logical runner CRUD handlers.
//!
//! Enforces strict persistence-before-memory-commit (R07) and explicit idempotency
//! error/conflict handling (R08).

use crate::reconciler::{
    normalize_arch, normalize_os, parse_runner_index, redacted_config_json, validate_config_update,
    RunnerRecord,
};
use crate::service::{extract_rows, fail, now_iso, ClusterService, OpDedupLookup};
use atelier_sdk::DomainExecutionFailed;
use serde_json::{json, Value};

fn canonical_fingerprint(val: &Value) -> String {
    serde_json::to_string(val).unwrap_or_default()
}

impl ClusterService {
    pub async fn get_config(&self) -> Value {
        let st = self.state.lock().await;
        json!({ "values": redacted_config_json(&st.config) })
    }

    pub async fn set_config(&self, data: Value) -> Result<Value, DomainExecutionFailed> {
        let op_id = data.get("operation_id").and_then(Value::as_str).unwrap_or("").trim().to_string();
        let values = data.get("values").unwrap_or(&data);
        let fp = canonical_fingerprint(values);

        let (result, mode_changed) = {
            let mut st = self.state.lock().await;
            match self.lookup_op_dedup_locked(&mut st, &op_id, "set_config", &fp).await? {
                OpDedupLookup::Hit(cached) => return Ok(cached),
                OpDedupLookup::Conflict => {
                    return Err(fail(
                        "conflict",
                        format!("operation_id '{op_id}' 已被用于不同的操作或参数载荷"),
                        false,
                    ));
                }
                OpDedupLookup::Miss => {}
            }

            let prev_mode = st.config.runner_mode.clone();
            let next_cfg = validate_config_update(&st.config, values)
                .map_err(|e| fail("invalid_request", e, false))?;
            let mode_changed = prev_mode != next_cfg.runner_mode;

            // Persist candidate BEFORE mutating in-memory state (R07).
            self.persist_config_locked(&next_cfg).await?;
            st.config = next_cfg;

            // `global` is already durably persisted and committed to memory; if derived `meta` fails,
            // log and continue rather than falsely claiming `global` was rolled back.
            if let Err(meta_err) = self.persist_meta_locked(&st).await {
                let _ = self
                    .sdk
                    .log(
                        "WARN",
                        &format!("Config persisted, but failed to update cluster_meta: {}", meta_err.0),
                        json!({}),
                    )
                    .await;
            }

            let out = json!({ "updated": true, "values": redacted_config_json(&st.config) });
            self.record_op_dedup_locked(&mut st, &op_id, "set_config", &fp, &out).await?;
            (out, mode_changed)
        };

        if mode_changed {
            self.request_reconcile();
        }
        self.notify_changed("cluster_meta", Some("state")).await;
        Ok(result)
    }

    pub async fn register_runner(&self, data: Value) -> Result<Value, DomainExecutionFailed> {
        let op_id = data.get("operation_id").and_then(Value::as_str).unwrap_or("").trim().to_string();
        let provider_id = data.get("provider_id").and_then(Value::as_str).unwrap_or("").trim().to_string();
        let spec_id = data.get("spec_id").and_then(Value::as_str).unwrap_or("").trim().to_string();
        let explicit_token = data
            .get("registration_token")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string();
        let fp = canonical_fingerprint(&json!({
            "provider_id": provider_id,
            "spec_id": spec_id,
            "labels": data.get("labels"),
            "runners": data.get("runners"),
            "admin_enabled": data.get("admin_enabled"),
        }));

        if !provider_id.starts_with("provider_") || spec_id.is_empty() {
            return Err(fail("invalid_request", "必须指定合法的 provider_id 与 spec_id", false));
        }

        // Verify target spec exists in authoritative store_provider_<id>
        let spec_check = self
            .sdk
            .storage_query(json!({ "domain": provider_id, "record_id": format!("spec:{spec_id}"), "limit": 1 }))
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
            match self.lookup_op_dedup_locked(&mut st, &op_id, "register_runner", &fp).await? {
                OpDedupLookup::Hit(cached) => return Ok(cached),
                OpDedupLookup::Conflict => {
                    return Err(fail(
                        "conflict",
                        format!("operation_id '{op_id}' 已被用于不同的操作或参数载荷"),
                        false,
                    ));
                }
                OpDedupLookup::Miss => {}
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
                self.persist_runner_strict(&rec).await?;
                ids.push(rec.runner_id.clone());
                st.runners.insert(rec.runner_id.clone(), rec);
            }

            let out = json!({ "registered": true, "runner_ids": ids });
            self.record_op_dedup_locked(&mut st, &op_id, "register_runner", &fp, &out).await?;
            ids
        };

        self.request_reconcile();
        self.notify_changed("runner", None).await;
        Ok(json!({ "registered": true, "runner_ids": created_ids }))
    }

    pub async fn update_runner(&self, data: Value) -> Result<Value, DomainExecutionFailed> {
        let rid = data.get("runner_id").and_then(Value::as_str).unwrap_or("").trim().to_string();
        if rid.is_empty() {
            return Err(fail("invalid_request", "update_runner 必须提供 runner_id", false));
        }
        if data.get("provider_id").is_some() || data.get("spec_id").is_some() {
            return Err(fail("invalid_request", "逻辑 Runner 的 (provider_id, spec_id) 静态绑定不可更改", false));
        }

        let updated = {
            let mut st = self.state.lock().await;
            // Construct and validate a candidate copy; NEVER mutate `st.runners` before persistence succeeds (R07).
            let mut candidate = st
                .runners
                .get(&rid)
                .cloned()
                .ok_or_else(|| fail("not_found", format!("未找到逻辑 Runner '{rid}'"), false))?;

            if let Some(name) = data.get("display_name").and_then(Value::as_str).map(str::trim) {
                if !name.is_empty() {
                    candidate.display_name = name.to_string();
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
                candidate.labels = labels;
            }
            if let Some(t) = data.get("acquire_timeout_seconds").and_then(Value::as_u64) {
                candidate.acquire_timeout_seconds = t;
            }
            if let Some(t) = data.get("max_exec_seconds").and_then(Value::as_u64) {
                candidate.max_exec_seconds = t;
            }
            candidate.updated_at = now_iso();

            self.persist_runner_strict(&candidate).await?;
            st.runners.insert(rid.clone(), candidate.clone());
            candidate
        };

        self.notify_changed("runner", Some(&format!("runner:{rid}"))).await;
        Ok(json!({ "updated": true, "runner": updated }))
    }

    pub async fn remove_runner(&self, data: Value) -> Result<Value, DomainExecutionFailed> {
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
            self.delete_runner_record_strict(&rid).await?;
            st.runners.remove(&rid);
        }

        self.notify_changed("runner", Some(&format!("runner:{rid}"))).await;
        Ok(json!({ "removed": true, "runner_id": rid }))
    }

    /// Updates `admin_enabled` using candidate-first per-record commit semantics (R07):
    /// each record is persisted BEFORE updating in-memory state. If a mid-batch write fails,
    /// already-persisted records stay committed in memory, reconcile is triggered, and the
    /// error payload explicitly reports `committed_runner_ids` and `failed_runner_id`.
    pub async fn set_runner_enabled(&self, data: Value) -> Result<Value, DomainExecutionFailed> {
        let Some(enabled) = data.get("enabled").and_then(Value::as_bool) else {
            return Err(fail("invalid_request", "enabled 必须为布尔值", false));
        };
        let rid_opt = data.get("runner_id").and_then(Value::as_str).map(str::trim).filter(|s| !s.is_empty());
        let pid_opt = data.get("provider_id").and_then(Value::as_str).map(str::trim).filter(|s| !s.is_empty());
        let sid_opt = data.get("spec_id").and_then(Value::as_str).map(str::trim).filter(|s| !s.is_empty());

        if rid_opt.is_none() && pid_opt.is_none() {
            return Err(fail("invalid_request", "必须指定 runner_id 或 provider_id", false));
        }

        let (committed, partial_err) = {
            let mut st = self.state.lock().await;
            let now = now_iso();
            let mut candidates: Vec<RunnerRecord> = st
                .runners
                .values()
                .filter(|rec| {
                    if let Some(rid) = rid_opt {
                        rec.runner_id == rid
                    } else {
                        let pid_match = pid_opt.map(|p| rec.provider_id == p).unwrap_or(true);
                        let sid_match = sid_opt.map(|s| rec.spec_id == s).unwrap_or(true);
                        pid_match && sid_match
                    }
                })
                .cloned()
                .map(|mut rec| {
                    rec.admin_enabled = enabled;
                    rec.updated_at = now.clone();
                    rec
                })
                .collect();
            candidates.sort_by(|a, b| a.runner_id.cmp(&b.runner_id));
            if candidates.is_empty() {
                return Err(fail("not_found", "未找到匹配的逻辑 Runner", false));
            }

            let mut committed = Vec::new();
            let mut partial_err: Option<(String, String)> = None;
            for candidate in candidates {
                match self.persist_runner_strict(&candidate).await {
                    Ok(()) => {
                        let rid = candidate.runner_id.clone();
                        st.runners.insert(rid.clone(), candidate);
                        committed.push(rid);
                    }
                    Err(err) => {
                        let msg = err.0["error"]["message"]
                            .as_str()
                            .unwrap_or("storage_error")
                            .to_string();
                        partial_err = Some((candidate.runner_id, msg));
                        break;
                    }
                }
            }
            (committed, partial_err)
        };

        if !committed.is_empty() {
            self.request_reconcile();
            self.notify_changed("runner", None).await;
        }

        if let Some((failed_rid, msg)) = partial_err {
            return Err(DomainExecutionFailed(json!({
                "error": {
                    "code": "storage_error",
                    "message": format!("更新逻辑 Runner '{failed_rid}' 失败: {msg}"),
                    "retryable": true,
                    "details": {
                        "committed_runner_ids": committed,
                        "failed_runner_id": failed_rid,
                    }
                }
            })));
        }

        Ok(json!({ "updated": true, "enabled": enabled, "runner_ids": committed }))
    }
}
