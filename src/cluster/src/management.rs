//! Cluster configuration and logical runner CRUD handlers.
//!
//! Directly reads and writes authoritative `store_cluster` records under `state_lock`
//! with zero resident in-memory business replicas (eliminates R07 memory/storage drift)
//! and supports `in_progress` idempotency reconciliation for external side effects (R08).

use crate::daemon_manager::{inspect_local_runner_identity, LocalRunnerIdentity};
use crate::reconciler::{
    normalize_arch, normalize_os, parse_runner_index, redacted_config_json, validate_config_update,
    ClusterConfig, RunnerRecord,
};
use crate::service::{extract_rows_strict, fail, now_iso, ClusterService, OpDedupLookup};
use atelier_sdk::DomainExecutionFailed;
use hmac::{Hmac, Mac};
use serde_json::{json, Value};
use sha2::Sha256;

/// Entry-point mode for the unified external Runner registration lifecycle (R11/R12/R13).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ExternalRegistrationMode {
    /// Brand-new manual `register_runner` (`op_dedup` miss): rejects any existing `.runner`
    /// as `Conflict`, proceeds directly when `.runner` is absent.
    ManualFresh,
    /// Brand-new auto-derived `to_create`: reuses a verified matching `.runner` (crash recovery
    /// between `register_native` and `persist_runner`), rejects any mismatched `.runner` as
    /// `Conflict`, and proceeds when `.runner` is absent.
    AutoCreate,
    /// Resuming an interrupted manual `in_progress` op OR retrying an existing unfinished
    /// `to_register` runner: reuses a verified matching `.runner`, rejects any mismatched
    /// `.runner` as `Conflict`, and when `.runner` is absent MUST positively confirm remote
    /// absence via Gitea API (`ConfirmedAbsent` / `Conflict` / `Indeterminate`).
    ResumeOrRetry,
}

/// Explicit external registration decision shared by all Cluster registration entry points (R11).
/// Strictly separates `ConfirmedLocalMatch`, `ConfirmedAbsent`, `Conflict`, and `Indeterminate`
/// so an unknown external state is NEVER treated as "absent" to blindly re-register.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ExternalRegistrationDecision {
    ConfirmedLocalMatch,
    ConfirmedAbsent,
    Conflict(String),
    Indeterminate(String),
}

/// Outcome of the unified external native Runner registration lifecycle.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ExternalRegistrationOutcome {
    Registered,
    CleanupPending(String),
    MissingToken(String),
    Conflict(String),
    Indeterminate(String),
    RegisterFailed(String),
}

pub(crate) fn decide_external_registration_with_mode(
    mode: ExternalRegistrationMode,
    runner_id: &str,
    expected_name: &str,
    expected_gitea_url: &str,
    local_identity: Option<&LocalRunnerIdentity>,
    remote_lookup: Option<Result<&[String], &str>>,
) -> ExternalRegistrationDecision {
    if let Some(local) = local_identity {
        let allow_reuse = matches!(
            mode,
            ExternalRegistrationMode::AutoCreate | ExternalRegistrationMode::ResumeOrRetry
        );
        if allow_reuse && local.matches_target(expected_gitea_url, expected_name) {
            return ExternalRegistrationDecision::ConfirmedLocalMatch;
        }
        return ExternalRegistrationDecision::Conflict(format!(
            "注册 '{runner_id}' 时发现已存在本地 .runner 身份 (id={}, name='{}', address='{}')，与当前操作目标不匹配或非可确认复用状态，拒绝盲目覆盖",
            local.id, local.name, local.address
        ));
    }

    if !matches!(mode, ExternalRegistrationMode::ResumeOrRetry) {
        return ExternalRegistrationDecision::ConfirmedAbsent;
    }

    // Resuming an `in_progress` operation or retrying an unfinished local registration without a
    // local `.runner` file: we MUST positively confirm remote absence before `register_native`.
    match remote_lookup {
        None => ExternalRegistrationDecision::Indeterminate(format!(
            "恢复未决注册 '{runner_id}' 时缺少本地 .runner 且未配置 Gitea 管理凭据，无法确认远端是否已注册，拒绝盲目重复注册"
        )),
        Some(Err(err)) => ExternalRegistrationDecision::Indeterminate(format!(
            "恢复未决注册 '{runner_id}' 时远端 Gitea 查询失败 ({err})，无法确认外部注册状态，拒绝盲目重复注册"
        )),
        Some(Ok(remote_names)) => {
            if remote_names.iter().any(|name| name == expected_name) {
                ExternalRegistrationDecision::Conflict(format!(
                    "恢复未决注册 '{runner_id}' 时远端 Gitea 已存在同名运行器 '{expected_name}' 但本地缺少 .runner，无法确认归属，拒绝覆盖或重复注册"
                ))
            } else {
                ExternalRegistrationDecision::ConfirmedAbsent
            }
        }
    }
}

#[cfg(test)]
pub(crate) fn decide_external_registration(
    resuming_in_progress: bool,
    runner_id: &str,
    expected_name: &str,
    expected_gitea_url: &str,
    local_identity: Option<&LocalRunnerIdentity>,
    remote_lookup: Option<Result<&[String], &str>>,
) -> ExternalRegistrationDecision {
    let mode = if resuming_in_progress {
        ExternalRegistrationMode::ResumeOrRetry
    } else {
        ExternalRegistrationMode::ManualFresh
    };
    decide_external_registration_with_mode(
        mode,
        runner_id,
        expected_name,
        expected_gitea_url,
        local_identity,
        remote_lookup,
    )
}

fn canonical_fingerprint(val: &Value) -> String {
    serde_json::to_string(val).unwrap_or_default()
}

type HmacSha256 = Hmac<Sha256>;

#[cfg(test)]
pub(crate) fn hmac_sha256_hex(secret: &[u8], body: &[u8]) -> String {
    let mut mac = HmacSha256::new_from_slice(secret).expect("HMAC accepts any key size");
    mac.update(body);
    hex::encode(mac.finalize().into_bytes())
}

/// Verify Gitea `X-Gitea-Signature` (HMAC-SHA256) using RustCrypto `hmac` + `sha2`
/// (constant-time comparison via `Mac::verify_slice`).
pub(crate) fn verify_gitea_webhook_signature(secret: &str, raw_body: &[u8], signature: &str) -> bool {
    let provided_hex = signature
        .trim()
        .strip_prefix("sha256=")
        .unwrap_or(signature.trim());
    let Ok(provided_bytes) = hex::decode(provided_hex) else {
        return false;
    };
    let Ok(mut mac) = HmacSha256::new_from_slice(secret.as_bytes()) else {
        return false;
    };
    mac.update(raw_body);
    mac.verify_slice(&provided_bytes).is_ok()
}

impl ClusterService {
    /// Single unified external native Runner registration lifecycle shared by ALL registration
    /// entry points: manual `register_runner`, auto `to_create`, and auto `to_register`.
    ///
    /// Caller MUST hold `self.state_lock`, enforcing identical concurrency serialization,
    /// `pending_cleanup` lifecycle mutex, full local `.runner` identity validation, and R11
    /// three-state remote recovery across every registration path.
    pub(crate) async fn ensure_external_runner_registered_locked(
        &self,
        mode: ExternalRegistrationMode,
        cfg: &ClusterConfig,
        registration_token: &str,
        runner_id: &str,
        gitea_runner_name: &str,
        labels: &[String],
    ) -> Result<ExternalRegistrationOutcome, DomainExecutionFailed> {
        let pending_cleanup_rids = self.load_pending_cleanup_runner_ids().await?;
        if pending_cleanup_rids.contains(runner_id) {
            return Ok(ExternalRegistrationOutcome::CleanupPending(format!(
                "逻辑 Runner '{runner_id}' 存在未完成的远端/本地清理义务，拒绝在清理完成前注册或复用"
            )));
        }

        let local_identity = inspect_local_runner_identity(runner_id);
        let remote_names_storage: Option<Result<Vec<String>, String>> =
            if matches!(mode, ExternalRegistrationMode::ResumeOrRetry) && local_identity.is_none() {
                if cfg.gitea_url.trim().is_empty() || cfg.admin_api_token.trim().is_empty() {
                    None
                } else {
                    Some(
                        crate::gitea_client::list_gitea_runners(&cfg.gitea_url, &cfg.admin_api_token)
                            .await
                            .map(|list| list.into_iter().map(|r| r.name).collect()),
                    )
                }
            } else {
                None
            };
        let remote_ref = remote_names_storage.as_ref().map(|res| match res {
            Ok(names) => Ok(names.as_slice()),
            Err(err) => Err(err.as_str()),
        });

        match decide_external_registration_with_mode(
            mode,
            runner_id,
            gitea_runner_name,
            &cfg.gitea_url,
            local_identity.as_ref(),
            remote_ref,
        ) {
            ExternalRegistrationDecision::ConfirmedLocalMatch => Ok(ExternalRegistrationOutcome::Registered),
            ExternalRegistrationDecision::Conflict(msg) => Ok(ExternalRegistrationOutcome::Conflict(msg)),
            ExternalRegistrationDecision::Indeterminate(msg) => Ok(ExternalRegistrationOutcome::Indeterminate(msg)),
            ExternalRegistrationDecision::ConfirmedAbsent => {
                if registration_token.trim().is_empty() {
                    return Ok(ExternalRegistrationOutcome::MissingToken(
                        "请在 Cluster 设置中配置默认 Gitea 注册令牌，或在注册请求中提供注册令牌".to_string(),
                    ));
                }
                let rt = self.runtime.lock().await;
                match rt
                    .daemons
                    .register_native(
                        &self.sdk,
                        &cfg.runner_binary,
                        &cfg.gitea_url,
                        runner_id,
                        gitea_runner_name,
                        labels,
                        registration_token,
                    )
                    .await
                {
                    Ok(()) => Ok(ExternalRegistrationOutcome::Registered),
                    Err(err) => Ok(ExternalRegistrationOutcome::RegisterFailed(err)),
                }
            }
        }
    }

    /// Event-driven Gitea System Webhook ingress (A01).
    ///
    /// Strictly acts ONLY as a convergence wake-up trigger: verifies HMAC-SHA256 signature
    /// against `cfg.webhook_secret`, checks subscribed Actions events (`workflow_job`,
    /// `workflow_run`), calls `request_reconcile()`, and returns immediately.
    /// Never persists webhook payloads and never creates/releases resources inline.
    pub async fn handle_gitea_webhook(&self, data: Value) -> Result<Value, DomainExecutionFailed> {
        let event = data
            .get("event")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
        let delivery_id = data
            .get("delivery_id")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string();
        let signature = data
            .get("signature")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim();
        let raw_body = data.get("raw_body").and_then(Value::as_str).unwrap_or("");

        let cfg = self.load_config().await?;
        let secret = cfg.webhook_secret.trim();
        if secret.is_empty() {
            return Err(fail(
                "unauthorized",
                "Cluster 尚未配置 webhook_secret，拒绝未验签的 Gitea Webhook 回调",
                false,
            ));
        }
        if !verify_gitea_webhook_signature(secret, raw_body.as_bytes(), signature) {
            return Err(fail(
                "unauthorized",
                "Gitea Webhook X-Gitea-Signature HMAC-SHA256 签名校验失败",
                false,
            ));
        }
        if !matches!(event.as_str(), "workflow_job" | "workflow_run") {
            return Ok(json!({
                "accepted": false,
                "ignored": true,
                "event": event,
                "delivery_id": delivery_id,
            }));
        }

        self.request_reconcile();
        let _ = self
            .sdk
            .log(
                "INFO",
                &format!("Accepted Gitea System Webhook event='{event}' delivery='{delivery_id}'; queued reconcile"),
                json!({}),
            )
            .await;

        Ok(json!({
            "accepted": true,
            "ignored": false,
            "event": event,
            "delivery_id": delivery_id,
        }))
    }

    pub async fn get_config(&self) -> Result<Value, DomainExecutionFailed> {
        let cfg = self.load_config().await?;
        Ok(json!({ "values": redacted_config_json(&cfg) }))
    }

    pub async fn set_config(&self, data: Value) -> Result<Value, DomainExecutionFailed> {
        let op_id = data.get("operation_id").and_then(Value::as_str).unwrap_or("").trim().to_string();
        let values = data.get("values").unwrap_or(&data);
        let fp = canonical_fingerprint(values);

        let result = {
            let _guard = self.state_lock.lock().await;
            match self.lookup_op_dedup(&op_id, "set_config", &fp).await? {
                OpDedupLookup::Hit(cached) => return Ok(cached),
                OpDedupLookup::Conflict => {
                    return Err(fail(
                        "conflict",
                        format!("operation_id '{op_id}' 已被用于不同的操作或参数载荷"),
                        false,
                    ));
                }
                OpDedupLookup::Miss | OpDedupLookup::InProgress => {}
            }

            let current_cfg = self.load_config().await?;
            let prev_mode = current_cfg.runner_mode.clone();
            let next_cfg = validate_config_update(&current_cfg, values)
                .map_err(|e| fail("invalid_request", e, false))?;
            let mode_changed = prev_mode != next_cfg.runner_mode;

            self.persist_config(&next_cfg).await?;

            // R13/FI-24: Trigger convergence immediately once config is durably committed,
            // BEFORE writing op_dedup completion, so an op_dedup write failure never drops
            // convergence for an already-committed config change.
            if mode_changed {
                self.request_reconcile();
            }

            if let Err(meta_err) = self.persist_meta(&next_cfg).await {
                let _ = self
                    .sdk
                    .log(
                        "WARN",
                        &format!("Config persisted, but failed to update cluster_meta: {}", meta_err.0),
                        json!({}),
                    )
                    .await;
            }

            let out = json!({ "updated": true, "values": redacted_config_json(&next_cfg) });
            self.record_op_completed(&op_id, "set_config", &fp, &out).await?;
            out
        };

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
        let spec_rows = extract_rows_strict(&spec_check, &format!("register_runner spec check({provider_id}/{spec_id})"), false)
            .map_err(|e| fail("storage_error", e, true))?;
        if spec_rows.is_empty() {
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
            let _guard = self.state_lock.lock().await;
            let resuming_in_progress = match self.lookup_op_dedup(&op_id, "register_runner", &fp).await? {
                OpDedupLookup::Hit(cached) => return Ok(cached),
                OpDedupLookup::Conflict => {
                    return Err(fail(
                        "conflict",
                        format!("operation_id '{op_id}' 已被用于不同的操作或参数载荷"),
                        false,
                    ));
                }
                OpDedupLookup::InProgress => true,
                OpDedupLookup::Miss => false,
            };

            let cfg = self.load_config().await?;
            let existing_runners = self.load_all_runners().await?;

            let acquire_timeout = data
                .get("acquire_timeout_seconds")
                .and_then(Value::as_u64)
                .unwrap_or(cfg.default_acquire_timeout_seconds);
            let max_exec = data
                .get("max_exec_seconds")
                .and_then(Value::as_u64)
                .unwrap_or(cfg.default_max_exec_seconds);

            let mut to_insert = Vec::new();
            let mut all_requested_ids = Vec::new();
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
                all_requested_ids.push(rid.clone());
                if existing_runners.contains_key(&rid) {
                    if resuming_in_progress {
                        // Already persisted during an earlier interrupted attempt of the same operation_id:
                        // converge without repeating external registration side effects (R08).
                        continue;
                    }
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

            let native_mode = cfg.runner_mode == "native";
            let effective_token = if !explicit_token.is_empty() {
                explicit_token.clone()
            } else {
                cfg.default_registration_token.clone()
            };
            if native_mode && !resuming_in_progress && effective_token.is_empty() {
                return Err(fail(
                    "invalid_request",
                    "native 模式需要提供 Gitea Runner 注册令牌（可在注册弹窗填写，或在 cluster 设置中配置默认注册令牌）",
                    false,
                ));
            }

            // Write `in_progress` marker BEFORE external registration side effects (R08).
            if !resuming_in_progress {
                self.mark_op_in_progress(
                    &op_id,
                    "register_runner",
                    &fp,
                    &json!({ "runner_ids": all_requested_ids }),
                )
                .await?;
            }

            let reg_mode = if resuming_in_progress {
                ExternalRegistrationMode::ResumeOrRetry
            } else {
                ExternalRegistrationMode::ManualFresh
            };

            for rec in to_insert {
                if native_mode {
                    match self
                        .ensure_external_runner_registered_locked(
                            reg_mode,
                            &cfg,
                            &effective_token,
                            &rec.runner_id,
                            &rec.gitea_runner_name,
                            &rec.labels,
                        )
                        .await?
                    {
                        ExternalRegistrationOutcome::Registered => {}
                        ExternalRegistrationOutcome::CleanupPending(msg) => {
                            return Err(fail("cleanup_pending", msg, true));
                        }
                        ExternalRegistrationOutcome::MissingToken(msg) => {
                            return Err(fail("invalid_request", msg, false));
                        }
                        ExternalRegistrationOutcome::Conflict(msg) => {
                            return Err(fail("conflict", msg, false));
                        }
                        ExternalRegistrationOutcome::Indeterminate(msg) => {
                            return Err(fail("uncertain_external_state", msg, true));
                        }
                        ExternalRegistrationOutcome::RegisterFailed(msg) => {
                            return Err(fail("provider_error", msg, false));
                        }
                    }
                }
                self.persist_runner_strict(&rec).await?;
            }

            let out = json!({ "registered": true, "runner_ids": all_requested_ids });
            self.record_op_completed(&op_id, "register_runner", &fp, &out).await?;
            all_requested_ids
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
            let _guard = self.state_lock.lock().await;
            let mut candidate = self
                .load_runner(&rid)
                .await?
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

        let cleanup_cfg = {
            let _guard = self.state_lock.lock().await;
            let cfg = self.load_config().await?;
            let rec = self
                .load_runner(&rid)
                .await?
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
            // R17: Reuse the exact same durable external cleanup obligation path as auto scale-down.
            self.retire_and_delete_runner_locked(&cfg.gitea_url, &rid, &rec.gitea_runner_name)
                .await?;
            (cfg.gitea_url, cfg.admin_api_token)
        };

        self.retry_pending_runner_cleanups(&cleanup_cfg.0, &cleanup_cfg.1).await;
        self.notify_changed("runner", Some(&format!("runner:{rid}"))).await;
        Ok(json!({ "removed": true, "runner_id": rid }))
    }

    /// Updates `admin_enabled` directly against `store_cluster` with explicit per-record commit semantics.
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
            let _guard = self.state_lock.lock().await;
            let all = self.load_all_runners().await?;
            let now = now_iso();
            let mut candidates: Vec<RunnerRecord> = all
                .into_values()
                .filter(|rec| {
                    if let Some(rid) = rid_opt {
                        rec.runner_id == rid
                    } else {
                        let pid_match = pid_opt.map(|p| rec.provider_id == p).unwrap_or(true);
                        let sid_match = sid_opt.map(|s| rec.spec_id == s).unwrap_or(true);
                        pid_match && sid_match
                    }
                })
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
                        committed.push(candidate.runner_id);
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn r11_external_registration_three_state_matrix() {
        let valid_local = LocalRunnerIdentity {
            id: 42,
            name: "rm-r1".into(),
            address: "https://git.a.test/".into(),
        };
        let wrong_url_local = LocalRunnerIdentity {
            id: 42,
            name: "rm-r1".into(),
            address: "https://git.other.test".into(),
        };

        // 1. Resuming with matching local .runner -> reuse without re-registering
        assert_eq!(
            decide_external_registration(true, "r1", "rm-r1", "https://git.a.test", Some(&valid_local), None),
            ExternalRegistrationDecision::ConfirmedLocalMatch
        );
        // 2. Mismatched local .runner (different URL or non-resuming existing file) -> Conflict
        assert!(matches!(
            decide_external_registration(true, "r1", "rm-r1", "https://git.a.test", Some(&wrong_url_local), None),
            ExternalRegistrationDecision::Conflict(_)
        ));
        assert!(matches!(
            decide_external_registration(false, "r1", "rm-r1", "https://git.a.test", Some(&valid_local), None),
            ExternalRegistrationDecision::Conflict(_)
        ));
        // 3. Resuming without local .runner + missing admin credentials -> Indeterminate (NEVER register!)
        assert!(matches!(
            decide_external_registration(true, "r1", "rm-r1", "https://git.a.test", None, None),
            ExternalRegistrationDecision::Indeterminate(_)
        ));
        // 4. Resuming without local .runner + remote lookup failed -> Indeterminate (NEVER register!)
        assert!(matches!(
            decide_external_registration(true, "r1", "rm-r1", "https://git.a.test", None, Some(Err("timeout"))),
            ExternalRegistrationDecision::Indeterminate(_)
        ));
        // 5. Resuming without local .runner + remote already has same name -> Conflict
        let existing_remote = vec!["rm-r1".to_string()];
        assert!(matches!(
            decide_external_registration(true, "r1", "rm-r1", "https://git.a.test", None, Some(Ok(&existing_remote))),
            ExternalRegistrationDecision::Conflict(_)
        ));
        // 6. Resuming without local .runner + remote confirmed absent -> ConfirmedAbsent (allowed to register)
        let other_remote = vec!["rm-other".to_string()];
        assert_eq!(
            decide_external_registration(true, "r1", "rm-r1", "https://git.a.test", None, Some(Ok(&other_remote))),
            ExternalRegistrationDecision::ConfirmedAbsent
        );

        // 7. AutoCreate mode: reuses verified matching local .runner, rejects mismatched .runner as Conflict,
        //    and proceeds when .runner is absent.
        assert_eq!(
            decide_external_registration_with_mode(
                ExternalRegistrationMode::AutoCreate,
                "r1",
                "rm-r1",
                "https://git.a.test",
                Some(&valid_local),
                None
            ),
            ExternalRegistrationDecision::ConfirmedLocalMatch
        );
        assert!(matches!(
            decide_external_registration_with_mode(
                ExternalRegistrationMode::AutoCreate,
                "r1",
                "rm-r1",
                "https://git.a.test",
                Some(&wrong_url_local),
                None
            ),
            ExternalRegistrationDecision::Conflict(_)
        ));
        assert_eq!(
            decide_external_registration_with_mode(
                ExternalRegistrationMode::AutoCreate,
                "r1",
                "rm-r1",
                "https://git.a.test",
                None,
                None
            ),
            ExternalRegistrationDecision::ConfirmedAbsent
        );
    }

    #[test]
    fn a01_gitea_webhook_hmac_sha256_verification() {
        // RFC 4231 Test Case 2: Key = "Jefe", Data = "what do ya want for nothing?"
        assert_eq!(
            hmac_sha256_hex(b"Jefe", b"what do ya want for nothing?"),
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
        );
        let sig = hmac_sha256_hex(b"my-secret", br#"{"action":"queued"}"#);
        assert!(verify_gitea_webhook_signature("my-secret", br#"{"action":"queued"}"#, &sig));
        assert!(verify_gitea_webhook_signature("my-secret", br#"{"action":"queued"}"#, &format!("sha256={sig}")));
        assert!(!verify_gitea_webhook_signature("wrong-secret", br#"{"action":"queued"}"#, &sig));
        assert!(!verify_gitea_webhook_signature("my-secret", br#"{"action":"completed"}"#, &sig));
    }
}
