//! Cluster configuration, event ingress, and native registration lifecycle.
//!
//! Directly reads and writes authoritative `store_cluster` records under `state_lock`
//! with zero resident in-memory business replicas (eliminates R07 memory/storage drift)
//! and supports `in_progress` idempotency reconciliation for external side effects (R08).

use crate::daemon_manager::{inspect_local_runner_identity, LocalRunnerIdentity};
use crate::reconciler::{redacted_config_json, validate_config_update, ClusterConfig};
use crate::service::{extract_rows_strict, fail, ClusterService, OpDedupLookup};
use atelier_sdk::DomainExecutionFailed;
use hmac::{Hmac, Mac};
use serde_json::{json, Value};
use sha2::Sha256;

/// Entry-point mode for the unified external Runner registration lifecycle (R11/R12/R13).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ExternalRegistrationMode {
    /// Brand-new auto-derived `to_create`: reuses a verified matching `.runner` (crash recovery
    /// between `register_native` and `persist_runner`), rejects any mismatched `.runner` as
    /// `Conflict`, and proceeds when `.runner` is absent.
    AutoCreate,
    /// Retrying an existing unfinished `to_register` runner: reuses a verified matching `.runner`, rejects any mismatched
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
        if local.matches_target(expected_gitea_url, expected_name) {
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
        ExternalRegistrationMode::AutoCreate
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
    /// Unified external native Runner registration for first attempts and recovery.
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
                        "请在 Cluster 设置中配置默认 Gitea 注册令牌".to_string(),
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
            let next_cfg = validate_config_update(&current_cfg, values)
                .map_err(|e| fail("invalid_request", e, false))?;
            if crate::daemon_manager::normalize_gitea_url(&current_cfg.gitea_url)
                != crate::daemon_manager::normalize_gitea_url(&next_cfg.gitea_url)
            {
                let allocations = self.load_open_allocations().await?;
                let runners = self.load_all_runners().await?;
                let cleanup = self.sdk.storage_query(json!({
                    "category": "pending_cleanup", "limit": u32::MAX,
                })).await.map_err(|e| fail("storage_error", e.to_string(), true))?;
                let cleanup = extract_rows_strict(&cleanup, "gitea_url transition cleanup guard", true)
                    .map_err(|e| fail("storage_error", e, true))?;
                if !allocations.is_empty() || !cleanup.is_empty() || runners.values().any(|r|
                    r.provider_id == "provider_local"
                        && (r.registration_state == "registered"
                            || !current_cfg.gitea_url.trim().is_empty()
                            || crate::daemon_manager::inspect_local_runner_identity(&r.runner_id).is_some()
                        ))
                {
                    return Err(fail("gitea_url_change_blocked",
                        "存在开放分配、本地 Runner 身份或清理义务；必须先证明旧 Gitea 实例已安全退出", false));
                }
            }
            let runtime_changed = current_cfg != next_cfg;

            self.persist_config(&next_cfg).await?;

            // R13/FI-24: Trigger convergence immediately once config is durably committed,
            // BEFORE writing op_dedup completion, so an op_dedup write failure never drops
            // convergence for an already-committed config change.
            if runtime_changed {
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
        // 2. Both registration paths must reject an identity from a different URL.
        assert!(matches!(
            decide_external_registration(true, "r1", "rm-r1", "https://git.a.test", Some(&wrong_url_local), None),
            ExternalRegistrationDecision::Conflict(_)
        ));
        assert!(matches!(
            decide_external_registration(false, "r1", "rm-r1", "https://git.a.test", Some(&wrong_url_local), None),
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
