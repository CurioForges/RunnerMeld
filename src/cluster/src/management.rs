//! Cluster configuration, event ingress, and native registration lifecycle.
//!
//! Directly reads and writes authoritative `store_cluster` records under `state_lock`
//! with zero resident in-memory business replicas (eliminates R07 memory/storage drift)
//! and supports `in_progress` idempotency reconciliation for external side effects (R08).

use crate::reconciler::{redacted_config_json, validate_config_update};
use crate::service::{extract_rows_strict, fail, ClusterService, OpDedupLookup};
use atelier_sdk::DomainExecutionFailed;
use hmac::{Hmac, Mac};
use serde_json::{json, Value};
use sha2::Sha256;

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
            if crate::gitea_client::normalize_gitea_url(&current_cfg.gitea_url)
                != crate::gitea_client::normalize_gitea_url(&next_cfg.gitea_url)
            {
                let allocations = self.load_open_allocations().await?;
                let cleanup = self.sdk.storage_query(json!({
                    "category": "allocation", "filter":{"cleanup_pending":true}, "limit": u32::MAX,
                })).await.map_err(|e| fail("storage_error", e.to_string(), true))?;
                let cleanup = extract_rows_strict(&cleanup, "gitea_url transition cleanup guard", true)
                    .map_err(|e| fail("storage_error", e, true))?;
                if !allocations.is_empty() || !cleanup.is_empty()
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
