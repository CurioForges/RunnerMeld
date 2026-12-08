//! Cluster configuration, event ingress, and native registration lifecycle.
//!
//! Directly reads and writes authoritative `store_cluster` records under `state_lock`
//! with zero resident in-memory business replicas (eliminates R07 memory/storage drift)
//! and supports `in_progress` idempotency reconciliation for external side effects (R08).

use crate::gitea_client::{
    create_system_hook, instance_registration_token, list_system_hooks,
    normalize_gitea_url, supports_automatic_setup, SystemHook, HOOK_EVENTS,
};
use crate::reconciler::{redacted_config_json, validate_config_update, ClusterConfig, ManagedHook};
use crate::service::{extract_rows_strict, fail, ClusterService, OpDedupLookup};
use atelier_sdk::DomainExecutionFailed;
use hmac::{Hmac, Mac};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

fn canonical_fingerprint(val: &Value) -> String {
    hex::encode(Sha256::digest(val.to_string().as_bytes()))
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

fn loopback_url(raw: &str) -> bool {
    let Ok(url) = url::Url::parse(raw) else { return false; };
    match url.host() {
        Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
        Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
        Some(url::Host::Domain(name)) => name.trim_end_matches('.').eq_ignore_ascii_case("localhost"),
        None => false,
    }
}

fn hook_callback(base: &str, owner: &str) -> Result<String, &'static str> {
    let mut url = url::Url::parse(base).map_err(|_| "gitea_hook_callback_invalid")?;
    url.query_pairs_mut().append_pair("rm_hook", owner);
    Ok(url.to_string())
}

fn matching_hook(hook: &SystemHook, callback: &str) -> bool {
    hook.id > 0 && hook.kind == "gitea" && hook.active
        && hook.events.len() == HOOK_EVENTS.len()
        && HOOK_EVENTS.iter().all(|e| hook.events.iter().any(|got| got == e))
        && hook.config.get("content_type").is_some_and(|content| content == "json")
        && hook.config.get("url").is_some_and(|url| url == callback)
}

fn select_managed_hook(hooks: &[SystemHook], callback: &str, id: Option<u64>) -> Result<u64, &'static str> {
    let matching: Vec<_> = hooks.iter().filter(|hook| matching_hook(hook, callback)).collect();
    match matching.as_slice() {
        [one] if id.is_none_or(|expected| expected == one.id) => Ok(one.id),
        _ if id.is_some() => Err("gitea_managed_hook_missing_or_changed"),
        _ => Err("gitea_hook_creation_unconfirmed"),
    }
}

fn callback_already_used(hooks: &[SystemHook], base: &str) -> bool {
    hooks.iter().filter_map(|hook| hook.config.get("url"))
        .filter_map(|raw| url::Url::parse(raw).ok()).any(|mut url| {
            url.set_query(None);
            url.set_fragment(None);
            url.as_str() == base
        })
}

impl ClusterService {
    /// Caller serializes configuration writes with state_lock. The exact
    /// marked callback and HMAC key are durable before the sole create attempt.
    async fn provision_gitea_setup(
        &self, cfg: &mut ClusterConfig,
    ) -> Result<Result<(), &'static str>, DomainExecutionFailed> {
        if cfg.webhook_callback_url.is_empty() { return Ok(Ok(())); }
        if cfg.admin_api_token.trim().is_empty() { return Ok(Err("gitea_setup_admin_token_missing")); }

        let base = normalize_gitea_url(&cfg.gitea_url);
        if loopback_url(&cfg.webhook_callback_url) && !loopback_url(&base) {
            return Ok(Err("gitea_callback_loopback_not_reachable"));
        }
        if let Err(e) = supports_automatic_setup(&base, &cfg.admin_api_token).await {
            return Ok(Err(e));
        }
        if cfg.default_registration_token.is_empty() {
            match instance_registration_token(&base, &cfg.admin_api_token).await {
                Ok(token) => {
                    cfg.default_registration_token = token;
                    cfg.allow_instance_token_lookup = true;
                    self.persist_config(cfg).await?;
                }
                Err(e) => return Ok(Err(e)),
            }
        } else {
            // Initial setup is explicit (callback entered); verify the existing
            // credential before enabling the existing instance-token gate.
            if !cfg.allow_instance_token_lookup {
                if let Err(e) = crate::gitea_client::verify_instance_registration_token(
                    &base, &cfg.admin_api_token, &cfg.default_registration_token).await {
                    return Ok(Err(e));
                }
                cfg.allow_instance_token_lookup = true;
                self.persist_config(cfg).await?;
            }
        }

        // An existing manual key is not evidence that a system hook is ours.
        if cfg.managed_hook.is_none() && !cfg.webhook_secret.is_empty() {
            return Ok(Err("gitea_manual_webhook_preserved"));
        }
        let hooks = match list_system_hooks(&base, &cfg.admin_api_token).await {
            Ok(rows) => rows,
            Err(e) => return Ok(Err(e)),
        };
        let result = if let Some(owned) = &cfg.managed_hook {
            let callback = match hook_callback(&cfg.webhook_callback_url, &owned.owner) {
                Ok(url) => url,
                Err(e) => return Ok(Err(e)),
            };
            // Finding none is not proof a previous create failed; retry reads
            // on save/restart, never reissue POST after an unknown outcome.
            select_managed_hook(&hooks, &callback, owned.id)
        } else {
            if callback_already_used(&hooks, &cfg.webhook_callback_url) {
                return Ok(Err("gitea_callback_already_in_use"));
            }
            let mut secret = [0u8; 32];
            if getrandom::fill(&mut secret).is_err() { return Ok(Err("gitea_hook_key_generation_failed")); }
            let owner = uuid::Uuid::new_v4().to_string();
            let callback = match hook_callback(&cfg.webhook_callback_url, &owner) {
                Ok(url) => url,
                Err(e) => return Ok(Err(e)),
            };
            cfg.webhook_secret = hex::encode(secret);
            cfg.managed_hook = Some(ManagedHook { owner, id: None, verified: false });
            self.persist_config(cfg).await?;
            match create_system_hook(&base, &cfg.admin_api_token, &callback, &cfg.webhook_secret).await {
                Ok(hook) if matching_hook(&hook, &callback) => Ok(hook.id),
                Ok(_) => Err("gitea_hook_creation_unconfirmed"),
                Err(e @ ("gitea_setup_admin_permission" | "gitea_setup_api_unavailable")) => {
                    // An explicit rejection is not an unknown receipt. Allow a
                    // later save with corrected permissions or endpoint scope.
                    cfg.managed_hook = None;
                    cfg.webhook_secret.clear();
                    Err(e)
                }
                Err(e) => Err(e),
            }
        };
        if let Ok(id) = result {
            if let Some(hook) = &mut cfg.managed_hook {
                hook.id = Some(id);
            }
        } else if let Some(hook) = &mut cfg.managed_hook {
            hook.verified = false;
        }
        Ok(result.map(|_| ()))
    }

    pub(crate) async fn resume_gitea_setup(&self) -> Result<(), DomainExecutionFailed> {
        let _guard = self.state_lock.lock().await;
        let mut cfg = self.load_config().await?;
        if cfg.webhook_callback_url.is_empty() { return Ok(()); }
        cfg.gitea_setup_error = self.provision_gitea_setup(&mut cfg).await?.err().map(str::to_owned);
        self.persist_config(&cfg).await?;
        Ok(())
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
        if let Some(hook) = &cfg.managed_hook {
            if data.get("hook_owner").and_then(Value::as_str) != Some(hook.owner.as_str()) {
                return Err(fail("unauthorized", "Managed Gitea webhook marker mismatch", false));
            }
        }
        if !matches!(event.as_str(), "workflow_job" | "workflow_run") {
            return Ok(json!({
                "accepted": false,
                "ignored": true,
                "event": event,
                "delivery_id": delivery_id,
            }));
        }

        if let Some(original) = cfg.managed_hook.as_ref().filter(|hook| hook.id.is_some() && !hook.verified) {
            let _guard = self.state_lock.lock().await;
            let mut latest = self.load_config().await?;
            let same_secret = latest.webhook_secret == cfg.webhook_secret;
            let hook = latest.managed_hook.as_mut()
                .filter(|hook| same_secret && hook.owner == original.owner && hook.id == original.id)
                .ok_or_else(|| fail("conflict", "Gitea configuration changed during webhook verification", true))?;
            if !hook.verified {
                hook.verified = true;
                self.persist_config(&latest).await?;
            }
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
            let mut next_cfg = validate_config_update(&current_cfg, values)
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
            self.persist_config(&next_cfg).await?;
            next_cfg.gitea_setup_error = self.provision_gitea_setup(&mut next_cfg).await?
                .err().map(str::to_owned);
            self.persist_config(&next_cfg).await?;
            let runtime_changed = current_cfg != next_cfg;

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

    fn test_hook(id: u64, callback: &str) -> SystemHook {
        SystemHook {
            id, kind: "gitea".into(), active: true,
            events: HOOK_EVENTS.iter().map(|e| e.to_string()).collect(),
            config: [("url".into(), callback.into()), ("content_type".into(), "json".into())].into(),
        }
    }

    #[test]
    fn identifies_loopback_callbacks_without_guessing_remote_addresses() {
        for raw in ["http://127.0.0.1:8796/hook", "http://[::1]/hook", "http://localhost./hook"] {
            assert!(loopback_url(raw));
        }
        assert!(!loopback_url("https://forge.example.test"));
    }

    #[test]
    fn recover_only_exact_and_unique_marked_callback() {
        let base = "https://hook.example.test/api/webhooks/gitea";
        let marked = hook_callback(base, "a").unwrap();
        let unrelated = hook_callback(base, "b").unwrap();
        assert!(callback_already_used(&[test_hook(2, &unrelated)], base));
        assert_eq!(select_managed_hook(&[test_hook(2, &unrelated)], &marked, None),
                   Err("gitea_hook_creation_unconfirmed"));
        assert_eq!(select_managed_hook(&[test_hook(2, &unrelated), test_hook(3, &marked)], &marked, None), Ok(3));
        assert!(select_managed_hook(&[test_hook(3, &marked), test_hook(4, &marked)], &marked, None).is_err());
        assert!(select_managed_hook(&[test_hook(3, &marked)], &marked, Some(4)).is_err());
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
