//! Cluster configuration, event ingress, and native registration lifecycle.
//!
//! Directly reads and writes authoritative `store_cluster` records under `state_lock`
//! with zero resident in-memory business replicas (eliminates R07 memory/storage drift)
//! and supports `in_progress` idempotency reconciliation for external side effects (R08).

use crate::gitea_client::{
    create_system_hook, instance_registration_token, list_system_hooks,
    normalize_gitea_url, repair_system_hook, SystemHook, HOOK_EVENTS,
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
        && hook.branch_filter.is_empty() && hook.events.len() == HOOK_EVENTS.len()
        && HOOK_EVENTS.iter().all(|e| hook.events.iter().any(|got| got == e))
        && hook.config.get("content_type").is_some_and(|content| content == "json")
        && hook.config.get("url").is_some_and(|url| url == callback)
}

fn marked_hook(hook: &SystemHook, owner: &str) -> bool {
    if hook.id == 0 || hook.kind != "gitea" {
        return false;
    }
    hook.config.get("url").and_then(|raw| url::Url::parse(raw).ok()).is_some_and(|url| {
        let mut pairs = url.query_pairs().filter_map(|(key, value)| (key == "rm_hook").then_some(value));
        pairs.next().is_some_and(|value| value == owner) && pairs.next().is_none()
    })
}

fn select_managed_hook<'a>(
    hooks: &'a [SystemHook], owner: &str, callback: &str, id: Option<u64>,
) -> Option<&'a SystemHook> {
    // Never patch on the strength of a plain callback or an ID alone. A
    // bounded retry can have left two explicitly marked hooks; prefer the
    // known ID, then a healthy match, and never delete a hook here.
    hooks.iter().filter(|hook| {
        marked_hook(hook, owner)
            && (Some(hook.id) == id || hook.config.get("url").is_some_and(|url| url == callback))
    }).min_by_key(|hook| {
        (Some(hook.id) != id, !matching_hook(hook, callback), hook.id)
    })
}

async fn reconcile_managed_hook(
    base: &str, admin: &str, owner: &str, callback: &str, secret: &str, id: Option<u64>,
) -> Result<(u64, bool), &'static str> {
    // Two mutation attempts at most, every attempt preceded by a fresh and
    // complete list. A final read can recover the second successful write
    // whose response was lost, without issuing a third write.
    let mut last_error = "gitea_hook_creation_unconfirmed";
    let mut wrote = false;
    for attempt in 0..=2 {
        let hooks = list_system_hooks(base, admin).await?;
        let owned = select_managed_hook(&hooks, owner, callback, id);
        if let Some(hook) = owned.filter(|hook| matching_hook(hook, callback)) {
            return Ok((hook.id, wrote));
        }
        if attempt == 2 {
            break;
        }
        let result = if let Some(hook) = owned {
            repair_system_hook(base, admin, hook.id, callback).await
        } else {
            create_system_hook(base, admin, callback, secret).await
        };
        wrote = true;
        match result {
            Ok(hook) if matching_hook(&hook, callback)
                && owned.is_none_or(|original| original.id == hook.id) => return Ok((hook.id, true)),
            Ok(_) => last_error = "gitea_hook_receipt_unknown",
            Err(error @ ("gitea_setup_admin_permission" | "gitea_setup_request_rejected"
                | "gitea_setup_rate_limited")) => return Err(error),
            Err("gitea_setup_api_unavailable") if owned.is_none() => return Err("gitea_setup_api_unavailable"),
            Err(error) => last_error = error,
        }
    }
    Err(last_error)
}

impl ClusterService {
    /// Caller serializes configuration writes with state_lock. The exact
    /// marker and HMAC key are durable before any remote mutation.
    async fn provision_gitea_setup(
        &self, cfg: &mut ClusterConfig,
    ) -> Result<Result<(), &'static str>, DomainExecutionFailed> {
        if cfg.webhook_callback_url.is_empty() { return Ok(Ok(())); }
        if cfg.admin_api_token.trim().is_empty() { return Ok(Err("gitea_setup_admin_token_missing")); }

        let base = normalize_gitea_url(&cfg.gitea_url);
        if loopback_url(&cfg.webhook_callback_url) && !loopback_url(&base) {
            return Ok(Err("gitea_callback_loopback_not_reachable"));
        }
        if cfg.default_registration_token.is_empty() {
            match instance_registration_token(&base, &cfg.admin_api_token).await {
                Ok(token) => {
                    cfg.default_registration_token = token;
                    cfg.allow_instance_token_lookup = true;
                    self.persist_config(cfg).await?;
                }
                Err(e) => return Ok(Err(e.code)),
            }
        } else {
            // Initial setup is explicit (callback entered); verify the existing
            // credential before enabling the existing instance-token gate.
            if !cfg.allow_instance_token_lookup {
                if let Err(e) = crate::gitea_client::verify_instance_registration_token(
                    &base, &cfg.admin_api_token, &cfg.default_registration_token).await {
                    return Ok(Err(e.code));
                }
                cfg.allow_instance_token_lookup = true;
                self.persist_config(cfg).await?;
            }
        }

        // An existing manual key is not evidence that a system hook is ours.
        if cfg.managed_hook.is_none() && !cfg.webhook_secret.is_empty() {
            return Ok(Err("gitea_manual_webhook_preserved"));
        }
        if cfg.managed_hook.is_none() {
            let mut secret = [0u8; 32];
            if getrandom::fill(&mut secret).is_err() { return Ok(Err("gitea_hook_key_generation_failed")); }
            cfg.webhook_secret = hex::encode(secret);
            cfg.managed_hook = Some(ManagedHook {
                owner: uuid::Uuid::new_v4().to_string(), id: None, verified: false,
            });
            self.persist_config(cfg).await?;
        }
        let owned = cfg.managed_hook.as_mut().expect("managed hook intent was saved");
        let callback = match hook_callback(&cfg.webhook_callback_url, &owned.owner) {
            Ok(url) => url,
            Err(error) => return Ok(Err(error)),
        };
        let result = reconcile_managed_hook(
            &base, &cfg.admin_api_token, &owned.owner, &callback, &cfg.webhook_secret, owned.id,
        ).await;
        match result {
            Ok((id, changed)) => {
                if changed || owned.id != Some(id) {
                    owned.verified = false;
                }
                owned.id = Some(id);
            }
            Err(_) => owned.verified = false,
        }
        Ok(result.map(|_| ()))
    }

    pub(crate) async fn resume_gitea_setup(&self) -> Result<(), DomainExecutionFailed> {
        let _guard = self.state_lock.lock().await;
        let mut cfg = self.load_config().await?;
        if cfg.webhook_callback_url.is_empty() { return Ok(()); }
        cfg.gitea_setup_error = self.provision_gitea_setup(&mut cfg).await?.err().map(str::to_owned);
        self.persist_config(&cfg).await?;
        self.persist_meta(&cfg).await?;
        self.notify_changed("cluster_meta", Some("state")).await;
        Ok(())
    }

    /// Authenticate the webhook before persisting queued demand or observing execution.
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
            if cfg.webhook_callback_url.is_empty()
                || data.get("hook_owner").and_then(Value::as_str) != Some(hook.owner.as_str()) {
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

        if let Some(original) = cfg.managed_hook.as_ref().filter(|hook| {
            cfg.gitea_setup_error.is_none() && hook.id.is_some() && !hook.verified
        }) {
            let _guard = self.state_lock.lock().await;
            let mut latest = self.load_config().await?;
            let same_callback = latest.webhook_secret == cfg.webhook_secret
                && latest.webhook_callback_url == cfg.webhook_callback_url;
            let hook = latest.managed_hook.as_mut()
                .filter(|hook| same_callback && hook.owner == original.owner && hook.id == original.id)
                .ok_or_else(|| fail("conflict", "Gitea configuration changed during webhook verification", true))?;
            if !hook.verified {
                hook.verified = true;
                self.persist_config(&latest).await?;
                if self.persist_meta(&latest).await.is_ok() {
                    self.notify_changed("cluster_meta", Some("state")).await;
                }
            }
        }
        if event == "workflow_job" {
            let payload = serde_json::from_str::<Value>(raw_body)
                .map_err(|_| fail("invalid_request", "Invalid Gitea webhook JSON", false))?;
            self.enqueue_job_event(&cfg, &payload).await?;
            self.record_job_event(&cfg, &payload).await?;
            if matches!(payload["action"].as_str(), Some("in_progress" | "completed")) {
                self.request_observation();
            }
        }
        let _ = self
            .sdk
            .log(
                "INFO",
                &format!("Accepted Gitea System Webhook event='{event}' delivery='{delivery_id}'"),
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
            id, kind: "gitea".into(), active: true, branch_filter: String::new(),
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
    fn callback_repair_and_recovery_use_the_owner_marker_not_the_old_address() {
        let base = "https://hook.example.test/api/webhooks/gitea";
        let marked = hook_callback(base, "a").unwrap();
        let moved = hook_callback("https://new.example.test/api/webhooks/gitea", "a").unwrap();
        let unrelated = hook_callback(base, "b").unwrap();
        let ambiguous = format!("{marked}&rm_hook=b");
        let mut disabled = test_hook(3, &moved);
        disabled.active = false;
        disabled.events.clear();
        disabled.branch_filter = "main".into();
        let hooks = [test_hook(2, &unrelated), disabled, test_hook(4, &marked),
                     test_hook(5, base), test_hook(6, &ambiguous)];
        assert_eq!(select_managed_hook(&hooks, "a", &marked, Some(3)).map(|hook| hook.id), Some(3));
        assert_eq!(select_managed_hook(&hooks, "a", &marked, None).map(|hook| hook.id), Some(4));
        assert_eq!(select_managed_hook(&hooks, "a", &marked, Some(5)).map(|hook| hook.id), Some(4));
        assert!(select_managed_hook(&hooks, "unknown", &marked, Some(5)).is_none());
    }

    #[test]
    fn gitea_webhook_hmac_sha256_verification() {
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
