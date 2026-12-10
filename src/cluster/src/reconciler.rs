//! Shared Cluster configuration, storage-compatible records and Local identity naming.
//! The capacity solver and worker determine targets; this module never reconciles or
//! persists Runner availability.
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterConfig {
    pub gitea_url: String,
    #[serde(default)]
    pub default_registration_token: String,
    #[serde(default)]
    pub admin_api_token: String,
    #[serde(default)]
    pub webhook_secret: String,
    #[serde(default)]
    pub allow_instance_token_lookup: bool,
    #[serde(default)]
    pub webhook_callback_url: String,
    #[serde(default)]
    pub(crate) managed_hook: Option<ManagedHook>,
    #[serde(default)]
    pub(crate) gitea_setup_error: Option<String>,

}

impl Default for ClusterConfig {
    fn default() -> Self {
        Self {
            gitea_url: "https://git.curioforge.top".to_string(),
            default_registration_token: String::new(),
            admin_api_token: String::new(),
            webhook_secret: String::new(),
            allow_instance_token_lookup: false,
            webhook_callback_url: String::new(),
            managed_hook: None,
            gitea_setup_error: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ManagedHook {
    pub(crate) owner: String,
    pub(crate) id: Option<u64>,
    pub(crate) verified: bool,
}

pub fn mask_secret_hint(secret: &str) -> String {
    let chars: Vec<char> = secret.chars().collect();
    if chars.len() >= 4 {
        let tail: String = chars[chars.len() - 4..].iter().collect();
        format!("••••{tail}")
    } else if !chars.is_empty() {
        "••••".to_string()
    } else {
        String::new()
    }
}

/// Public runtime facts shared by the overview and the legacy config view.
pub(crate) fn gitea_setup_status(cfg: &ClusterConfig) -> Value {
    json!({
        "registration": if cfg.default_registration_token.is_empty() {"not_configured"} else {"configured"},
        "webhook": match &cfg.managed_hook {
            Some(_) if cfg.webhook_callback_url.is_empty() => "not_configured",
            Some(hook) if hook.verified => "verified",
            Some(hook) if hook.id.is_some() => "awaiting_signed_event",
            Some(_) => "creation_unconfirmed",
            None if !cfg.webhook_secret.is_empty() => "manual",
            None => "not_configured",
        },
        "diagnostic": cfg.gitea_setup_error.as_deref().unwrap_or(""),
    })
}

/// Return a browser-safe redacted view of `ClusterConfig` (never echoes plaintext tokens).
pub fn redacted_config_json(cfg: &ClusterConfig) -> Value {
    let setup = gitea_setup_status(cfg);
    json!({
        "gitea_url": cfg.gitea_url,
        "default_registration_token": "",
        "default_registration_token_configured": !cfg.default_registration_token.is_empty(),
        "default_registration_token_hint": mask_secret_hint(&cfg.default_registration_token),
        "admin_api_token": "",
        "admin_api_token_configured": !cfg.admin_api_token.is_empty(),
        "admin_api_token_hint": mask_secret_hint(&cfg.admin_api_token),
        "webhook_secret": "",
        "webhook_secret_configured": !cfg.webhook_secret.is_empty(),
        "webhook_secret_hint": mask_secret_hint(&cfg.webhook_secret),
        "allow_instance_token_lookup": cfg.allow_instance_token_lookup,
        "webhook_callback_url": cfg.webhook_callback_url,
        "gitea_token_status": setup["registration"],
        "gitea_hook_status": setup["webhook"],
        "gitea_setup_error": setup["diagnostic"],
    })
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SharedPoolSnapshot {
    pub pool_id: String,
    #[serde(default)]
    pub name: String,
    pub limit: usize,
    pub active: usize,
    #[serde(default)]
    pub externally_active: usize,
    pub reserved: usize,
    pub spec_ids: Vec<String>,
}

/// Authoritative supply snapshot read on-the-fly from `store_provider_<id>` (never persisted in cluster).
#[derive(Clone, Debug)]
pub struct SpecSupply {
    pub provider_id: String,
    #[allow(dead_code)]
    pub provider_display_name: String,
    pub spec_id: String,
    pub os: String,
    pub managed_runner: bool,
    pub native_runner: Option<(u64, String)>,
    pub arch: String,
    pub gpu: Option<String>,
    pub provider_enabled: bool,
    pub spec_enabled: bool,
    pub allocatable: bool,
    pub supply_stage: String,
    pub capacity: usize,
    #[allow(dead_code)]
    pub active_count: usize,
    pub pool_id: Option<String>,
}

pub fn derive_runner_labels(provider_id: &str, os: &str, arch: &str, gpu: Option<&str>) -> Vec<String> {
    let mut labels = vec![os.to_string(), format!("{os}-{arch}")];
    if let Some(g) = gpu {
        if !g.trim().is_empty() {
            labels.push("gpu".to_string());
        }
    }
    if provider_id == "provider_local" {
        labels.push("local".to_owned());
    }
    labels
}

#[cfg(test)]
#[test]
fn local_runner_labels_preserve_arch_and_never_enable_cloud_for_local_only_jobs() {
    use crate::capacity_solver::matches_labels;
    let linux_job = vec!["local".into(), "linux-x64".into()];
    let windows_job = vec!["local".into(), "windows-x64".into()];
    let hur = derive_runner_labels("provider_local", "windows", "x64", Some("gpu"));
    assert!(matches_labels(&hur, &windows_job));
    assert!(!matches_labels(&hur, &linux_job));
    assert!(hur.contains(&"gpu".to_owned()));
    assert!(matches_labels(&derive_runner_labels("provider_local", "linux", "x64", None), &linux_job));
    for provider in ["provider_azure_pipelines", "provider_cnb", "provider_circleci"] {
        assert!(!matches_labels(&derive_runner_labels(provider, "linux", "x64", None), &linux_job));
        assert!(matches_labels(&derive_runner_labels(provider, "linux", "x64", None), &["linux-x64".into()]));
    }
}

pub fn build_settings_schema() -> Value {
    json!({
        "group_title": "Runner Cluster",
        "group_description": "设置 Gitea 接入；运行器注册和任务通知由系统自动配置。",
        "order": 5,
        "sections": [
            {
                "section_id": "gitea",
                "title": "Gitea 接入配置",
                "description": "填写实例地址、管理员令牌和 Gitea 能访问的任务通知地址。",
                "fields": [
                    {
                        "key": "gitea_url",
                        "widget": "text",
                        "label": "Gitea 实例地址",
                        "placeholder": "https://git.curioforge.top",
                        "max_length": 240,
                        "required": true
                    },
                    {
                        "key": "webhook_callback_url",
                        "widget": "text",
                        "label": "System Webhook 回调地址",
                        "description": "填写 Gitea 能访问的完整回调地址。保存后自动创建通知；已有手动通知不会被替换。",
                        "placeholder": "https://runnermeld.example.org/api/webhooks/gitea"
                    },
                    {
                        "key": "admin_api_token",
                        "widget": "secret",
                        "label": "Gitea 管理员令牌",
                        "description": "用于读取任务、自动获取实例注册令牌、创建任务通知，以及清理已退出的运行器。令牌须具备 write:admin 权限。",
                        "placeholder": "输入 Gitea 管理员访问令牌",
                        "required": true
                    }
                ]
            }
        ]
    })
}

pub fn validate_config_update(current: &ClusterConfig, incoming: &Value) -> Result<ClusterConfig, String> {
    let obj = incoming.as_object().ok_or_else(|| "values 必须为对象".to_string())?;
    let mut next = current.clone();

    if let Some(v) = obj.get("gitea_url") {
        let s = v.as_str().map(str::trim).unwrap_or("");
        if !s.starts_with("http://") && !s.starts_with("https://") {
            return Err("gitea_url 必须以 http:// 或 https:// 开头".to_string());
        }
        next.gitea_url = s.to_string();
    }

    if let Some(v) = obj.get("webhook_callback_url") {
        let raw = v.as_str().ok_or("webhook_callback_url must be a URL")?.trim();
        let callback = if raw.is_empty() { String::new() } else {
            let url = url::Url::parse(raw).map_err(|_| "webhook_callback_url invalid")?;
            if !matches!(url.scheme(), "http" | "https") || url.host().is_none()
                || !url.username().is_empty() || url.password().is_some()
                || url.query().is_some() || url.fragment().is_some()
                || !url.path().ends_with("/api/webhooks/gitea") || raw.len() > 512 {
                return Err("webhook_callback_url must be the full reachable /api/webhooks/gitea URL without query or fragment".into());
            }
            url.to_string()
        };
        if current.webhook_callback_url != callback {
            if let Some(hook) = &mut next.managed_hook {
                hook.verified = false;
            }
        }
        next.webhook_callback_url = callback;
    }
    if let Some(v) = obj.get("default_registration_token") {
        let s = v.as_str().map(str::trim).unwrap_or("");
        if s.len() > 512 {
            return Err("default_registration_token 长度不能超过 512 字符".to_string());
        }
        if !s.is_empty() {
            next.default_registration_token = s.to_string();
        }
    }

    if let Some(v) = obj.get("admin_api_token") {
        let s = v.as_str().map(str::trim).unwrap_or("");
        if s.len() > 512 {
            return Err("admin_api_token 长度不能超过 512 字符".to_string());
        }
        if !s.is_empty() {
            next.admin_api_token = s.to_string();
        }
    }

    if let Some(v) = obj.get("webhook_secret") {
        let s = v.as_str().map(str::trim).unwrap_or("");
        if s.len() > 512 {
            return Err("webhook_secret 长度不能超过 512 字符".to_string());
        }
        if !s.is_empty() {
            if current.managed_hook.is_some() && current.webhook_secret != s {
                return Err("managed_hook_secret_cannot_be_overwritten".into());
            }
            next.webhook_secret = s.to_string();
        }
    }

    if crate::gitea_client::normalize_gitea_url(&current.gitea_url)
        != crate::gitea_client::normalize_gitea_url(&next.gitea_url)
    {
        if current.managed_hook.is_some() {
            return Err("managed_hook_instance_change_requires_explicit_migration".into());
        }
        next.allow_instance_token_lookup = false;
    }
    if let Some(v) = obj.get("allow_instance_token_lookup") {
        next.allow_instance_token_lookup = v.as_bool().ok_or("allow_instance_token_lookup must be boolean")?;
    }

    Ok(next)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redacts_secret_token_and_preserves_on_empty_update() {
        let base = ClusterConfig::default();
        let saved = validate_config_update(&base, &json!({ "default_registration_token": "tok_abcd1234" }))
            .expect("should accept token");
        assert_eq!(saved.default_registration_token, "tok_abcd1234");

        let redacted = redacted_config_json(&saved);
        assert_eq!(redacted["default_registration_token"], "");
        assert_eq!(redacted["default_registration_token_configured"], true);
        assert_eq!(redacted["default_registration_token_hint"], "••••1234");

        let kept = validate_config_update(&saved, &json!({ "default_registration_token": "" }))
            .expect("empty update should keep existing token");
        assert_eq!(kept.default_registration_token, "tok_abcd1234");
    }

    #[test]
    fn settings_schema_has_only_connection_inputs_and_public_status_has_no_credentials() {
        let schema = build_settings_schema();
        let fields = schema["sections"][0]["fields"].as_array().unwrap();
        assert_eq!(fields.iter().map(|f| f["key"].as_str().unwrap()).collect::<Vec<_>>(),
            vec!["gitea_url", "webhook_callback_url", "admin_api_token"]);
        let cfg = ClusterConfig {
            default_registration_token: "private-registration-value".into(),
            admin_api_token: "private-admin-value".into(),
            webhook_secret: "private-signing-value".into(),
            webhook_callback_url: "https://runner.example/api/webhooks/gitea".into(),
            managed_hook: Some(ManagedHook { owner: "private-owner".into(), id: Some(4), verified: true }),
            ..ClusterConfig::default()
        };
        assert_eq!(gitea_setup_status(&cfg), json!({
            "registration": "configured", "webhook": "verified", "diagnostic": ""
        }));
    }

    #[test]
    fn callback_can_move_without_replacing_the_owned_hook_or_its_secret() {
        let old = ClusterConfig {
            webhook_callback_url: "https://old.example/api/webhooks/gitea".into(),
            webhook_secret: "durable-secret".into(),
            managed_hook: Some(ManagedHook { owner: "opaque-marker".into(), id: Some(7), verified: true }),
            ..ClusterConfig::default()
        };
        let edited = validate_config_update(&old, &json!({
            "webhook_callback_url": "https://new.example/api/webhooks/gitea"
        })).unwrap();
        assert_eq!(edited.webhook_callback_url, "https://new.example/api/webhooks/gitea");
        assert_eq!(edited.webhook_secret, old.webhook_secret);
        assert_eq!(edited.managed_hook, Some(ManagedHook {
            owner: "opaque-marker".into(), id: Some(7), verified: false,
        }));
        let dormant = validate_config_update(&edited, &json!({"webhook_callback_url": ""})).unwrap();
        assert_eq!(redacted_config_json(&dormant)["gitea_hook_status"], "not_configured");
        assert_eq!(dormant.managed_hook, edited.managed_hook);
    }

    #[test]
    fn saved_credentials_survive_schema_cutover_and_empty_edits() {
        let legacy: ClusterConfig = serde_json::from_value(json!({
            "gitea_url":"https://test.example",
            "default_registration_token":"old-registration",
            "admin_api_token":"old-admin",
            "webhook_secret":"old-hook",
            "runner_mode":"mock",
            "default_acquire_timeout_seconds":60
        })).unwrap();
        assert!(!legacy.allow_instance_token_lookup);
        let new = validate_config_update(&legacy, &json!({
            "default_registration_token":"",
            "admin_api_token":"",
            "webhook_secret":"",
            "allow_instance_token_lookup":true
        })).unwrap();
        assert_eq!(new.default_registration_token, legacy.default_registration_token);
        assert_eq!(new.admin_api_token, legacy.admin_api_token);
        assert_eq!(new.webhook_secret, legacy.webhook_secret);
        let view = redacted_config_json(&new).to_string();
        assert!(!view.contains("old-registration") && !view.contains("old-admin") && !view.contains("old-hook"));
        assert!(new.allow_instance_token_lookup);
        assert!(!view.contains("default_acquire_timeout_seconds"));
        assert!(!build_settings_schema().to_string().contains("default_acquire_timeout_seconds"));
    }

}
