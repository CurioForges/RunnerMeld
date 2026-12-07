//! Shared Cluster configuration, storage-compatible records and Local identity naming.
//! The capacity solver and worker determine targets; this module never reconciles or
//! persists Runner availability.
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashSet;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterConfig {
    pub gitea_url: String,
    #[serde(default)]
    pub default_registration_token: String,
    #[serde(default)]
    pub admin_api_token: String,
    #[serde(default)]
    pub webhook_secret: String,
    #[serde(default = "default_runner_mode")]
    pub runner_mode: String,
    #[serde(default = "default_runner_binary")]
    pub runner_binary: String,
    pub default_acquire_timeout_seconds: u64,
}

fn default_runner_mode() -> String {
    "mock".to_string()
}

fn default_runner_binary() -> String {
    "../../.runtime/runner/act_runner.exe".to_string()
}

fn default_matrix_state() -> String {
    "offline".to_string()
}

fn default_true() -> bool {
    true
}

impl Default for ClusterConfig {
    fn default() -> Self {
        Self {
            gitea_url: "https://git.curioforge.top".to_string(),
            default_registration_token: String::new(),
            admin_api_token: String::new(),
            webhook_secret: String::new(),
            runner_mode: default_runner_mode(),
            runner_binary: default_runner_binary(),
            default_acquire_timeout_seconds: 300,
        }
    }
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

/// Return a browser-safe redacted view of `ClusterConfig` (never echoes plaintext tokens).
pub fn redacted_config_json(cfg: &ClusterConfig) -> Value {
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
        "runner_mode": cfg.runner_mode,
        "runner_binary": cfg.runner_binary,
        "default_acquire_timeout_seconds": cfg.default_acquire_timeout_seconds,


    })
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RunnerRecord {
    pub runner_id: String,
    pub provider_id: String,
    pub spec_id: String,
    pub display_name: String,
    pub gitea_runner_name: String,
    pub labels: Vec<String>,
    pub admin_enabled: bool,
    pub registration_state: String,
    pub daemon_state: String,
    #[serde(default = "default_matrix_state")]
    pub matrix_state: String,
    #[serde(default)]
    pub constrained_reason: Option<String>,
    #[serde(default)]
    pub os: String,
    #[serde(default)]
    pub arch: String,
    #[serde(default)]
    pub index: u32,
    #[serde(default)]
    pub pool_id: Option<String>,
    #[serde(default = "default_true")]
    pub managed: bool,
    pub acquire_timeout_seconds: u64,
    pub last_error: Option<String>,
    pub updated_at: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SharedPoolSnapshot {
    pub pool_id: String,
    #[serde(default)]
    pub name: String,
    pub limit: usize,
    pub active: usize,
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

pub fn normalize_os(os: &str, spec_id: &str) -> String {
    let raw = if !os.trim().is_empty() {
        os.trim().to_ascii_lowercase()
    } else {
        spec_id.to_ascii_lowercase()
    };
    if raw.contains("mac") || raw.contains("darwin") {
        "macos".to_string()
    } else if raw.contains("win") {
        "windows".to_string()
    } else {
        "linux".to_string()
    }
}

pub fn normalize_arch(arch: &str, spec_id: &str) -> String {
    let raw = if !arch.trim().is_empty() {
        arch.trim().to_ascii_lowercase()
    } else {
        spec_id.to_ascii_lowercase()
    };
    if raw.contains("arm64") || raw.contains("aarch64") {
        "arm64".to_string()
    } else {
        "x64".to_string()
    }
}

pub fn derive_runner_id(provider_id: &str, spec_id: &str, index: u32) -> String {
    let vendor = provider_id
        .trim_start_matches("provider_")
        .to_ascii_lowercase()
        .replace('_', "-");
    let spec_slug = spec_id.to_ascii_lowercase().replace('_', "-");
    format!("runner-{vendor}-{spec_slug}-{index:02}")
}

pub fn derive_runner_labels(os: &str, arch: &str, gpu: Option<&str>) -> Vec<String> {
    let mut labels = vec![os.to_string(), format!("{os}-{arch}")];
    if let Some(g) = gpu {
        if !g.trim().is_empty() {
            labels.push("gpu".to_string());
        }
    }
    labels
}

pub fn build_settings_schema() -> Value {
    json!({
        "group_title": "Runner Cluster",
        "group_description": "原生逻辑 Runner 自动协调、Gitea 接入与可用性控制全局参数",
        "order": 5,
        "sections": [
            {
                "section_id": "gitea",
                "title": "Gitea 接入配置",
                "description": "配置 Gitea 实例地址与默认 Runner 注册令牌；Cluster 将根据各厂商规格容量自动注册并维护对应数量的逻辑 Runner。",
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
                        "key": "default_registration_token",
                        "widget": "secret",
                        "label": "默认 Gitea Runner 注册令牌",
                        "description": "直接粘贴 Gitea 管理后台生成的注册令牌；自动扩容新 Runner 时使用，回读脱敏、不写日志。",
                        "placeholder": "输入 Gitea Runner 注册令牌",
                        "required": false
                    },
                    {
                        "key": "admin_api_token",
                        "widget": "secret",
                        "label": "Gitea 管理员 API 令牌（可选）",
                        "description": "需具备 write:admin 权限；填写后在永久缩容或删除规格时自动调用 DELETE /api/v1/admin/actions/runners/{id} 清理远端记录。",
                        "placeholder": "可选：输入 Gitea 管理员 PAT",
                        "required": false
                    },
                    {
                        "key": "webhook_secret",
                        "widget": "secret",
                        "label": "Gitea System Webhook 验签密钥",
                        "description": "用于校验 POST /api/webhooks/gitea 的 X-Gitea-Signature (HMAC-SHA256)；回读脱敏、不写日志。",
                        "placeholder": "输入与 Gitea System Webhook 一致的密钥",
                        "required": false
                    },
                    {
                        "key": "runner_mode",
                        "widget": "select",
                        "label": "守护进程托管模式",
                        "description": "mock 仅模拟状态协调；native 调用本机 act_runner 执行真实注册与守护进程托管。",
                        "options": [
                            { "value": "mock", "label": "模拟模式（开发联调）" },
                            { "value": "native", "label": "原生模式（真实 act_runner 进程）" }
                        ],
                        "required": true
                    },
                    {
                        "key": "runner_binary",
                        "widget": "text",
                        "label": "原生 act_runner 可执行文件路径",
                        "description": "native 模式下调用的运行器路径（默认指向项目 .runtime/runner/act_runner.exe）。",
                        "placeholder": "../../.runtime/runner/act_runner.exe",
                        "max_length": 260,
                        "required": true
                    }
                ]
            },
            {
                "section_id": "timeouts",
                "title": "协调与执行超时参数",
                "fields": [
                    {
                        "key": "default_acquire_timeout_seconds",
                        "widget": "number",
                        "label": "默认算力获取超时",
                        "unit": "s",
                        "min": 30,
                        "max": 1800,
                        "step": 10,
                        "integer": true,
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
            next.webhook_secret = s.to_string();
        }
    }

    if let Some(v) = obj.get("runner_mode") {
        let s = v.as_str().unwrap_or("");
        if s != "mock" && s != "native" {
            return Err("runner_mode 仅支持 mock 或 native".to_string());
        }
        next.runner_mode = s.to_string();
    }

    if let Some(v) = obj.get("runner_binary") {
        let s = v.as_str().map(str::trim).unwrap_or("");
        if s.is_empty() || s.len() > 260 {
            return Err("runner_binary 必须为非空路径".to_string());
        }
        next.runner_binary = s.to_string();
    }

    let check_u64 = |key: &str, lo: u64, hi: u64, target: &mut u64| -> Result<(), String> {
        if let Some(v) = obj.get(key) {
            let n = v.as_u64().ok_or_else(|| format!("{key} 必须为整数"))?;
            if n < lo || n > hi {
                return Err(format!("{key} 必须在 {lo}–{hi} 之间"));
            }
            *target = n;
        }
        Ok(())
    };

    check_u64("default_acquire_timeout_seconds", 30, 1800, &mut next.default_acquire_timeout_seconds)?;

    Ok(next)
}

/// Produce one Local identity for a gap already computed by the global
/// solver. Names from all Local/legacy identities and live Gitea entries
/// are reserved, so demand can never overwrite an existing identity.
pub(crate) fn next_local_identity(
    spec: &SpecSupply,
    reserved_ids: &HashSet<String>,
    reserved_names: &HashSet<String>,
    cfg: &ClusterConfig,
    now: &str,
) -> Option<RunnerRecord> {
    if spec.provider_id != "provider_local" || !spec.provider_enabled || !spec.spec_enabled
        || !spec.allocatable || spec.capacity == 0
    {
        return None;
    }
    (1..=999).find_map(|index| {
        let runner_id = derive_runner_id(&spec.provider_id, &spec.spec_id, index);
        let name = format!("rm-{runner_id}");
        if reserved_ids.contains(&runner_id) || reserved_names.contains(&name) {
            return None;
        }
        Some(RunnerRecord {
            runner_id, gitea_runner_name: name,
            provider_id: spec.provider_id.clone(), spec_id: spec.spec_id.clone(),
            display_name: format!("LOCAL · {} #{index:02}", spec.spec_id),
            labels: derive_runner_labels(&spec.os, &spec.arch, spec.gpu.as_deref()),
            admin_enabled: true, registration_state: "pending".into(),
            daemon_state: "offline".into(), matrix_state: "offline".into(),
            constrained_reason: None, os: spec.os.clone(), arch: spec.arch.clone(),
            index, pool_id: spec.pool_id.clone(), managed: true,
            acquire_timeout_seconds: cfg.default_acquire_timeout_seconds,
            last_error: None, updated_at: now.into(),
        })
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn local() -> SpecSupply {
        SpecSupply {
            provider_id: "provider_local".into(), provider_display_name: "Local".into(),
            spec_id: "windows-x64".into(), os: "windows".into(), arch: "x64".into(),
            gpu: None, spec_enabled: true, provider_enabled: true, allocatable: true,
            supply_stage: "healthy".into(),
            capacity: 4, active_count: 0, pool_id: None,
        }
    }

    #[test]
    fn only_local_healthy_capacity_can_create_an_identity() {
        let mut spec = local();
        let cfg = ClusterConfig::default();
        let none = HashSet::new();
        assert!(next_local_identity(&spec, &none, &none, &cfg, "now").is_some());
        spec.allocatable = false;
        assert!(next_local_identity(&spec, &none, &none, &cfg, "now").is_none());
        spec.allocatable = true;
        spec.provider_id = "provider_cnb".into();
        assert!(next_local_identity(&spec, &none, &none, &cfg, "now").is_none());
    }

    #[test]
    fn preserve_local_identity_keys_and_remote_names() {
        let ids = HashSet::from(["runner-local-windows-x64-01".to_string()]);
        let names = HashSet::from(["rm-runner-local-windows-x64-02".to_string()]);
        let rec = next_local_identity(&local(), &ids, &names, &ClusterConfig::default(), "now").unwrap();
        assert_eq!(rec.runner_id, "runner-local-windows-x64-03");
        assert_eq!(rec.registration_state, "pending");
        assert_eq!(rec.labels, ["windows", "windows-x64"]);
        assert!(serde_json::to_value(&rec).unwrap().get("active_allocation_id").is_none());
    }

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

}
