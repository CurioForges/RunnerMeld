//! Deterministic per-(provider_id, spec_id) runner availability reconciler and config validation.
//!
//! RunnerMeld is an availability control system, not a secondary scheduler:
//! every logical runner is statically bound to a single `(provider_id, spec_id)`.

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashMap;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ClusterConfig {
    pub gitea_url: String,
    #[serde(default)]
    pub default_registration_token: String,
    #[serde(default = "default_runner_mode")]
    pub runner_mode: String,
    #[serde(default = "default_runner_binary")]
    pub runner_binary: String,
    pub default_acquire_timeout_seconds: u64,
    pub default_max_exec_seconds: u64,
    pub reconcile_interval_seconds: u64,
}

fn default_runner_mode() -> String {
    "mock".to_string()
}

fn default_runner_binary() -> String {
    "../../.runtime/runner/act_runner.exe".to_string()
}

impl Default for ClusterConfig {
    fn default() -> Self {
        Self {
            gitea_url: "https://git.curioforge.top".to_string(),
            default_registration_token: String::new(),
            runner_mode: default_runner_mode(),
            runner_binary: default_runner_binary(),
            default_acquire_timeout_seconds: 300,
            default_max_exec_seconds: 7200,
            reconcile_interval_seconds: 30,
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
        "runner_mode": cfg.runner_mode,
        "runner_binary": cfg.runner_binary,
        "default_acquire_timeout_seconds": cfg.default_acquire_timeout_seconds,
        "default_max_exec_seconds": cfg.default_max_exec_seconds,
        "reconcile_interval_seconds": cfg.reconcile_interval_seconds,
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
    pub acquire_timeout_seconds: u64,
    pub max_exec_seconds: u64,
    pub active_allocation_id: Option<String>,
    pub last_error: Option<String>,
    pub updated_at: String,
}

/// Authoritative supply snapshot read on-the-fly from `store_provider_<id>` (never persisted in cluster).
#[derive(Clone, Debug)]
pub struct SpecSupply {
    pub provider_enabled: bool,
    pub spec_enabled: bool,
    pub allocatable: bool,
    pub supply_stage: String,
    pub capacity: usize,
}

pub fn build_settings_schema() -> Value {
    json!({
        "group_title": "Runner Cluster",
        "group_description": "原生逻辑 Runner 托管、Gitea 接入与可用性状态协调全局参数",
        "order": 5,
        "sections": [
            {
                "section_id": "gitea",
                "title": "Gitea 接入配置",
                "description": "配置 Gitea 实例地址与默认 Runner 注册令牌；令牌仅保存在 cluster 域存储中，回读脱敏、不写日志。",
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
                        "description": "直接粘贴 Gitea 管理后台生成的注册令牌；保存后立即生效，留空提交则保持已保存的令牌不变。",
                        "placeholder": "输入 Gitea Runner 注册令牌",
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
                        "key": "reconcile_interval_seconds",
                        "widget": "number",
                        "label": "兜底状态协调周期",
                        "unit": "s",
                        "min": 5,
                        "max": 600,
                        "step": 5,
                        "integer": true,
                        "required": true
                    },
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
                    },
                    {
                        "key": "default_max_exec_seconds",
                        "widget": "number",
                        "label": "单次任务最长执行上限",
                        "unit": "s",
                        "min": 60,
                        "max": 43200,
                        "step": 60,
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

    check_u64("reconcile_interval_seconds", 5, 600, &mut next.reconcile_interval_seconds)?;
    check_u64("default_acquire_timeout_seconds", 30, 1800, &mut next.default_acquire_timeout_seconds)?;
    check_u64("default_max_exec_seconds", 60, 43200, &mut next.default_max_exec_seconds)?;

    Ok(next)
}

/// Apply the core state-reconciliation algorithm across all logical runners.
/// Returns the list of `runner_id`s whose `daemon_state` transitioned.
pub fn reconcile_runners(
    runners: &mut HashMap<String, RunnerRecord>,
    supply_map: &HashMap<(String, String), SpecSupply>,
    now: &str,
) -> Vec<String> {
    let mut changed = Vec::new();

    // Group runner_ids by immutable (provider_id, spec_id) binding
    let mut by_pool: HashMap<(String, String), Vec<String>> = HashMap::new();
    for r in runners.values() {
        by_pool
            .entry((r.provider_id.clone(), r.spec_id.clone()))
            .or_default()
            .push(r.runner_id.clone());
    }

    for ((pid, sid), mut ids) in by_pool {
        ids.sort();
        let supply = supply_map.get(&(pid, sid));
        let can_supply = supply
            .map(|s| s.provider_enabled && s.spec_enabled && s.allocatable)
            .unwrap_or(false);
        let hard_stop = supply.map(|s| s.supply_stage == "hard_limit").unwrap_or(false);

        if !can_supply {
            for rid in ids {
                if let Some(r) = runners.get_mut(&rid) {
                    let next_state = if !r.admin_enabled {
                        if r.daemon_state == "online_busy" && !hard_stop {
                            "draining"
                        } else {
                            "offline"
                        }
                    } else if r.daemon_state == "online_busy" && !hard_stop {
                        "draining"
                    } else {
                        "offline_supply"
                    };
                    if r.daemon_state != next_state {
                        r.daemon_state = next_state.to_string();
                        r.updated_at = now.to_string();
                        changed.push(rid);
                    }
                }
            }
            continue;
        }

        let target_capacity = supply.map(|s| s.capacity).unwrap_or(0);

        // First, any admin_enabled == false or unregistered runner must go offline / draining
        let mut eligible: Vec<String> = Vec::new();
        for rid in &ids {
            if let Some(r) = runners.get_mut(rid) {
                if !r.admin_enabled || r.registration_state != "registered" {
                    let next_state = if r.daemon_state == "online_busy" { "draining" } else { "offline" };
                    if r.daemon_state != next_state {
                        r.daemon_state = next_state.to_string();
                        r.updated_at = now.to_string();
                        changed.push(rid.clone());
                    }
                } else {
                    eligible.push(rid.clone());
                }
            }
        }

        let desired_online = eligible.len().min(target_capacity);

        // Preserve busy runners first, then already-online idle runners, then deterministic runner_id order
        eligible.sort_by(|a, b| {
            let rank = |id: &str| match runners.get(id).map(|r| r.daemon_state.as_str()) {
                Some("online_busy") => 0,
                Some("online_idle") | Some("starting") => 1,
                _ => 2,
            };
            rank(a).cmp(&rank(b)).then_with(|| a.cmp(b))
        });

        for (idx, rid) in eligible.iter().enumerate() {
            if let Some(r) = runners.get_mut(rid) {
                let next_state = if idx < desired_online {
                    if r.daemon_state == "online_busy" {
                        "online_busy"
                    } else {
                        "online_idle"
                    }
                } else if r.daemon_state == "online_busy" {
                    "draining"
                } else {
                    "offline"
                };
                if r.daemon_state != next_state {
                    r.daemon_state = next_state.to_string();
                    r.updated_at = now.to_string();
                    changed.push(rid.clone());
                }
            }
        }
    }

    changed
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_runner(id: &str, pid: &str, sid: &str, state: &str) -> RunnerRecord {
        RunnerRecord {
            runner_id: id.into(),
            provider_id: pid.into(),
            spec_id: sid.into(),
            display_name: id.into(),
            gitea_runner_name: id.into(),
            labels: vec!["linux".into()],
            admin_enabled: true,
            registration_state: "registered".into(),
            daemon_state: state.into(),
            acquire_timeout_seconds: 300,
            max_exec_seconds: 7200,
            active_allocation_id: None,
            last_error: None,
            updated_at: "2026-12-03T00:00:00Z".into(),
        }
    }

    #[test]
    fn reconciles_capacity_and_preserves_busy_runners_on_scale_down() {
        let mut runners = HashMap::new();
        runners.insert("r1".into(), mk_runner("r1", "provider_a", "linux-x64", "online_idle"));
        runners.insert("r2".into(), mk_runner("r2", "provider_a", "linux-x64", "online_busy"));
        runners.insert("r3".into(), mk_runner("r3", "provider_a", "linux-x64", "online_idle"));

        let mut supply = HashMap::new();
        supply.insert(
            ("provider_a".into(), "linux-x64".into()),
            SpecSupply {
                provider_enabled: true,
                spec_enabled: true,
                allocatable: true,
                supply_stage: "healthy".into(),
                capacity: 2,
            },
        );

        let changed = reconcile_runners(&mut runners, &supply, "2026-12-03T01:00:00Z");
        assert_eq!(changed.len(), 1);
        assert_eq!(runners["r2"].daemon_state, "online_busy");
        assert_eq!(runners["r1"].daemon_state, "online_idle");
        assert_eq!(runners["r3"].daemon_state, "offline");
    }

    #[test]
    fn drains_only_exhausted_spec_while_keeping_other_specs_online() {
        let mut runners = HashMap::new();
        runners.insert("lx1".into(), mk_runner("lx1", "provider_a", "linux-x64", "online_idle"));
        runners.insert("wx1".into(), mk_runner("wx1", "provider_a", "windows-x64", "online_idle"));
        runners.insert("wx2".into(), mk_runner("wx2", "provider_a", "windows-x64", "online_busy"));

        let mut supply = HashMap::new();
        supply.insert(
            ("provider_a".into(), "linux-x64".into()),
            SpecSupply {
                provider_enabled: true,
                spec_enabled: true,
                allocatable: true,
                supply_stage: "healthy".into(),
                capacity: 4,
            },
        );
        supply.insert(
            ("provider_a".into(), "windows-x64".into()),
            SpecSupply {
                provider_enabled: true,
                spec_enabled: true,
                allocatable: false,
                supply_stage: "soft_limit".into(),
                capacity: 2,
            },
        );

        reconcile_runners(&mut runners, &supply, "2026-12-03T01:00:00Z");
        assert_eq!(runners["lx1"].daemon_state, "online_idle");
        assert_eq!(runners["wx1"].daemon_state, "offline_supply");
        assert_eq!(runners["wx2"].daemon_state, "draining");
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
