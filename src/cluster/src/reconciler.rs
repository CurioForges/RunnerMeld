//! Deterministic per-(provider_id, spec_id) runner auto-reconciler, shared-pool
//! concurrency controller, and config validation.
//!
//! RunnerMeld is an availability control system, not a secondary scheduler:
//! every logical runner is statically bound to a single `(provider_id, spec_id)`.
//! Cluster automatically creates, scales, drains, and constrains logical runners
//! from authoritative `store_provider_*` specs and shared concurrency pools.

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};

#[derive(Clone, Debug, Serialize, Deserialize)]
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
    pub default_max_exec_seconds: u64,
    pub reconcile_interval_seconds: u64,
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
        "admin_api_token": "",
        "admin_api_token_configured": !cfg.admin_api_token.is_empty(),
        "admin_api_token_hint": mask_secret_hint(&cfg.admin_api_token),
        "webhook_secret": "",
        "webhook_secret_configured": !cfg.webhook_secret.is_empty(),
        "webhook_secret_hint": mask_secret_hint(&cfg.webhook_secret),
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
    pub max_exec_seconds: u64,
    pub active_allocation_id: Option<String>,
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
    pub allocatable_reason: Option<String>,
    pub capacity: usize,
    #[allow(dead_code)]
    pub active_count: usize,
    pub pool_id: Option<String>,
}

/// Output plan of a deterministic reconciliation pass.
#[derive(Clone, Debug, Default)]
pub struct ReconcileOutcome {
    pub to_create: Vec<RunnerRecord>,
    /// Existing enabled local runners in `native` mode whose registration lifecycle is
    /// still incomplete (`registration_state != "registered"`) and must continue registration (R13).
    pub to_register: Vec<String>,
    pub to_remove: Vec<String>,
    pub changed: Vec<String>,
    /// Active `(runner_id, allocation_id)` pairs whose provider/spec hit `hard_limit`
    /// and must have their compute resources immediately force-released.
    pub hard_stop_allocations: Vec<(String, String)>,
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

pub fn parse_runner_index(runner_id: &str) -> Option<u32> {
    runner_id
        .rsplit('-')
        .next()
        .and_then(|s| s.parse::<u32>().ok())
        .filter(|n| *n > 0)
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

    check_u64("reconcile_interval_seconds", 5, 600, &mut next.reconcile_interval_seconds)?;
    check_u64("default_acquire_timeout_seconds", 30, 1800, &mut next.default_acquire_timeout_seconds)?;
    check_u64("default_max_exec_seconds", 60, 43200, &mut next.default_max_exec_seconds)?;

    Ok(next)
}

pub(crate) fn is_busy_runner(r: &RunnerRecord) -> bool {
    r.daemon_state == "online_busy" || r.daemon_state == "draining" || r.active_allocation_id.is_some()
}

/// Apply full auto-reconciliation:
/// 1. Derive missing logical runners up to `spec.capacity` for every active provider spec.
/// 2. Remove excess idle runners when `spec.capacity` scales down or a spec is deleted
///    (while preserving busy runners in `draining` until their job completes, and never
///    deleting runners belonging to temporarily offline providers).
/// 3. Compute authoritative `daemon_state`, `matrix_state` (`idle` / `busy` / `constrained` / `offline`),
///    and `constrained_reason` taking into account provider shared concurrency pools.
pub fn reconcile_runners(
    runners: &mut HashMap<String, RunnerRecord>,
    active_providers: &HashSet<String>,
    supply_map: &HashMap<(String, String), SpecSupply>,
    shared_pools: &HashMap<(String, String), SharedPoolSnapshot>,
    cfg: &ClusterConfig,
    now: &str,
) -> ReconcileOutcome {
    let mut outcome = ReconcileOutcome::default();

    // 1. Backfill metadata (os, arch, index, pool_id) on existing runners
    for r in runners.values_mut() {
        let mut touched = false;
        if let Some(sup) = supply_map.get(&(r.provider_id.clone(), r.spec_id.clone())) {
            let os = normalize_os(&sup.os, &sup.spec_id);
            let arch = normalize_arch(&sup.arch, &sup.spec_id);
            if r.os != os {
                r.os = os;
                touched = true;
            }
            if r.arch != arch {
                r.arch = arch;
                touched = true;
            }
            if r.pool_id != sup.pool_id {
                r.pool_id = sup.pool_id.clone();
                touched = true;
            }
        } else {
            if r.os.is_empty() {
                r.os = normalize_os("", &r.spec_id);
                touched = true;
            }
            if r.arch.is_empty() {
                r.arch = normalize_arch("", &r.spec_id);
                touched = true;
            }
        }
        if r.index == 0 {
            r.index = parse_runner_index(&r.runner_id).unwrap_or(1);
            touched = true;
        }
        if touched {
            r.updated_at = now.to_string();
            outcome.changed.push(r.runner_id.clone());
        }
    }

    // 2. Plan auto-creation for any active provider spec where existing < capacity
    let mut existing_by_spec: HashMap<(String, String), Vec<String>> = HashMap::new();
    for r in runners.values() {
        existing_by_spec
            .entry((r.provider_id.clone(), r.spec_id.clone()))
            .or_default()
            .push(r.runner_id.clone());
    }

    let mut sorted_specs: Vec<&SpecSupply> = supply_map.values().collect();
    sorted_specs.sort_by(|a, b| a.provider_id.cmp(&b.provider_id).then_with(|| a.spec_id.cmp(&b.spec_id)));

    for sup in sorted_specs {
        if !active_providers.contains(&sup.provider_id) || sup.capacity == 0 {
            continue;
        }
        let key = (sup.provider_id.clone(), sup.spec_id.clone());
        let existing_ids = existing_by_spec.entry(key).or_default();
        let current_count = existing_ids.len();
        if current_count < sup.capacity {
            let used_indices: HashSet<u32> = existing_ids
                .iter()
                .filter_map(|rid| runners.get(rid).map(|r| r.index).or_else(|| parse_runner_index(rid)))
                .collect();
            let os = normalize_os(&sup.os, &sup.spec_id);
            let arch = normalize_arch(&sup.arch, &sup.spec_id);
            let labels = derive_runner_labels(&os, &arch, sup.gpu.as_deref());
            let vendor_short = sup
                .provider_id
                .trim_start_matches("provider_")
                .to_ascii_uppercase();

            let mut next_idx: u32 = 1;
            let mut needed = sup.capacity - current_count;
            while needed > 0 && next_idx < 1000 {
                if !used_indices.contains(&next_idx) {
                    let rid = derive_runner_id(&sup.provider_id, &sup.spec_id, next_idx);
                    if !runners.contains_key(&rid) {
                        let rec = RunnerRecord {
                            runner_id: rid.clone(),
                            provider_id: sup.provider_id.clone(),
                            spec_id: sup.spec_id.clone(),
                            display_name: format!("{vendor_short} · {} #{next_idx:02}", sup.spec_id),
                            gitea_runner_name: format!("rm-{rid}"),
                            labels: labels.clone(),
                            admin_enabled: true,
                            registration_state: "pending".to_string(),
                            daemon_state: "offline".to_string(),
                            matrix_state: "offline".to_string(),
                            constrained_reason: None,
                            os: os.clone(),
                            arch: arch.clone(),
                            index: next_idx,
                            pool_id: sup.pool_id.clone(),
                            managed: true,
                            acquire_timeout_seconds: cfg.default_acquire_timeout_seconds,
                            max_exec_seconds: cfg.default_max_exec_seconds,
                            active_allocation_id: None,
                            last_error: None,
                            updated_at: now.to_string(),
                        };
                        outcome.to_create.push(rec);
                        needed -= 1;
                    }
                }
                next_idx += 1;
            }
        }
    }

    // 3. Compute live shared-pool occupancy (max of provider authoritative count and cluster busy runners)
    let mut busy_by_pool: HashMap<(String, String), usize> = HashMap::new();
    for r in runners.values() {
        if is_busy_runner(r) {
            if let Some(ref pool_id) = r.pool_id {
                *busy_by_pool.entry((r.provider_id.clone(), pool_id.clone())).or_insert(0) += 1;
            }
        }
    }

    let mut pool_occupied: HashMap<(String, String), (usize, usize, String)> = HashMap::new();
    for ((pid, pool_id), snap) in shared_pools {
        let prov_occ = snap.active + snap.reserved;
        let cluster_occ = busy_by_pool.get(&(pid.clone(), pool_id.clone())).copied().unwrap_or(0);
        let occ = prov_occ.max(cluster_occ);
        let label = if snap.name.is_empty() {
            pool_id.clone()
        } else {
            snap.name.clone()
        };
        pool_occupied.insert((pid.clone(), pool_id.clone()), (occ, snap.limit, label));
    }

    // 4. Reconcile state & scale-down per (provider_id, spec_id)
    let mut by_spec: HashMap<(String, String), Vec<String>> = HashMap::new();
    for r in runners.values() {
        by_spec
            .entry((r.provider_id.clone(), r.spec_id.clone()))
            .or_default()
            .push(r.runner_id.clone());
    }

    for ((pid, sid), mut ids) in by_spec {
        ids.sort_by(|a, b| {
            let ia = runners.get(a).map(|r| r.index).unwrap_or(999);
            let ib = runners.get(b).map(|r| r.index).unwrap_or(999);
            ia.cmp(&ib).then_with(|| a.cmp(b))
        });

        let provider_online = active_providers.contains(&pid);
        let supply = supply_map.get(&(pid.clone(), sid.clone()));

        // Case A: Provider is offline -> keep runner identities, mark offline (Gray)
        if !provider_online {
            for rid in ids {
                if let Some(r) = runners.get_mut(&rid) {
                    let (next_daemon, next_matrix, reason) = if is_busy_runner(r) {
                        ("draining", "busy", Some("厂商域离线，等待当前任务完成".to_string()))
                    } else {
                        ("offline_supply", "offline", Some("厂商域当前离线".to_string()))
                    };
                    if apply_state(r, next_daemon, next_matrix, reason, now) {
                        outcome.changed.push(rid);
                    }
                }
            }
            continue;
        }

        // Case B: Provider is online, but spec was deleted -> drain busy, remove idle
        let Some(sup) = supply else {
            for rid in ids {
                if let Some(r) = runners.get_mut(&rid) {
                    if is_busy_runner(r) {
                        if apply_state(r, "draining", "busy", Some("规格已移除，等待当前任务结束".to_string()), now) {
                            outcome.changed.push(rid);
                        }
                    } else {
                        outcome.to_remove.push(rid);
                    }
                }
            }
            continue;
        };

        // Case C: Scale-down excess runners when existing > spec.capacity
        let target_capacity = sup.capacity;
        let mut keep_ids = ids.clone();
        if keep_ids.len() > target_capacity {
            // Keep busy runners first, then lowest index
            keep_ids.sort_by(|a, b| {
                let ba = runners.get(a).map(is_busy_runner).unwrap_or(false);
                let bb = runners.get(b).map(is_busy_runner).unwrap_or(false);
                bb.cmp(&ba)
                    .then_with(|| {
                        let ia = runners.get(a).map(|r| r.index).unwrap_or(999);
                        let ib = runners.get(b).map(|r| r.index).unwrap_or(999);
                        ia.cmp(&ib)
                    })
                    .then_with(|| a.cmp(b))
            });
            let excess: Vec<String> = keep_ids.split_off(target_capacity);
            for rid in excess {
                if let Some(r) = runners.get_mut(&rid) {
                    if is_busy_runner(r) {
                        if apply_state(r, "draining", "busy", Some("规格缩容排空中，任务完成后退出".to_string()), now) {
                            outcome.changed.push(rid);
                        }
                    } else {
                        outcome.to_remove.push(rid);
                    }
                }
            }
        }

        // Case D: Evaluate supply admission & shared pool constraint for kept runners
        let can_supply = sup.provider_enabled && sup.spec_enabled && sup.allocatable;
        let hard_stop = sup.supply_stage == "hard_limit";

        if !can_supply {
            let offline_reason = if !sup.provider_enabled {
                "厂商供给已停用".to_string()
            } else if !sup.spec_enabled {
                "规格供给已关闭".to_string()
            } else if let Some(ref ar) = sup.allocatable_reason {
                ar.clone()
            } else {
                format!("供给不可分配 ({})", sup.supply_stage)
            };
            for rid in keep_ids {
                if let Some(r) = runners.get_mut(&rid) {
                    if hard_stop {
                        if let Some(ref alloc_id) = r.active_allocation_id {
                            outcome.hard_stop_allocations.push((rid.clone(), alloc_id.clone()));
                        }
                    }
                    let (next_daemon, next_matrix, reason) = if is_busy_runner(r) && !hard_stop {
                        ("draining", "busy", Some(offline_reason.clone()))
                    } else if !r.admin_enabled {
                        ("offline", "offline", Some("运行器已停用".to_string()))
                    } else {
                        ("offline_supply", "offline", Some(offline_reason.clone()))
                    };
                    if apply_state(r, next_daemon, next_matrix, reason, now) {
                        outcome.changed.push(rid);
                    }
                }
            }
            continue;
        }

        // Check shared concurrency pool status for this spec
        let shared_pool_block: Option<String> = sup.pool_id.as_ref().and_then(|pool_id| {
            pool_occupied.get(&(pid.clone(), pool_id.clone())).and_then(|(occ, lim, label)| {
                if *occ >= *lim {
                    Some(format!("{label} 已满 ({occ}/{lim})"))
                } else {
                    None
                }
            })
        });

        for rid in keep_ids {
            if let Some(r) = runners.get_mut(&rid) {
                if !r.admin_enabled {
                    let (nd, nm, rs) = if is_busy_runner(r) {
                        ("draining", "busy", Some("运行器排空中".to_string()))
                    } else {
                        ("offline", "offline", Some("运行器已停用".to_string()))
                    };
                    if apply_state(r, nd, nm, rs, now) {
                        outcome.changed.push(rid);
                    }
                    continue;
                }
                if r.registration_state != "registered" {
                    if cfg.runner_mode == "native" && r.provider_id == "provider_local" {
                        outcome.to_register.push(rid.clone());
                    }
                    let rs = r.last_error.clone().or_else(|| Some("等待 Gitea 注册".to_string()));
                    if apply_state(r, "offline", "offline", rs, now) {
                        outcome.changed.push(rid);
                    }
                    continue;
                }
                if is_busy_runner(r) {
                    if apply_state(r, "online_busy", "busy", None, now) {
                        outcome.changed.push(rid);
                    }
                    continue;
                }
                if let Some(ref block_reason) = shared_pool_block {
                    if apply_state(r, "constrained", "constrained", Some(block_reason.clone()), now) {
                        outcome.changed.push(rid);
                    }
                } else if apply_state(r, "online_idle", "idle", None, now) {
                    outcome.changed.push(rid);
                }
            }
        }
    }

    outcome.changed.sort();
    outcome.changed.dedup();
    outcome
}

fn apply_state(
    r: &mut RunnerRecord,
    daemon_state: &str,
    matrix_state: &str,
    constrained_reason: Option<String>,
    now: &str,
) -> bool {
    if r.daemon_state != daemon_state
        || r.matrix_state != matrix_state
        || r.constrained_reason != constrained_reason
    {
        r.daemon_state = daemon_state.to_string();
        r.matrix_state = matrix_state.to_string();
        r.constrained_reason = constrained_reason;
        r.updated_at = now.to_string();
        true
    } else {
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_runner(id: &str, pid: &str, sid: &str, idx: u32, state: &str) -> RunnerRecord {
        RunnerRecord {
            runner_id: id.into(),
            provider_id: pid.into(),
            spec_id: sid.into(),
            display_name: id.into(),
            gitea_runner_name: format!("rm-{id}"),
            labels: vec!["linux".into(), "linux-x64".into()],
            admin_enabled: true,
            registration_state: "registered".into(),
            daemon_state: state.into(),
            matrix_state: if state == "online_busy" { "busy".into() } else { "idle".into() },
            constrained_reason: None,
            os: "linux".into(),
            arch: "x64".into(),
            index: idx,
            pool_id: None,
            managed: true,
            acquire_timeout_seconds: 300,
            max_exec_seconds: 7200,
            active_allocation_id: if state == "online_busy" { Some("alloc-1".into()) } else { None },
            last_error: None,
            updated_at: "2026-12-03T00:00:00Z".into(),
        }
    }

    fn mk_supply(pid: &str, sid: &str, os: &str, arch: &str, cap: usize, pool_id: Option<&str>) -> SpecSupply {
        SpecSupply {
            provider_id: pid.into(),
            provider_display_name: pid.into(),
            spec_id: sid.into(),
            os: os.into(),
            arch: arch.into(),
            gpu: None,
            provider_enabled: true,
            spec_enabled: true,
            allocatable: true,
            supply_stage: "healthy".into(),
            allocatable_reason: None,
            capacity: cap,
            active_count: 0,
            pool_id: pool_id.map(ToString::to_string),
        }
    }

    #[test]
    fn auto_creates_target_runners_from_empty_pool_idempotently() {
        let mut runners = HashMap::new();
        let active = HashSet::from(["provider_cnb".to_string()]);
        let mut supply = HashMap::new();
        supply.insert(
            ("provider_cnb".into(), "linux-x64".into()),
            mk_supply("provider_cnb", "linux-x64", "linux", "x64", 2, None),
        );
        let pools = HashMap::new();
        let cfg = ClusterConfig::default();

        let out = reconcile_runners(&mut runners, &active, &supply, &pools, &cfg, "2026-12-03T01:00:00Z");
        assert_eq!(out.to_create.len(), 2);
        assert_eq!(out.to_create[0].runner_id, "runner-cnb-linux-x64-01");
        assert_eq!(out.to_create[1].runner_id, "runner-cnb-linux-x64-02");

        // Register them and re-reconcile -> zero duplicates
        for mut r in out.to_create {
            r.registration_state = "registered".into();
            runners.insert(r.runner_id.clone(), r);
        }
        let out2 = reconcile_runners(&mut runners, &active, &supply, &pools, &cfg, "2026-12-03T01:00:01Z");
        assert!(out2.to_create.is_empty());
        assert!(out2.to_remove.is_empty());
        assert_eq!(runners["runner-cnb-linux-x64-01"].matrix_state, "idle");
        assert_eq!(runners["runner-cnb-linux-x64-02"].matrix_state, "idle");
    }

    #[test]
    fn scales_down_idle_first_and_drains_busy_runner() {
        let mut runners = HashMap::new();
        runners.insert("runner-a-linux-x64-01".into(), mk_runner("runner-a-linux-x64-01", "provider_a", "linux-x64", 1, "online_idle"));
        runners.insert("runner-a-linux-x64-02".into(), mk_runner("runner-a-linux-x64-02", "provider_a", "linux-x64", 2, "online_busy"));
        runners.insert("runner-a-linux-x64-03".into(), mk_runner("runner-a-linux-x64-03", "provider_a", "linux-x64", 3, "online_idle"));

        let active = HashSet::from(["provider_a".to_string()]);
        let mut supply = HashMap::new();
        supply.insert(
            ("provider_a".into(), "linux-x64".into()),
            mk_supply("provider_a", "linux-x64", "linux", "x64", 2, None),
        );
        let pools = HashMap::new();
        let cfg = ClusterConfig::default();

        let out = reconcile_runners(&mut runners, &active, &supply, &pools, &cfg, "2026-12-03T01:00:00Z");
        assert_eq!(out.to_remove, vec!["runner-a-linux-x64-03".to_string()]);
        assert_eq!(runners["runner-a-linux-x64-02"].daemon_state, "online_busy");
        assert_eq!(runners["runner-a-linux-x64-01"].daemon_state, "online_idle");
    }

    #[test]
    fn shared_pool_constrains_sibling_specs_and_recovers_on_release() {
        let mut runners = HashMap::new();
        let mut r_lin = mk_runner("runner-azure-pipelines-linux-x64-01", "provider_azure_pipelines", "linux-x64", 1, "online_busy");
        r_lin.pool_id = Some("azure-hosted-free".into());
        let mut r_win = mk_runner("runner-azure-pipelines-windows-x64-01", "provider_azure_pipelines", "windows-x64", 1, "online_idle");
        r_win.os = "windows".into();
        r_win.pool_id = Some("azure-hosted-free".into());
        let mut r_mac = mk_runner("runner-azure-pipelines-macos-arm64-01", "provider_azure_pipelines", "macos-arm64", 1, "online_idle");
        r_mac.os = "macos".into();
        r_mac.arch = "arm64".into();
        r_mac.pool_id = Some("azure-hosted-free".into());

        runners.insert(r_lin.runner_id.clone(), r_lin);
        runners.insert(r_win.runner_id.clone(), r_win);
        runners.insert(r_mac.runner_id.clone(), r_mac);

        let active = HashSet::from(["provider_azure_pipelines".to_string()]);
        let mut supply = HashMap::new();
        supply.insert(("provider_azure_pipelines".into(), "linux-x64".into()), mk_supply("provider_azure_pipelines", "linux-x64", "linux", "x64", 1, Some("azure-hosted-free")));
        supply.insert(("provider_azure_pipelines".into(), "windows-x64".into()), mk_supply("provider_azure_pipelines", "windows-x64", "windows", "x64", 1, Some("azure-hosted-free")));
        supply.insert(("provider_azure_pipelines".into(), "macos-arm64".into()), mk_supply("provider_azure_pipelines", "macos-arm64", "macos", "arm64", 1, Some("azure-hosted-free")));

        let mut pools = HashMap::new();
        pools.insert(
            ("provider_azure_pipelines".into(), "azure-hosted-free".into()),
            SharedPoolSnapshot {
                pool_id: "azure-hosted-free".into(),
                name: "Microsoft-hosted 共享并发".into(),
                limit: 1,
                active: 1,
                reserved: 0,
                spec_ids: vec!["linux-x64".into(), "macos-arm64".into(), "windows-x64".into()],
            },
        );
        let cfg = ClusterConfig::default();

        reconcile_runners(&mut runners, &active, &supply, &pools, &cfg, "2026-12-03T01:00:00Z");
        assert_eq!(runners["runner-azure-pipelines-linux-x64-01"].matrix_state, "busy");
        assert_eq!(runners["runner-azure-pipelines-windows-x64-01"].matrix_state, "constrained");
        assert_eq!(runners["runner-azure-pipelines-macos-arm64-01"].matrix_state, "constrained");
        assert!(runners["runner-azure-pipelines-windows-x64-01"].constrained_reason.is_some());

        // Release slot -> sibling runners recover to idle
        runners.get_mut("runner-azure-pipelines-linux-x64-01").unwrap().daemon_state = "online_idle".into();
        runners.get_mut("runner-azure-pipelines-linux-x64-01").unwrap().active_allocation_id = None;
        pools.get_mut(&("provider_azure_pipelines".into(), "azure-hosted-free".into())).unwrap().active = 0;

        reconcile_runners(&mut runners, &active, &supply, &pools, &cfg, "2026-12-03T01:01:00Z");
        assert_eq!(runners["runner-azure-pipelines-linux-x64-01"].matrix_state, "idle");
        assert_eq!(runners["runner-azure-pipelines-windows-x64-01"].matrix_state, "idle");
        assert_eq!(runners["runner-azure-pipelines-macos-arm64-01"].matrix_state, "idle");
    }

    #[test]
    fn preserves_identities_on_provider_offline_and_restores_on_recovery() {
        let mut runners = HashMap::new();
        runners.insert("runner-a-linux-x64-01".into(), mk_runner("runner-a-linux-x64-01", "provider_a", "linux-x64", 1, "online_idle"));
        let empty_active = HashSet::new();
        let empty_supply = HashMap::new();
        let pools = HashMap::new();
        let cfg = ClusterConfig::default();

        let out = reconcile_runners(&mut runners, &empty_active, &empty_supply, &pools, &cfg, "2026-12-03T01:00:00Z");
        assert!(out.to_remove.is_empty());
        assert_eq!(runners["runner-a-linux-x64-01"].matrix_state, "offline");
        assert_eq!(runners["runner-a-linux-x64-01"].daemon_state, "offline_supply");

        let active = HashSet::from(["provider_a".to_string()]);
        let mut supply = HashMap::new();
        supply.insert(("provider_a".into(), "linux-x64".into()), mk_supply("provider_a", "linux-x64", "linux", "x64", 1, None));
        reconcile_runners(&mut runners, &active, &supply, &pools, &cfg, "2026-12-03T01:01:00Z");
        assert_eq!(runners["runner-a-linux-x64-01"].matrix_state, "idle");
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

    #[test]
    fn hard_limit_plans_immediate_force_release_while_soft_limit_drains() {
        let mut runners = HashMap::new();
        let mut busy = mk_runner("runner-cnb-linux-x64-01", "provider_cnb", "linux-x64", 1, "online_busy");
        busy.active_allocation_id = Some("alloc-busy-1".into());
        let idle = mk_runner("runner-cnb-linux-x64-02", "provider_cnb", "linux-x64", 2, "online_idle");
        runners.insert(busy.runner_id.clone(), busy);
        runners.insert(idle.runner_id.clone(), idle);

        let active = HashSet::from(["provider_cnb".to_string()]);
        let mut sup = mk_supply("provider_cnb", "linux-x64", "linux", "x64", 2, None);
        sup.allocatable = false;
        sup.supply_stage = "soft_limit".into();
        sup.allocatable_reason = Some("接近软限".into());
        let mut supply = HashMap::new();
        supply.insert(("provider_cnb".into(), "linux-x64".into()), sup.clone());
        let pools = HashMap::new();
        let cfg = ClusterConfig::default();

        // Soft limit -> busy runner drains, no forced release
        let soft_out = reconcile_runners(&mut runners, &active, &supply, &pools, &cfg, "2026-12-06T01:00:00Z");
        assert!(soft_out.hard_stop_allocations.is_empty());
        assert_eq!(runners["runner-cnb-linux-x64-01"].daemon_state, "draining");
        assert_eq!(runners["runner-cnb-linux-x64-02"].daemon_state, "offline_supply");

        // Hard limit -> busy runner transitions offline_supply AND schedules forced release
        sup.supply_stage = "hard_limit".into();
        sup.allocatable_reason = Some("触及硬止损红线".into());
        supply.insert(("provider_cnb".into(), "linux-x64".into()), sup);

        let hard_out = reconcile_runners(&mut runners, &active, &supply, &pools, &cfg, "2026-12-06T01:01:00Z");
        assert_eq!(
            hard_out.hard_stop_allocations,
            vec![("runner-cnb-linux-x64-01".to_string(), "alloc-busy-1".to_string())]
        );
        assert_eq!(runners["runner-cnb-linux-x64-01"].daemon_state, "offline_supply");
        assert_eq!(runners["runner-cnb-linux-x64-01"].matrix_state, "offline");
    }

    #[test]
    fn stability_stress_hard_limit_soft_limit_and_recovery_oscillation() {
        let mut runners = HashMap::new();
        for i in 1..=50u32 {
            let rid = format!("runner-cnb-linux-x64-{i:02}");
            let mut r = mk_runner(&rid, "provider_cnb", "linux-x64", i, if i <= 25 { "online_busy" } else { "online_idle" });
            if i <= 25 {
                r.active_allocation_id = Some(format!("alloc-{i:02}"));
            }
            runners.insert(rid, r);
        }

        let active = HashSet::from(["provider_cnb".to_string()]);
        let pools = HashMap::new();
        let cfg = ClusterConfig::default();

        for round in 0..50u32 {
            let mut sup = mk_supply("provider_cnb", "linux-x64", "linux", "x64", 50, None);
            match round % 3 {
                0 => {
                    sup.allocatable = true;
                    sup.supply_stage = "healthy".into();
                }
                1 => {
                    sup.allocatable = false;
                    sup.supply_stage = "soft_limit".into();
                }
                _ => {
                    sup.allocatable = false;
                    sup.supply_stage = "hard_limit".into();
                }
            }
            let mut supply = HashMap::new();
            supply.insert(("provider_cnb".into(), "linux-x64".into()), sup);

            let out = reconcile_runners(&mut runners, &active, &supply, &pools, &cfg, "2026-12-06T02:00:00Z");
            assert!(out.to_create.is_empty());
            assert!(out.to_remove.is_empty());
            match round % 3 {
                0 => {
                    assert!(out.hard_stop_allocations.is_empty());
                    assert_eq!(
                        runners.values().filter(|r| r.active_allocation_id.is_some()).count(),
                        25
                    );
                }
                1 => {
                    assert!(out.hard_stop_allocations.is_empty());
                    assert_eq!(
                        runners.values().filter(|r| r.daemon_state == "draining").count(),
                        25
                    );
                }
                _ => {
                    assert_eq!(out.hard_stop_allocations.len(), 25);
                    assert!(runners.values().all(|r| r.daemon_state == "offline_supply" && r.matrix_state == "offline"));
                }
            }
        }
    }

    #[test]
    fn r13_reconcile_plans_to_register_for_existing_unfinished_local_runners() {
        let mut cfg = ClusterConfig::default();
        cfg.runner_mode = "native".into();
        let active: HashSet<String> = ["provider_local".into()].into_iter().collect();
        let mut supply = HashMap::new();
        supply.insert(
            ("provider_local".into(), "linux-arm64".into()),
            SpecSupply {
                provider_id: "provider_local".into(),
                provider_display_name: "Local".into(),
                spec_id: "linux-arm64".into(),
                os: "linux".into(),
                arch: "arm64".into(),
                gpu: None,
                provider_enabled: true,
                spec_enabled: true,
                allocatable: true,
                supply_stage: "healthy".into(),
                allocatable_reason: None,
                capacity: 1,
                active_count: 0,
                pool_id: None,
            },
        );
        let pools = HashMap::new();
        let mut runners = HashMap::new();
        runners.insert(
            "runner-local-linux-arm64-01".into(),
            RunnerRecord {
                runner_id: "runner-local-linux-arm64-01".into(),
                provider_id: "provider_local".into(),
                spec_id: "linux-arm64".into(),
                display_name: "LOCAL #01".into(),
                gitea_runner_name: "rm-runner-local-linux-arm64-01".into(),
                labels: vec!["linux".into(), "linux-arm64".into()],
                admin_enabled: true,
                registration_state: "failed".into(),
                daemon_state: "error".into(),
                matrix_state: "offline".into(),
                constrained_reason: Some("自动注册失败".into()),
                os: "linux".into(),
                arch: "arm64".into(),
                index: 1,
                pool_id: None,
                managed: true,
                acquire_timeout_seconds: 300,
                max_exec_seconds: 7200,
                active_allocation_id: None,
                last_error: Some("bad binary".into()),
                updated_at: "2026-12-06T00:00:00Z".into(),
            },
        );

        // Round 1 & Round 2: while registration_state != "registered", to_register MUST keep firing
        for _ in 0..2 {
            let out = reconcile_runners(&mut runners, &active, &supply, &pools, &cfg, "2026-12-06T02:00:00Z");
            assert!(out.to_create.is_empty());
            assert_eq!(out.to_register, vec!["runner-local-linux-arm64-01".to_string()]);
        }

        // Once registered, to_register becomes empty and runner converges to online_idle
        runners.get_mut("runner-local-linux-arm64-01").unwrap().registration_state = "registered".into();
        let out_done = reconcile_runners(&mut runners, &active, &supply, &pools, &cfg, "2026-12-06T02:01:00Z");
        assert!(out_done.to_register.is_empty());
        assert_eq!(runners["runner-local-linux-arm64-01"].daemon_state, "online_idle");
    }
}
