"""Pure compute state model, quota evaluation, and settings schema for provider_blacksmith.

Exposes Blacksmith managed runners (Apple Silicon M4 macOS, Windows Server 2025 x64,
Ubuntu 24.04 x64 / ARM64) sharing the 3,000 free x64-2vCPU-equivalent minutes/month
allowance (no credit card required), with zero upper-layer consumer coupling.
"""

from __future__ import annotations

from copy import deepcopy
from datetime import datetime, timezone
from typing import Any


PROVIDER_ID = "provider_blacksmith"

ACTIVE_RESOURCE_STATES = frozenset({"creating", "starting", "ready", "stopping", "releasing"})
TERMINAL_RESOURCE_STATES = frozenset({"released", "failed"})

STAGE_SEVERITY = {
    "healthy": 0,
    "soft_limit": 1,
    "blocked": 2,
    "hard_limit": 3,
}

DEFAULT_FREE_MINUTES = 3000.0

# Blacksmith official x64-2vCPU equivalent minute multipliers
RUNNER_LABEL_MULTIPLIERS = {
    "blacksmith-6vcpu-macos-latest": 20.0,
    "blacksmith-6vcpu-macos-15": 20.0,
    "blacksmith-12vcpu-macos-latest": 40.0,
    "blacksmith-2vcpu-windows-2025": 2.0,
    "blacksmith-4vcpu-windows-2025": 4.0,
    "blacksmith-2vcpu-ubuntu-2404": 1.0,
    "blacksmith-4vcpu-ubuntu-2404": 2.0,
    "blacksmith-2vcpu-ubuntu-2404-arm": 0.625,
    "blacksmith-4vcpu-ubuntu-2404-arm": 1.25,
}


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def next_month_reset_iso(now: datetime | None = None) -> str:
    dt = now or datetime.now(timezone.utc)
    if dt.month == 12:
        nxt = datetime(dt.year + 1, 1, 1, tzinfo=timezone.utc)
    else:
        nxt = datetime(dt.year, dt.month + 1, 1, tzinfo=timezone.utc)
    return nxt.isoformat().replace("+00:00", "Z")


def mask_secret_hint(secret: str) -> str:
    if len(secret) >= 4:
        return f"••••{secret[-4:]}"
    if secret:
        return "••••"
    return ""


def default_config() -> dict[str, Any]:
    return {
        "display_name": "Blacksmith",
        "enabled": True,
        "api_base": "https://api.github.com",
        "repo_slug": "CurioForges/runner",
        "workflow_file": "blacksmith-runner.yml",
        "branch": "main",
        "github_token": "",
        "quota_policy": "strict_free",
        "monthly_free_minutes": 3000,
        "minutes_soft_remaining": 200,
        "minutes_hard_remaining": 40,
    }


def default_specs() -> dict[str, dict[str, Any]]:
    now = utc_now()
    return {
        "macos-arm64": {
            "spec_id": "macos-arm64",
            "display_name": "Blacksmith Apple M4 (6 vCPU / macOS ARM64)",
            "runner_label": "blacksmith-6vcpu-macos-latest",
            "minute_multiplier": 20.0,
            "enabled": True,
            "allocatable": False,
            "supply_stage": "blocked",
            "allocatable_reason": "unconfigured",
            "capacity": 2,
            "active_count": 0,
            "os": "macos",
            "arch": "arm64",
            "lifecycle_mode": "ephemeral",
            "execution_protocols": ["workflow_dispatch"],
            "hardware": {"cpu_cores": 6, "memory_mb": 14336, "disk_gb": 100, "gpu": None},
            "boot_timeout_seconds": 90,
            "capabilities": {"stoppable": False, "persistent_workspace": False},
            "updated_at": now,
        },
        "windows-x64": {
            "spec_id": "windows-x64",
            "display_name": "Blacksmith Windows Server 2025 (2 vCPU / x64)",
            "runner_label": "blacksmith-2vcpu-windows-2025",
            "minute_multiplier": 2.0,
            "enabled": True,
            "allocatable": False,
            "supply_stage": "blocked",
            "allocatable_reason": "unconfigured",
            "capacity": 2,
            "active_count": 0,
            "os": "windows",
            "arch": "x64",
            "lifecycle_mode": "ephemeral",
            "execution_protocols": ["workflow_dispatch"],
            "hardware": {"cpu_cores": 2, "memory_mb": 8192, "disk_gb": 100, "gpu": None},
            "boot_timeout_seconds": 90,
            "capabilities": {"stoppable": False, "persistent_workspace": False},
            "updated_at": now,
        },
        "linux-x64": {
            "spec_id": "linux-x64",
            "display_name": "Blacksmith Ubuntu 24.04 (2 vCPU / x64)",
            "runner_label": "blacksmith-2vcpu-ubuntu-2404",
            "minute_multiplier": 1.0,
            "enabled": True,
            "allocatable": False,
            "supply_stage": "blocked",
            "allocatable_reason": "unconfigured",
            "capacity": 4,
            "active_count": 0,
            "os": "linux",
            "arch": "x64",
            "lifecycle_mode": "ephemeral",
            "execution_protocols": ["workflow_dispatch"],
            "hardware": {"cpu_cores": 2, "memory_mb": 8192, "disk_gb": 100, "gpu": None},
            "boot_timeout_seconds": 60,
            "capabilities": {"stoppable": False, "persistent_workspace": False},
            "updated_at": now,
        },
        "linux-arm64": {
            "spec_id": "linux-arm64",
            "display_name": "Blacksmith Ubuntu 24.04 (2 vCPU / ARM64)",
            "runner_label": "blacksmith-2vcpu-ubuntu-2404-arm",
            "minute_multiplier": 0.625,
            "enabled": True,
            "allocatable": False,
            "supply_stage": "blocked",
            "allocatable_reason": "unconfigured",
            "capacity": 4,
            "active_count": 0,
            "os": "linux",
            "arch": "arm64",
            "lifecycle_mode": "ephemeral",
            "execution_protocols": ["workflow_dispatch"],
            "hardware": {"cpu_cores": 2, "memory_mb": 8192, "disk_gb": 100, "gpu": None},
            "boot_timeout_seconds": 60,
            "capabilities": {"stoppable": False, "persistent_workspace": False},
            "updated_at": now,
        },
    }


def default_quota() -> dict[str, Any]:
    return {
        "status": "unknown",
        "dimensions": [],
        "observed_at": utc_now(),
    }


def is_configured(cfg: dict[str, Any]) -> bool:
    return bool(
        str(cfg.get("github_token") or "").strip()
        and str(cfg.get("repo_slug") or "").strip()
        and str(cfg.get("workflow_file") or "").strip()
    )


def _parse_iso(ts: str | None) -> datetime | None:
    if not ts or not isinstance(ts, str):
        return None
    try:
        return datetime.fromisoformat(ts.replace("Z", "+00:00"))
    except ValueError:
        return None


def _multiplier_for_run(run: dict[str, Any], specs: dict[str, dict[str, Any]]) -> float:
    title = str(run.get("display_title") or run.get("name") or "").lower()
    for label, mult in RUNNER_LABEL_MULTIPLIERS.items():
        if label in title:
            return mult
    for sid, spec in specs.items():
        if sid in title:
            return float(spec.get("minute_multiplier") or 1.0)
    if "macos" in title:
        return 20.0
    if "windows" in title:
        return 2.0
    if "arm" in title:
        return 0.625
    return 1.0


def build_quota_from_runs(
    runs: list[dict[str, Any]],
    cfg: dict[str, Any],
    specs: dict[str, dict[str, Any]] | None = None,
    *,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Compute monthly Blacksmith x64-2vCPU-equivalent minutes from GitHub Actions runs."""
    dt_now = now or datetime.now(timezone.utc)
    month_start = datetime(dt_now.year, dt_now.month, 1, tzinfo=timezone.utc)
    spec_map = specs or {}
    all_spec_ids = sorted(spec_map.keys())

    used_eq_minutes = 0.0
    for run in runs:
        if not isinstance(run, dict):
            continue
        created = _parse_iso(run.get("run_started_at") or run.get("created_at"))
        if not created or created < month_start:
            continue
        updated = _parse_iso(run.get("updated_at")) or dt_now
        secs = max(0.0, (updated - created).total_seconds())
        # GitHub/Blacksmith bill per whole minute (minimum 1 minute once started)
        if str(run.get("status") or "").lower() in ("completed", "in_progress") and secs > 0:
            billed_min = max(1.0, (secs + 59.0) // 60.0)
            mult = _multiplier_for_run(run, spec_map)
            used_eq_minutes += billed_min * mult

    limit = float(cfg.get("monthly_free_minutes") or DEFAULT_FREE_MINUTES)
    used_eq_minutes = round(used_eq_minutes, 2)
    remaining = round(max(0.0, limit - used_eq_minutes), 2)

    return {
        "status": "authoritative",
        "observed_at": utc_now(),
        "dimensions": [
            {
                "name": "blacksmith_free_minutes",
                "unit": "x64-2vcpu-min",
                "spec_ids": all_spec_ids,
                "limit": limit,
                "used": used_eq_minutes,
                "remaining": remaining,
                "reset_at": next_month_reset_iso(dt_now),
                "soft_limit_remaining": float(cfg.get("minutes_soft_remaining", 200)),
                "hard_limit_remaining": float(cfg.get("minutes_hard_remaining", 40)),
                "source": "github_actions_runs",
            }
        ],
    }


def build_settings_schema() -> dict[str, Any]:
    return {
        "schema_version": "1.0",
        "domain_id": PROVIDER_ID,
        "group_title": "Blacksmith",
        "description": "通过 GitHub Actions 触发 Blacksmith 托管运行器（每月 3,000 免费 x64-2vCPU 分钟，免信用卡，Apple M4 按 20× 折算约 150 分钟/月）。",
        "order": 25,
        "sections": [
            {
                "section_id": "connection",
                "title": "GitHub Actions 桥接配置",
                "description": "需先在 https://app.blacksmith.sh 为仓库所在组织安装 Blacksmith GitHub App。",
                "fields": [
                    {
                        "key": "enabled",
                        "widget": "toggle",
                        "label": "启用 Blacksmith 厂商供给",
                        "required": True,
                    },
                    {
                        "key": "display_name",
                        "widget": "text",
                        "label": "厂商显示名称",
                        "max_length": 64,
                        "required": True,
                    },
                    {
                        "key": "repo_slug",
                        "widget": "text",
                        "label": "GitHub 桥接仓库（owner/repo）",
                        "placeholder": "CurioForges/runner",
                        "max_length": 120,
                        "required": True,
                    },
                    {
                        "key": "workflow_file",
                        "widget": "text",
                        "label": "Workflow 文件名",
                        "placeholder": "blacksmith-runner.yml",
                        "max_length": 120,
                        "required": True,
                    },
                    {
                        "key": "branch",
                        "widget": "text",
                        "label": "触发分支",
                        "placeholder": "main",
                        "max_length": 80,
                        "required": True,
                    },
                    {
                        "key": "github_token",
                        "widget": "secret",
                        "label": "GitHub Personal Access Token",
                        "description": "需要对应仓库的 actions:write 权限；回读脱敏、留空保原值。",
                        "placeholder": "输入 GitHub PAT (ghp_... / gho_...)",
                        "required": True,
                    },
                ],
            },
            {
                "section_id": "thresholds",
                "title": "免费额度保护水位线",
                "description": "所有规格共享每月 3,000 x64-2vCPU 等效分钟，耗尽前自动停止新任务。",
                "fields": [
                    {
                        "key": "quota_policy",
                        "widget": "select",
                        "label": "免费额度保护策略",
                        "options": [
                            {"value": "strict_free", "label": "严格免费（未拉取到权威用量即拒绝分配）"},
                            {"value": "estimated_allowed", "label": "允许估算额度准入"},
                        ],
                        "required": True,
                    },
                    {
                        "key": "monthly_free_minutes",
                        "widget": "number",
                        "label": "月度免费等效分钟上限",
                        "unit": "minute",
                        "min": 100,
                        "max": 100000,
                        "step": 100,
                        "integer": True,
                        "required": True,
                    },
                    {
                        "key": "minutes_soft_remaining",
                        "widget": "number",
                        "label": "免费分钟软限余量",
                        "unit": "minute",
                        "min": 0,
                        "max": 10000,
                        "step": 20,
                        "integer": True,
                        "required": True,
                    },
                    {
                        "key": "minutes_hard_remaining",
                        "widget": "number",
                        "label": "免费分钟硬止损余量",
                        "unit": "minute",
                        "min": 0,
                        "max": 10000,
                        "step": 10,
                        "integer": True,
                        "required": True,
                    },
                ],
            },
        ],
    }


def validate_config_update(current: dict[str, Any], incoming: Any) -> dict[str, Any]:
    if not isinstance(incoming, dict):
        raise ValueError("values 必须为对象")

    next_cfg = deepcopy(current)
    if "enabled" in incoming:
        if not isinstance(incoming["enabled"], bool):
            raise ValueError("enabled 必须为布尔值")
        next_cfg["enabled"] = incoming["enabled"]

    if "display_name" in incoming:
        val = incoming["display_name"]
        if not isinstance(val, str) or not val.strip() or len(val.strip()) > 64:
            raise ValueError("display_name 必须为 1–64 字符的非空字符串")
        next_cfg["display_name"] = val.strip()

    for key in ("repo_slug", "workflow_file", "branch"):
        if key in incoming:
            val = incoming[key]
            if not isinstance(val, str) or not val.strip() or len(val.strip()) > 120:
                raise ValueError(f"{key} 必须为 1–120 字符的非空字符串")
            next_cfg[key] = val.strip()

    if "github_token" in incoming:
        val = incoming["github_token"]
        if not isinstance(val, str) or len(val.strip()) > 512:
            raise ValueError("github_token 必须为不超过 512 字符的字符串")
        if val.strip():
            next_cfg["github_token"] = val.strip()

    if "quota_policy" in incoming:
        val = incoming["quota_policy"]
        if val not in ("strict_free", "estimated_allowed"):
            raise ValueError("quota_policy 仅支持 strict_free 或 estimated_allowed")
        next_cfg["quota_policy"] = val

    for key, lo, hi in (
        ("monthly_free_minutes", 100, 100000),
        ("minutes_soft_remaining", 0, 10000),
        ("minutes_hard_remaining", 0, 10000),
    ):
        if key in incoming:
            raw = incoming[key]
            if isinstance(raw, bool) or not isinstance(raw, (int, float)) or int(raw) != raw:
                raise ValueError(f"{key} 必须为整数")
            ival = int(raw)
            if not (lo <= ival <= hi):
                raise ValueError(f"{key} 必须在 {lo}–{hi} 之间")
            next_cfg[key] = ival

    if next_cfg["minutes_hard_remaining"] > next_cfg["minutes_soft_remaining"]:
        raise ValueError("硬止损余量不能大于软限余量")

    return next_cfg


def evaluate_dimension_stage(dim: dict[str, Any]) -> tuple[str, str | None]:
    remaining = float(dim.get("remaining", 0))
    hard = float(dim.get("hard_limit_remaining", 0))
    soft = float(dim.get("soft_limit_remaining", 0))
    name = str(dim.get("name") or "quota")

    if remaining <= hard:
        return "hard_limit", f"{name} 触及硬止损红线 (剩余 {remaining:g})"
    if remaining <= soft:
        return "soft_limit", f"{name} 进入软限预警区间 (剩余 {remaining:g})"
    return "healthy", None


def recompute_spec_admission(
    cfg: dict[str, Any],
    quota: dict[str, Any],
    specs: dict[str, dict[str, Any]],
    resources: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    now = utc_now()
    active_by_spec: dict[str, int] = {sid: 0 for sid in specs}
    for res in resources.values():
        if res.get("state") in ACTIVE_RESOURCE_STATES:
            sid = res.get("spec_id")
            if sid in active_by_spec:
                active_by_spec[sid] += 1

    configured = is_configured(cfg)
    quota_status = str(quota.get("status") or "unknown")
    dimensions = quota.get("dimensions") if isinstance(quota.get("dimensions"), list) else []

    any_allocatable = False
    for sid, spec in specs.items():
        spec["active_count"] = active_by_spec.get(sid, 0)
        spec["updated_at"] = now

        if not cfg.get("enabled", True):
            spec["supply_stage"] = "blocked"
            spec["allocatable"] = False
            spec["allocatable_reason"] = "provider_disabled"
            continue
        if not configured:
            spec["supply_stage"] = "blocked"
            spec["allocatable"] = False
            spec["allocatable_reason"] = "unconfigured"
            continue
        if not spec.get("enabled", True):
            spec["supply_stage"] = "blocked"
            spec["allocatable"] = False
            spec["allocatable_reason"] = "spec_disabled"
            continue
        if quota_status == "unknown" or (
            quota_status == "estimated" and cfg.get("quota_policy") == "strict_free"
        ):
            spec["supply_stage"] = "blocked"
            spec["allocatable"] = False
            spec["allocatable_reason"] = "quota_unavailable"
            continue

        worst_stage = "healthy"
        worst_reason: str | None = None
        for dim in dimensions:
            stage, reason = evaluate_dimension_stage(dim)
            if STAGE_SEVERITY[stage] > STAGE_SEVERITY[worst_stage]:
                worst_stage = stage
                worst_reason = reason

        spec["supply_stage"] = worst_stage
        spec["allocatable"] = worst_stage == "healthy"
        spec["allocatable_reason"] = worst_reason
        if spec["allocatable"]:
            any_allocatable = True

    if not cfg.get("enabled", True):
        provider_status = "disabled"
        status_reason = "厂商供给开关已关闭"
    elif not configured:
        provider_status = "degraded"
        status_reason = "请先在设置中配置 GitHub Token 与桥接仓库"
    elif any_allocatable:
        provider_status = "ready"
        status_reason = None
    else:
        provider_status = "degraded"
        status_reason = "所有规格当前均不可分配（请检查免费分钟余量或开关）"

    return {
        "provider_id": PROVIDER_ID,
        "display_name": cfg["display_name"],
        "enabled": bool(cfg["enabled"]),
        "status": provider_status,
        "status_reason": status_reason,
        "updated_at": now,
    }
