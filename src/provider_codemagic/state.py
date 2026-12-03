"""Pure compute state model, monthly M2 quota evaluation, and settings schema for provider_codemagic.

Strictly exposes only the free-tier Apple Silicon macOS M2 spec (`macos-arm64`,
500 free minutes/month on personal accounts, zero credit card required) without
any upper-layer consumer coupling.
"""

from __future__ import annotations

from copy import deepcopy
from datetime import datetime, timezone
from typing import Any


PROVIDER_ID = "provider_codemagic"

ACTIVE_RESOURCE_STATES = frozenset({"creating", "starting", "ready", "stopping", "releasing"})
TERMINAL_RESOURCE_STATES = frozenset({"released", "failed"})

STAGE_SEVERITY = {
    "healthy": 0,
    "soft_limit": 1,
    "blocked": 2,
    "hard_limit": 3,
}

FREE_M2_MINUTES_PER_MONTH = 500.0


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
        "display_name": "Codemagic",
        "enabled": True,
        "api_base": "https://api.codemagic.io",
        "app_id": "",
        "workflow_id": "runnermeld-macos",
        "default_branch": "main",
        "api_token": "",
        "quota_policy": "strict_free",
        "minutes_soft_remaining": 40,
        "minutes_hard_remaining": 10,
    }


def default_specs() -> dict[str, dict[str, Any]]:
    now = utc_now()
    return {
        "macos-arm64": {
            "spec_id": "macos-arm64",
            "display_name": "Codemagic Mac mini M2 (Apple Silicon)",
            "instance_type": "mac_mini_m2",
            "enabled": True,
            "allocatable": False,
            "supply_stage": "blocked",
            "allocatable_reason": "unconfigured",
            "capacity": 1,
            "active_count": 0,
            "os": "macos",
            "arch": "arm64",
            "lifecycle_mode": "ephemeral",
            "execution_protocols": ["build"],
            "hardware": {"cpu_cores": 4, "memory_mb": 8192, "disk_gb": 50, "gpu": None},
            "boot_timeout_seconds": 240,
            "capabilities": {"stoppable": False, "persistent_workspace": False},
            "updated_at": now,
        }
    }


def default_quota() -> dict[str, Any]:
    return {
        "status": "unknown",
        "dimensions": [],
        "observed_at": utc_now(),
    }


def is_configured(cfg: dict[str, Any]) -> bool:
    return bool(str(cfg.get("api_token") or "").strip())


def _parse_iso(ts: Any) -> datetime | None:
    if not isinstance(ts, str) or not ts.strip():
        return None
    try:
        return datetime.fromisoformat(ts.strip().replace("Z", "+00:00"))
    except ValueError:
        return None


def build_quota_from_builds(
    builds: list[dict[str, Any]],
    cfg: dict[str, Any],
    specs: dict[str, dict[str, Any]] | None = None,
    *,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Sum current-month macOS M2 build duration minutes against the 500 free min/month cap."""
    ref_now = now or datetime.now(timezone.utc)
    month_start = datetime(ref_now.year, ref_now.month, 1, tzinfo=timezone.utc)
    all_spec_ids = sorted((specs or {}).keys())

    used_seconds = 0.0
    for b in builds:
        if not isinstance(b, dict):
            continue
        started = _parse_iso(b.get("startedAt") or b.get("createdAt"))
        if not started or started < month_start:
            continue
        finished = _parse_iso(b.get("finishedAt")) or ref_now
        dur = max(0.0, (finished - started).total_seconds())
        used_seconds += dur

    used_min = round(used_seconds / 60.0, 2)
    return {
        "status": "authoritative",
        "dimensions": [
            {
                "name": "codemagic_m2_minutes",
                "scope": "spec" if len(all_spec_ids) == 1 else "provider",
                "spec_id": all_spec_ids[0] if len(all_spec_ids) == 1 else None,
                "spec_ids": all_spec_ids,
                "unit": "minute",
                "limit": FREE_M2_MINUTES_PER_MONTH,
                "used": used_min,
                "remaining": round(max(0.0, FREE_M2_MINUTES_PER_MONTH - used_min), 2),
                "soft_limit_remaining": int(cfg.get("minutes_soft_remaining", 40)),
                "hard_limit_remaining": int(cfg.get("minutes_hard_remaining", 10)),
                "reset_at": next_month_reset_iso(ref_now),
            }
        ],
        "observed_at": utc_now(),
    }


def build_settings_schema() -> dict[str, Any]:
    return {
        "group_title": "Codemagic",
        "group_description": "Apple Silicon macOS M2 专属免费算力（零绑卡每月 1 日刷新 500 分钟，1 并发）",
        "order": 45,
        "sections": [
            {
                "section_id": "connection",
                "title": "Codemagic 接入配置",
                "description": "填写个人 API Token（User Settings -> Integrations -> Codemagic API）；App ID 留空可自动识别。",
                "fields": [
                    {
                        "key": "enabled",
                        "widget": "toggle",
                        "label": "启用 Codemagic 算力供给",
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
                        "key": "app_id",
                        "widget": "text",
                        "label": "应用 ID（app_id，可选）",
                        "description": "留空时自动从 GET /apps 获取首个应用 ID。",
                        "placeholder": "留空自动识别",
                        "max_length": 120,
                        "required": False,
                    },
                    {
                        "key": "workflow_id",
                        "widget": "text",
                        "label": "工作流 ID（workflow_id）",
                        "description": "对应 codemagic.yaml 中声明 mac_mini_m2 的 workflow 名称。",
                        "placeholder": "runnermeld-macos",
                        "max_length": 120,
                        "required": True,
                    },
                    {
                        "key": "default_branch",
                        "widget": "text",
                        "label": "默认分支",
                        "placeholder": "main",
                        "max_length": 80,
                        "required": True,
                    },
                    {
                        "key": "api_token",
                        "widget": "secret",
                        "label": "Codemagic API Token",
                        "description": "直接粘贴 Codemagic 个人 API Token；回读脱敏、留空保原值。",
                        "placeholder": "输入 Codemagic API Token",
                        "required": False,
                    },
                ],
            },
            {
                "section_id": "thresholds",
                "title": "免费 macOS M2 分钟保护水位线",
                "description": "免费池仅用于 Mac mini M2（500 分钟/月，单并发），绝不触碰付费 Linux/Windows 档位。",
                "fields": [
                    {
                        "key": "quota_policy",
                        "widget": "select",
                        "label": "免费额度保护策略",
                        "options": [
                            {"value": "strict_free", "label": "严格免费（未拉取到用量即拒绝分配）"},
                            {"value": "estimated_allowed", "label": "允许估算额度准入"},
                        ],
                        "required": True,
                    },
                    {
                        "key": "minutes_soft_remaining",
                        "widget": "number",
                        "label": "免费分钟软限余量",
                        "unit": "minute",
                        "min": 0,
                        "max": 500,
                        "step": 5,
                        "integer": True,
                        "required": True,
                    },
                    {
                        "key": "minutes_hard_remaining",
                        "widget": "number",
                        "label": "免费分钟硬止损余量",
                        "unit": "minute",
                        "min": 0,
                        "max": 500,
                        "step": 5,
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

    for key in ("app_id", "workflow_id", "default_branch"):
        if key in incoming:
            val = incoming[key]
            if not isinstance(val, str) or len(val.strip()) > 120:
                raise ValueError(f"{key} 必须为不超过 120 字符的字符串")
            next_cfg[key] = val.strip()

    if "api_token" in incoming:
        val = incoming["api_token"]
        if not isinstance(val, str) or len(val.strip()) > 512:
            raise ValueError("api_token 必须为不超过 512 字符的字符串")
        if val.strip():
            next_cfg["api_token"] = val.strip()

    if "quota_policy" in incoming:
        val = incoming["quota_policy"]
        if val not in ("strict_free", "estimated_allowed"):
            raise ValueError("quota_policy 仅支持 strict_free 或 estimated_allowed")
        next_cfg["quota_policy"] = val

    for key in ("minutes_soft_remaining", "minutes_hard_remaining"):
        if key in incoming:
            raw = incoming[key]
            if isinstance(raw, bool) or not isinstance(raw, (int, float)) or int(raw) != raw:
                raise ValueError(f"{key} 必须为整数")
            ival = int(raw)
            if not (0 <= ival <= 500):
                raise ValueError(f"{key} 必须在 0–500 之间")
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


def _parse_iso_dt(ts: Any) -> datetime | None:
    if not isinstance(ts, str) or not ts.strip():
        return None
    try:
        return datetime.fromisoformat(ts.replace("Z", "+00:00"))
    except ValueError:
        return None


def compute_active_minutes(
    resources: dict[str, dict[str, Any]],
    now_dt: datetime | None = None,
) -> float:
    """Compute real-time Codemagic Mac Mini M2 minutes of currently active builds."""
    dt_now = now_dt or datetime.now(timezone.utc)
    total = 0.0
    for res in resources.values():
        if str(res.get("state") or "").lower() not in ACTIVE_RESOURCE_STATES:
            continue
        created = _parse_iso_dt(res.get("created_at"))
        if not created:
            continue
        secs = min(7200.0, max(0.0, (dt_now - created).total_seconds()))
        if secs > 0.0:
            total += secs / 60.0
    return round(total, 2)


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

    active_mins = compute_active_minutes(resources)
    for dim in dimensions:
        if dim.get("name") == "codemagic_m2_minutes":
            api_used = float(dim.get("api_used", dim.get("used", 0.0)))
            dim["api_used"] = round(api_used, 2)
            dim["active_local_used"] = active_mins
            eff_used = round(api_used + active_mins, 2)
            limit_val = float(dim.get("limit", 0.0))
            dim["used"] = eff_used
            dim["remaining"] = round(max(0.0, limit_val - eff_used), 2)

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
        status_reason = "请先在设置中配置 Codemagic API Token"
    elif any_allocatable:
        provider_status = "ready"
        status_reason = None
    else:
        provider_status = "degraded"
        status_reason = "所有规格当前均不可分配（请检查 M2 免费分钟余量或开关）"

    return {
        "provider_id": PROVIDER_ID,
        "display_name": cfg["display_name"],
        "enabled": bool(cfg["enabled"]),
        "status": provider_status,
        "status_reason": status_reason,
        "updated_at": now,
    }
