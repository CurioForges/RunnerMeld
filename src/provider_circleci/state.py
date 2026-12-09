"""Pure compute state model, credit quota evaluation, and settings schema for provider_circleci.

Exposes CircleCI Linux x64, Linux ARM64, and Windows x64 resource classes sharing
the monthly free-tier `circleci_credits` pool (30,000 credits/month on Free,
zero credit card required), with zero upper-layer consumer coupling.
"""

from __future__ import annotations

from copy import deepcopy
from datetime import datetime, timezone
from typing import Any


PROVIDER_ID = "provider_circleci"

ACTIVE_RESOURCE_STATES = frozenset({"creating", "starting", "ready", "stopping", "releasing", "uncertain"})
TERMINAL_RESOURCE_STATES = frozenset({"released", "failed"})

STAGE_SEVERITY = {
    "healthy": 0,
    "soft_limit": 1,
    "blocked": 2,
    "hard_limit": 3,
}

PLAN_FREE_CREDITS = {
    "free": 30000.0,
    "oss": 400000.0,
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
        "display_name": "CircleCI",
        "enabled": True,
        "api_base": "https://circleci.com/api/v2",
        "org_slug": "",
        "project_slug": "",
        "default_branch": "main",
        "api_token": "",
        "plan_tier": "free",
        "quota_policy": "strict_free",
        "credits_soft_remaining": 3000,
        "credits_hard_remaining": 600,
    }


def default_specs() -> dict[str, dict[str, Any]]:
    now = utc_now()
    return {
        "linux-x64": {
            "spec_id": "linux-x64",
            "display_name": "CircleCI Linux x64 (medium · 10 cr/min)",
            "resource_class": "medium",
            "credits_per_min": 10,
            "enabled": True,
            "allocatable": False,
            "supply_stage": "blocked",
            "allocatable_reason": "unconfigured",
            "capacity": 6,
            "active_count": 0,
            "os": "linux",
            "arch": "x64",
            "lifecycle_mode": "ephemeral",
            "execution_protocols": ["pipeline"],
            "hardware": {"cpu_cores": 2, "memory_mb": 4096, "disk_gb": 20, "gpu": None},
            "boot_timeout_seconds": 180,
            "capabilities": {"stoppable": False, "persistent_workspace": False},
            "updated_at": now,
        },
        "linux-arm64": {
            "spec_id": "linux-arm64",
            "display_name": "CircleCI Linux ARM64 (arm.medium · 13 cr/min)",
            "resource_class": "arm.medium",
            "credits_per_min": 13,
            "enabled": True,
            "allocatable": False,
            "supply_stage": "blocked",
            "allocatable_reason": "unconfigured",
            "capacity": 4,
            "active_count": 0,
            "os": "linux",
            "arch": "arm64",
            "lifecycle_mode": "ephemeral",
            "execution_protocols": ["pipeline"],
            "hardware": {"cpu_cores": 2, "memory_mb": 8192, "disk_gb": 20, "gpu": None},
            "boot_timeout_seconds": 180,
            "capabilities": {"stoppable": False, "persistent_workspace": False},
            "updated_at": now,
        },
        "windows-x64": {
            "spec_id": "windows-x64",
            "display_name": "CircleCI Windows x64 (windows.medium · 40 cr/min)",
            "resource_class": "windows.medium",
            "credits_per_min": 40,
            "enabled": True,
            "allocatable": False,
            "supply_stage": "blocked",
            "allocatable_reason": "unconfigured",
            "capacity": 2,
            "active_count": 0,
            "os": "windows",
            "arch": "x64",
            "lifecycle_mode": "ephemeral",
            "execution_protocols": ["pipeline"],
            "hardware": {"cpu_cores": 4, "memory_mb": 15360, "disk_gb": 50, "gpu": None},
            "boot_timeout_seconds": 240,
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
    return bool(str(cfg.get("api_token") or "").strip())


def build_quota_from_insights(
    summary_resp: dict[str, Any],
    cfg: dict[str, Any],
    specs: dict[str, dict[str, Any]] | None = None,
) -> dict[str, Any]:
    tier = str(cfg.get("plan_tier") or "free")
    limit_cr = PLAN_FREE_CREDITS.get(tier, PLAN_FREE_CREDITS["free"])
    reset_at = next_month_reset_iso()
    all_spec_ids = sorted((specs or {}).keys())

    org_data = summary_resp.get("org_data") if isinstance(summary_resp.get("org_data"), dict) else {}
    metrics = org_data.get("metrics") if isinstance(org_data.get("metrics"), dict) else {}
    used_cr = round(max(0.0, float(metrics.get("total_credits_used") or 0.0)), 2)

    return {
        "status": "authoritative",
        "dimensions": [
            {
                "name": "circleci_credits", "label": "CircleCI 点数",
                "scope": "provider",
                "spec_id": None,
                "spec_ids": all_spec_ids,
                "unit": "credit",
                "limit": limit_cr,
                "used": used_cr,
                "remaining": round(max(0.0, limit_cr - used_cr), 2),
                "soft_limit_remaining": int(cfg.get("credits_soft_remaining", 3000)),
                "hard_limit_remaining": int(cfg.get("credits_hard_remaining", 600)),
                "reset_at": reset_at,
            }
        ],
        "observed_at": utc_now(),
    }


def build_settings_schema() -> dict[str, Any]:
    return {
        "group_title": "CircleCI",
        "group_description": "CircleCI 免费算力供给（零绑卡按月刷新 30,000 Credits，支持 Linux x64 / ARM64 / Windows x64）",
        "order": 40,
        "sections": [
            {
                "section_id": "connection",
                "title": "CircleCI 接入配置",
                "description": "填写 Personal API Token（个人中心创建）；组织路径留空将自动从 /me/collaborations 识别。",
                "fields": [
                    {
                        "key": "enabled",
                        "widget": "toggle",
                        "label": "启用 CircleCI 算力供给",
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
                        "key": "org_slug",
                        "widget": "text",
                        "label": "组织路径（org_slug，可选）",
                        "description": "格式如 gh/CurioForges；留空保存后自动通过 API 识别。",
                        "placeholder": "例如 gh/CurioForges（留空自动识别）",
                        "max_length": 160,
                        "required": False,
                    },
                    {
                        "key": "project_slug",
                        "widget": "text",
                        "label": "宿主项目路径（project_slug）",
                        "description": "格式如 gh/CurioForges/runner，用于触发按需 Pipeline。",
                        "placeholder": "例如 gh/CurioForges/runner",
                        "max_length": 180,
                        "required": False,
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
                        "label": "CircleCI Personal API Token",
                        "description": "在 CircleCI User Settings -> Personal API Tokens 生成；回读脱敏、留空保原值。",
                        "placeholder": "输入 CircleCI Personal API Token",
                        "required": False,
                    },
                ],
            },
            {
                "section_id": "thresholds",
                "title": "月度免费 Credits 保护水位线",
                "description": "Free 计划每月刷新 30,000 Credits，用完自动暂停、绝不超扣。",
                "fields": [
                    {
                        "key": "plan_tier",
                        "widget": "select",
                        "label": "CircleCI 免费档位",
                        "options": [
                            {"value": "free", "label": "Free 计划（30,000 Credits / 月）"},
                            {"value": "oss", "label": "Open Source 开源计划（400,000 Credits / 月）"},
                        ],
                        "required": True,
                    },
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
                        "key": "credits_soft_remaining",
                        "widget": "number",
                        "label": "Credits 软限余量",
                        "unit": "credit",
                        "min": 0,
                        "max": 400000,
                        "step": 500,
                        "integer": True,
                        "required": True,
                    },
                    {
                        "key": "credits_hard_remaining",
                        "widget": "number",
                        "label": "Credits 硬止损余量",
                        "unit": "credit",
                        "min": 0,
                        "max": 400000,
                        "step": 100,
                        "integer": True,
                        "required": True,
                    },
                ],
            },
            {
                "section_id": "capacities",
                "title": "资源规格清单（spec.capacity）",
                "description": "支持 Linux x64、Linux ARM64 与 Windows x64，可按需增删规格或调整并发上限。",
                "fields": [
                    {
                        "key": "spec_capacities",
                        "widget": "kv_list",
                        "label": "规格清单",
                        "max_items": 10,
                        "item_fields": [
                            {"key": "spec_id", "widget": "text", "label": "规格 ID", "required": True},
                            {"key": "resource_class", "widget": "text", "label": "Resource Class", "required": True},
                            {
                                "key": "capacity",
                                "widget": "number",
                                "label": "目标并发",
                                "min": 1,
                                "max": 30,
                                "integer": True,
                                "required": True,
                            },
                            {"key": "enabled", "widget": "toggle", "label": "启用"},
                        ],
                    }
                ],
            },
        ],
    }


def validate_config_update(
    current: dict[str, Any], incoming: Any
) -> tuple[dict[str, Any], list[dict[str, Any]] | None]:
    if not isinstance(incoming, dict):
        raise ValueError("values 必须为对象")

    next_cfg = deepcopy(current)
    spec_updates: list[dict[str, Any]] | None = None

    if "enabled" in incoming:
        if not isinstance(incoming["enabled"], bool):
            raise ValueError("enabled 必须为布尔值")
        next_cfg["enabled"] = incoming["enabled"]

    if "display_name" in incoming:
        val = incoming["display_name"]
        if not isinstance(val, str) or not val.strip() or len(val.strip()) > 64:
            raise ValueError("display_name 必须为 1–64 字符的非空字符串")
        next_cfg["display_name"] = val.strip()

    for key in ("org_slug", "project_slug", "default_branch"):
        if key in incoming:
            val = incoming[key]
            if not isinstance(val, str) or len(val.strip()) > 180:
                raise ValueError(f"{key} 必须为不超过 180 字符的字符串")
            next_cfg[key] = val.strip().strip("/")

    if "api_token" in incoming:
        val = incoming["api_token"]
        if not isinstance(val, str) or len(val.strip()) > 512:
            raise ValueError("api_token 必须为不超过 512 字符的字符串")
        stripped = val.strip()
        if stripped:
            next_cfg["api_token"] = stripped

    if "plan_tier" in incoming:
        val = incoming["plan_tier"]
        if val not in ("free", "oss"):
            raise ValueError("plan_tier 仅支持 free 或 oss")
        next_cfg["plan_tier"] = val

    if "quota_policy" in incoming:
        val = incoming["quota_policy"]
        if val not in ("strict_free", "estimated_allowed"):
            raise ValueError("quota_policy 仅支持 strict_free 或 estimated_allowed")
        next_cfg["quota_policy"] = val

    for key in ("credits_soft_remaining", "credits_hard_remaining"):
        if key in incoming:
            raw = incoming[key]
            if isinstance(raw, bool) or not isinstance(raw, (int, float)) or int(raw) != raw:
                raise ValueError(f"{key} 必须为整数")
            ival = int(raw)
            if not (0 <= ival <= 400000):
                raise ValueError(f"{key} 必须在 0–400000 之间")
            next_cfg[key] = ival

    if next_cfg["credits_hard_remaining"] > next_cfg["credits_soft_remaining"]:
        raise ValueError("硬止损余量不能大于软限余量")

    if "spec_capacities" in incoming:
        raw_list = incoming["spec_capacities"]
        if not isinstance(raw_list, list):
            raise ValueError("spec_capacities 必须为数组")
        parsed_specs: list[dict[str, Any]] = []
        for idx, item in enumerate(raw_list):
            if not isinstance(item, dict):
                raise ValueError(f"spec_capacities[{idx}] 必须为对象")
            sid = str(item.get("spec_id") or "").strip()
            rc = str(item.get("resource_class") or "").strip()
            cap = item.get("capacity")
            if not sid or not rc:
                raise ValueError(f"spec_capacities[{idx}] 必须填写 spec_id 与 resource_class")
            if isinstance(cap, bool) or not isinstance(cap, (int, float)) or int(cap) != cap or not (1 <= int(cap) <= 30):
                raise ValueError(f"spec_capacities[{idx}].capacity 必须为 1–30 的整数")
            parsed_specs.append(
                {
                    "spec_id": sid,
                    "resource_class": rc,
                    "capacity": int(cap),
                    "enabled": bool(item.get("enabled", True)),
                }
            )
        spec_updates = parsed_specs

    return next_cfg, spec_updates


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


def compute_local_monthly_credits(
    specs: dict[str, dict[str, Any]],
    resources: dict[str, dict[str, Any]],
    now_dt: datetime | None = None,
) -> float:
    """Compute real-time CircleCI credits consumed this UTC month from tracked resource runtimes."""
    dt_now = now_dt or datetime.now(timezone.utc)
    month_start = datetime(dt_now.year, dt_now.month, 1, tzinfo=timezone.utc)
    total = 0.0
    for res in resources.values():
        if not res.get("provider_instance_ref"):
            continue
        created = _parse_iso_dt(res.get("created_at"))
        if not created or created < month_start:
            continue
        st = str(res.get("state") or "").lower()
        end = dt_now if st in ACTIVE_RESOURCE_STATES else (_parse_iso_dt(res.get("updated_at")) or dt_now)
        secs = min(3600.0, max(0.0, (end - created).total_seconds()))
        if secs <= 0.0:
            continue
        spec = specs.get(str(res.get("spec_id") or "")) or {}
        cpm = float(spec.get("credits_per_min") or 10.0)
        total += (secs / 60.0) * cpm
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

    local_credits = compute_local_monthly_credits(specs, resources)
    for dim in dimensions:
        if dim.get("name") == "circleci_credits":
            api_used = float(dim.get("api_used", dim.get("used", 0.0)))
            dim["api_used"] = round(api_used, 2)
            dim["local_used"] = local_credits
            eff_used = round(max(api_used, local_credits), 2)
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
        status_reason = "请先在设置中配置 CircleCI Personal API Token"
    elif any_allocatable:
        provider_status = "ready"
        status_reason = None
    else:
        provider_status = "degraded"
        status_reason = "所有规格当前均不可分配（请检查月度 Credits 余量或规格开关）"

    return {
        "provider_id": PROVIDER_ID,
        "display_name": cfg["display_name"],
        "enabled": bool(cfg["enabled"]),
        "status": provider_status,
        "status_reason": status_reason,
        "updated_at": now,
    }
