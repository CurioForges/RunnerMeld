"""Pure compute state model, monthly hosted minutes evaluation, and settings schema for provider_azure_pipelines.

Exposes Microsoft-hosted Windows x64, macOS ARM64, and Linux x64 specs sharing the
monthly free-tier `azure_hosted_minutes` pool (1,800 free minutes/month, 1 parallel
job, zero credit card required), with zero upper-layer consumer coupling.
"""

from __future__ import annotations

from copy import deepcopy
from datetime import datetime, timezone
from typing import Any


PROVIDER_ID = "provider_azure_pipelines"

ACTIVE_RESOURCE_STATES = frozenset({"creating", "starting", "ready", "stopping", "releasing", "uncertain"})
TERMINAL_RESOURCE_STATES = frozenset({"released", "failed"})

STAGE_SEVERITY = {
    "healthy": 0,
    "soft_limit": 1,
    "blocked": 2,
    "hard_limit": 3,
}

FREE_HOSTED_MINUTES_PER_MONTH = 1800.0
PROJECT_BUILD_SAMPLE = "azure_project_build_sample"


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
        "display_name": "Azure Pipelines",
        "enabled": True,
        "api_base": "https://dev.azure.com",
        "organization": "",
        "project": "",
        "pipeline_id": "",
        "default_branch": "main",
        "api_token": "",
        "quota_policy": "strict_free",
        "minutes_soft_remaining": 120,
        "minutes_hard_remaining": 30,
    }


def default_specs() -> dict[str, dict[str, Any]]:
    now = utc_now()
    return {
        "windows-x64": {
            "spec_id": "windows-x64",
            "display_name": "Azure Hosted Windows x64 (windows-latest)",
            "vm_image": "windows-latest",
            "enabled": True,
            "allocatable": False,
            "supply_stage": "blocked",
            "allocatable_reason": "unconfigured",
            "capacity": 1,
            "active_count": 0,
            "os": "windows",
            "arch": "x64",
            "lifecycle_mode": "ephemeral",
            "execution_protocols": ["pipeline"],
            "hardware": {"cpu_cores": 2, "memory_mb": 7168, "disk_gb": 14, "gpu": None},
            "boot_timeout_seconds": 240,
            "capabilities": {"stoppable": False, "persistent_workspace": False},
            "updated_at": now,
        },
        "macos-arm64": {
            "spec_id": "macos-arm64",
            "display_name": "Azure Hosted macOS (macOS-latest)",
            "vm_image": "macOS-latest",
            "enabled": True,
            "allocatable": False,
            "supply_stage": "blocked",
            "allocatable_reason": "unconfigured",
            "capacity": 1,
            "active_count": 0,
            "os": "macos",
            "arch": "arm64",
            "lifecycle_mode": "ephemeral",
            "execution_protocols": ["pipeline"],
            "hardware": {"cpu_cores": 3, "memory_mb": 7168, "disk_gb": 14, "gpu": None},
            "boot_timeout_seconds": 240,
            "capabilities": {"stoppable": False, "persistent_workspace": False},
            "updated_at": now,
        },
        "linux-x64": {
            "spec_id": "linux-x64",
            "display_name": "Azure Hosted Linux x64 (ubuntu-latest)",
            "vm_image": "ubuntu-latest",
            "enabled": True,
            "allocatable": False,
            "supply_stage": "blocked",
            "allocatable_reason": "unconfigured",
            "capacity": 1,
            "active_count": 0,
            "os": "linux",
            "arch": "x64",
            "lifecycle_mode": "ephemeral",
            "execution_protocols": ["pipeline"],
            "hardware": {"cpu_cores": 2, "memory_mb": 7168, "disk_gb": 14, "gpu": None},
            "boot_timeout_seconds": 180,
            "capabilities": {"stoppable": False, "persistent_workspace": False},
            "updated_at": now,
        },
    }


def default_quota() -> dict[str, Any]:
    return {
        "status": "unknown",
        "organization_quota_status": "unknown",
        "dimensions": [],
        "observed_at": utc_now(),
    }


def is_configured(cfg: dict[str, Any]) -> bool:
    return bool(
        str(cfg.get("organization") or "").strip()
        and str(cfg.get("project") or "").strip()
        and str(cfg.get("api_token") or "").strip()
    )


def _parse_iso(ts: Any) -> datetime | None:
    if not isinstance(ts, str) or not ts.strip():
        return None
    try:
        value = datetime.fromisoformat(ts.strip().replace("Z", "+00:00"))
        return value if value.tzinfo is not None else None
    except ValueError:
        return None


def build_quota_from_builds(
    builds: list[dict[str, Any]],
    cfg: dict[str, Any],
    specs: dict[str, dict[str, Any]] | None = None,
    *,
    now: datetime | None = None,
) -> dict[str, Any]:
    ref_now = now or datetime.now(timezone.utc)
    month_start = datetime(ref_now.year, ref_now.month, 1, tzinfo=timezone.utc)
    all_spec_ids = sorted((specs or {}).keys())

    used_seconds = 0.0
    for b in builds:
        if not isinstance(b, dict):
            continue
        started = _parse_iso(b.get("startTime"))
        finished = _parse_iso(b.get("finishTime"))
        if not started or not finished:
            continue
        # Project build wall time is not billed hosted job time; exclude queue
        # wait and leave still-active local resources to the legacy estimate.
        used_seconds += max(0.0, (min(finished, ref_now) - max(started, month_start)).total_seconds())

    used_min = round(used_seconds / 60.0, 2)
    return {
        "status": "estimated",
        "organization_quota_status": "unknown",
        "usage_source": PROJECT_BUILD_SAMPLE,
        "sample_complete": None,  # shared transport does not expose continuation headers
        "project_build_minutes": used_min,
        "dimensions": [
            {
                "name": "azure_hosted_minutes",
                "scope": "provider",
                "spec_id": None,
                "spec_ids": all_spec_ids,
                "unit": "minute",
                "limit": FREE_HOSTED_MINUTES_PER_MONTH,
                "used": used_min,
                "remaining": round(max(0.0, FREE_HOSTED_MINUTES_PER_MONTH - used_min), 2),
                "soft_limit_remaining": int(cfg.get("minutes_soft_remaining", 120)),
                "hard_limit_remaining": int(cfg.get("minutes_hard_remaining", 30)),
                "reset_at": next_month_reset_iso(ref_now),
            }
        ],
        "observed_at": utc_now(),
    }


def build_settings_schema() -> dict[str, Any]:
    return {
        "group_title": "Azure Pipelines",
        "group_description": "Microsoft 托管代理；实际免费额度与并发以 Azure 组织为准",
        "order": 50,
        "sections": [
            {
                "section_id": "connection",
                "title": "Azure DevOps 接入配置",
                "description": "填写组织名、项目名与 PAT（需 Build Read & execute 权限）；Pipeline ID 留空将自动识别。",
                "fields": [
                    {
                        "key": "enabled",
                        "widget": "toggle",
                        "label": "启用 Azure Pipelines 算力供给",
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
                        "key": "organization",
                        "widget": "text",
                        "label": "组织名称（organization）",
                        "description": "dev.azure.com/{organization} 中的组织名。",
                        "placeholder": "例如 curioforge",
                        "max_length": 120,
                        "required": False,
                    },
                    {
                        "key": "project",
                        "widget": "text",
                        "label": "项目名称（project）",
                        "placeholder": "例如 runner",
                        "max_length": 120,
                        "required": False,
                    },
                    {
                        "key": "pipeline_id",
                        "widget": "text",
                        "label": "Pipeline ID（可选）",
                        "description": "留空时自动从 /_apis/pipelines 识别首个流水线 ID。",
                        "placeholder": "留空自动识别",
                        "max_length": 64,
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
                        "label": "Azure DevOps PAT",
                        "description": "在 Azure DevOps User Settings -> Personal Access Tokens 创建（Build: Read & execute）；回读脱敏、留空保原值。",
                        "placeholder": "输入 Azure DevOps PAT",
                        "required": False,
                    },
                ],
            },
            {
                "section_id": "thresholds",
                "title": "月度免费托管分钟保护水位线",
                "description": "Microsoft 托管代理每月免费 1,800 分钟（共享覆盖 Windows / macOS / Linux，单并发）。",
                "fields": [
                    {
                        "key": "quota_policy",
                        "widget": "select",
                        "label": "免费额度保护策略",
                        "options": [
                            {"value": "strict_free", "label": "严格免费（需核实组织免费额度）"},
                            {"value": "estimated_allowed", "label": "允许按项目用量样本估算准入（非免费额度确认）"},
                        ],
                        "required": True,
                    },
                    {
                        "key": "minutes_soft_remaining",
                        "widget": "number",
                        "label": "免费分钟软限余量",
                        "unit": "minute",
                        "min": 0,
                        "max": 1800,
                        "step": 10,
                        "integer": True,
                        "required": True,
                    },
                    {
                        "key": "minutes_hard_remaining",
                        "widget": "number",
                        "label": "免费分钟硬止损余量",
                        "unit": "minute",
                        "min": 0,
                        "max": 1800,
                        "step": 5,
                        "integer": True,
                        "required": True,
                    },
                ],
            },
            {
                "section_id": "capacities",
                "title": "托管代理平台规格（spec.capacity）",
                "description": "默认包含 Windows / macOS / Linux，可按需删减不需要的平台。",
                "fields": [
                    {
                        "key": "spec_capacities",
                        "widget": "kv_list",
                        "label": "平台规格清单",
                        "max_items": 8,
                        "item_fields": [
                            {"key": "spec_id", "widget": "text", "label": "规格 ID", "required": True},
                            {"key": "vm_image", "widget": "text", "label": "vmImage 标签", "required": True},
                            {
                                "key": "capacity",
                                "widget": "number",
                                "label": "目标并发",
                                "min": 1,
                                "max": 10,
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

    for key in ("organization", "project", "pipeline_id", "default_branch"):
        if key in incoming:
            val = incoming[key]
            if not isinstance(val, str) or len(val.strip()) > 120:
                raise ValueError(f"{key} 必须为不超过 120 字符的字符串")
            next_cfg[key] = val.strip().strip("/")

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
            if not (0 <= ival <= 1800):
                raise ValueError(f"{key} 必须在 0–1800 之间")
            next_cfg[key] = ival

    if next_cfg["minutes_hard_remaining"] > next_cfg["minutes_soft_remaining"]:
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
            vmi = str(item.get("vm_image") or "").strip()
            cap = item.get("capacity")
            if not sid or not vmi:
                raise ValueError(f"spec_capacities[{idx}] 必须填写 spec_id 与 vm_image")
            if isinstance(cap, bool) or not isinstance(cap, (int, float)) or int(cap) != cap or not (1 <= int(cap) <= 10):
                raise ValueError(f"spec_capacities[{idx}].capacity 必须为 1–10 的整数")
            parsed_specs.append(
                {
                    "spec_id": sid,
                    "vm_image": vmi,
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


def compute_shared_pools(
    cfg: dict[str, Any],
    specs: dict[str, dict[str, Any]],
    resources: dict[str, dict[str, Any]],
) -> list[dict[str, Any]]:
    spec_ids = sorted(specs.keys())
    if not spec_ids:
        return []
    reserved = 0
    active = 0
    for res in resources.values():
        if res.get("spec_id") not in specs:
            continue
        st = res.get("state")
        if st in ("creating", "starting"):
            reserved += 1
        elif st in ("ready", "stopping", "releasing", "uncertain"):
            active += 1
    limit = max(1, int(cfg.get("shared_concurrency_limit", 1)))
    return [
        {
            "pool_id": "azure-hosted-free",
            "name": "Microsoft-hosted 共享并发",
            "limit": limit,
            "active": active,
            "reserved": reserved,
            "spec_ids": spec_ids,
        }
    ]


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
    """Compute real-time Azure Pipelines hosted minutes of currently active builds."""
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
    # Old records labelled "authoritative" were built from project samples.
    # No verified organization quota source exists in this Azure adapter yet.
    # Only estimates written by this version for the current cycle survive.
    dimensions = quota.get("dimensions")
    if (
        quota.get("status") != "estimated"
        or quota.get("usage_source") != PROJECT_BUILD_SAMPLE
        or not isinstance(dimensions, list)
        or len(dimensions) != 1
        or not isinstance(dimensions[0], dict)
        or dimensions[0].get("name") != "azure_hosted_minutes"
        or dimensions[0].get("reset_at") != next_month_reset_iso()
    ):
        quota.clear()
        quota.update(default_quota())
    quota["organization_quota_status"] = "unknown"

    active_by_spec: dict[str, int] = {sid: 0 for sid in specs}
    for res in resources.values():
        if res.get("state") in ACTIVE_RESOURCE_STATES:
            sid = res.get("spec_id")
            if sid in active_by_spec:
                active_by_spec[sid] += 1

    shared_pools = compute_shared_pools(cfg, specs, resources)
    pool_id = shared_pools[0]["pool_id"] if shared_pools else None

    configured = is_configured(cfg)
    quota_status = str(quota.get("status") or "unknown")
    dimensions = quota.get("dimensions") if isinstance(quota.get("dimensions"), list) else []

    active_mins = compute_active_minutes(resources)
    for dim in dimensions:
        if dim.get("name") == "azure_hosted_minutes":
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
        spec["pool_id"] = pool_id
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
        status_reason = "请先在设置中配置 Azure DevOps 组织名、项目名与 PAT"
    elif any_allocatable:
        provider_status = "ready"
        status_reason = None
    else:
        provider_status = "degraded"
        status_reason = "所有规格当前均不可分配（请检查托管分钟余量或开关）"

    return {
        "provider_id": PROVIDER_ID,
        "display_name": cfg["display_name"],
        "enabled": bool(cfg["enabled"]),
        "status": provider_status,
        "status_reason": status_reason,
        "shared_pools": shared_pools,
        "updated_at": now,
    }
