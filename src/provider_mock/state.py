"""Pure generic compute state model, quota evaluation, and settings schema for provider_mock.

This module manages compute specifications, native quota dimensions, admission
stages, and configuration validation without any upper-layer consumer coupling.
"""

from __future__ import annotations

from copy import deepcopy
from datetime import datetime, timezone
from typing import Any


PROVIDER_ID = "provider_mock"

ACTIVE_RESOURCE_STATES = frozenset({"creating", "starting", "ready", "stopping", "releasing"})
TERMINAL_RESOURCE_STATES = frozenset({"released", "failed"})

STAGE_SEVERITY = {
    "healthy": 0,
    "soft_limit": 1,
    "blocked": 2,
    "hard_limit": 3,
}


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def default_config() -> dict[str, Any]:
    return {
        "display_name": "Mock Compute Cloud",
        "enabled": True,
        "endpoint": "https://mock.compute.local/v1",
        "api_token": "",
        "quota_policy": "strict_free",
        "boot_delay_ms": 600,
        "shared_limit_minutes": 2000,
        "shared_soft_remaining": 120,
        "shared_hard_remaining": 20,
        "windows_limit_minutes": 300,
        "windows_soft_remaining": 30,
        "windows_hard_remaining": 5,
    }


def mask_secret_hint(secret: str) -> str:
    if len(secret) >= 4:
        return f"••••{secret[-4:]}"
    if secret:
        return "••••"
    return ""


def default_specs() -> dict[str, dict[str, Any]]:
    now = utc_now()
    return {
        "linux-x64": {
            "spec_id": "linux-x64",
            "display_name": "Linux x64 (4 vCPU / 8 GiB)",
            "enabled": True,
            "allocatable": True,
            "supply_stage": "healthy",
            "allocatable_reason": None,
            "capacity": 4,
            "active_count": 0,
            "os": "linux",
            "arch": "x64",
            "lifecycle_mode": "ephemeral",
            "execution_protocols": ["ssh", "docker_engine"],
            "hardware": {"cpu_cores": 4, "memory_mb": 8192, "disk_gb": 40, "gpu": None},
            "boot_timeout_seconds": 180,
            "capabilities": {"stoppable": False, "persistent_workspace": False},
            "updated_at": now,
        },
        "linux-arm64": {
            "spec_id": "linux-arm64",
            "display_name": "Linux ARM64 Reusable (4 vCPU / 8 GiB)",
            "enabled": True,
            "allocatable": True,
            "supply_stage": "healthy",
            "allocatable_reason": None,
            "capacity": 2,
            "active_count": 0,
            "os": "linux",
            "arch": "arm64",
            "lifecycle_mode": "reusable",
            "execution_protocols": ["ssh"],
            "hardware": {"cpu_cores": 4, "memory_mb": 8192, "disk_gb": 50, "gpu": None},
            "boot_timeout_seconds": 180,
            "capabilities": {"stoppable": True, "persistent_workspace": True},
            "updated_at": now,
        },
        "windows-x64": {
            "spec_id": "windows-x64",
            "display_name": "Windows x64 (2 vCPU / 7 GiB)",
            "enabled": True,
            "allocatable": True,
            "supply_stage": "healthy",
            "allocatable_reason": None,
            "capacity": 2,
            "active_count": 0,
            "os": "windows",
            "arch": "x64",
            "lifecycle_mode": "ephemeral",
            "execution_protocols": ["ssh"],
            "hardware": {"cpu_cores": 2, "memory_mb": 7168, "disk_gb": 60, "gpu": None},
            "boot_timeout_seconds": 240,
            "capabilities": {"stoppable": False, "persistent_workspace": False},
            "updated_at": now,
        },
    }


def default_quota(cfg: dict[str, Any]) -> dict[str, Any]:
    shared_limit = int(cfg["shared_limit_minutes"])
    shared_used = min(440, shared_limit)
    win_limit = int(cfg["windows_limit_minutes"])
    win_used = min(60, win_limit)
    return {
        "status": "authoritative",
        "dimensions": [
            {
                "name": "account_shared_minutes",
                "scope": "provider",
                "spec_id": None,
                "unit": "minute",
                "limit": shared_limit,
                "used": shared_used,
                "remaining": max(0, shared_limit - shared_used),
                "soft_limit_remaining": int(cfg["shared_soft_remaining"]),
                "hard_limit_remaining": int(cfg["shared_hard_remaining"]),
                "reset_at": "2027-01-01T00:00:00Z",
            },
            {
                "name": "windows_free_minutes",
                "scope": "spec",
                "spec_id": "windows-x64",
                "unit": "minute",
                "limit": win_limit,
                "used": win_used,
                "remaining": max(0, win_limit - win_used),
                "soft_limit_remaining": int(cfg["windows_soft_remaining"]),
                "hard_limit_remaining": int(cfg["windows_hard_remaining"]),
                "reset_at": "2027-01-01T00:00:00Z",
            },
        ],
        "observed_at": utc_now(),
    }


def build_settings_schema() -> dict[str, Any]:
    """Declarative UI settings schema registered with `web.register_settings_schema`."""
    return {
        "group_title": "Mock Compute Cloud",
        "group_description": "开发与联调用通用算力厂商域（支持临时型与可复用型算力及多维度原生配额模拟）",
        "order": 10,
        "sections": [
            {
                "section_id": "connection",
                "title": "接入与供给开关",
                "description": "配置基础供给参数与厂商 API 令牌；令牌仅保存在本厂商域存储中，回读脱敏、不写日志。",
                "fields": [
                    {
                        "key": "enabled",
                        "widget": "toggle",
                        "label": "启用本厂商算力供给",
                        "description": "关闭后所有规格将标记为不可分配，不再受理新资源创建。",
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
                        "key": "endpoint",
                        "widget": "text",
                        "label": "模拟 API 端点",
                        "placeholder": "https://mock.compute.local/v1",
                        "max_length": 200,
                        "required": True,
                    },
                    {
                        "key": "api_token",
                        "widget": "secret",
                        "label": "API 访问令牌",
                        "description": "直接输入厂商 API 密钥/令牌；保存后立即生效，留空提交则保持已保存的令牌不变。",
                        "placeholder": "输入厂商 API 令牌（Mock 域可留空）",
                        "required": False,
                    },
                    {
                        "key": "quota_policy",
                        "widget": "select",
                        "label": "免费额度保护策略",
                        "options": [
                            {"value": "strict_free", "label": "严格免费（额度未知即拒绝分配）"},
                            {"value": "estimated_allowed", "label": "允许估算额度准入"},
                        ],
                        "required": True,
                    },
                ],
            },
            {
                "section_id": "thresholds",
                "title": "原生额度保护水位线与模拟延迟",
                "description": "调整软硬止损阈值，实时验证单规格与全厂商的准入切换行为。",
                "fields": [
                    {
                        "key": "shared_soft_remaining",
                        "widget": "number",
                        "label": "账户共享额度软限余量",
                        "unit": "minute",
                        "min": 0,
                        "max": 20000,
                        "step": 10,
                        "integer": True,
                        "required": True,
                    },
                    {
                        "key": "shared_hard_remaining",
                        "widget": "number",
                        "label": "账户共享额度硬止损余量",
                        "unit": "minute",
                        "min": 0,
                        "max": 20000,
                        "step": 5,
                        "integer": True,
                        "required": True,
                    },
                    {
                        "key": "windows_soft_remaining",
                        "widget": "number",
                        "label": "Windows 独立额度软限余量",
                        "unit": "minute",
                        "min": 0,
                        "max": 10000,
                        "step": 5,
                        "integer": True,
                        "required": True,
                    },
                    {
                        "key": "windows_hard_remaining",
                        "widget": "number",
                        "label": "Windows 独立额度硬止损余量",
                        "unit": "minute",
                        "min": 0,
                        "max": 10000,
                        "step": 1,
                        "integer": True,
                        "required": True,
                    },
                    {
                        "key": "boot_delay_ms",
                        "widget": "number",
                        "label": "模拟资源启动耗时",
                        "unit": "ms",
                        "min": 50,
                        "max": 30000,
                        "step": 50,
                        "integer": True,
                        "required": True,
                    },
                ],
            },
            {
                "section_id": "capacities",
                "title": "规格目标并发容量（spec.capacity）",
                "description": "配置各规格允许维持的目标并发容量上界。",
                "fields": [
                    {
                        "key": "spec_capacities",
                        "widget": "kv_list",
                        "label": "规格容量清单",
                        "max_items": 16,
                        "item_fields": [
                            {"key": "spec_id", "widget": "text", "label": "规格 ID", "required": True},
                            {
                                "key": "capacity",
                                "widget": "number",
                                "label": "目标并发容量",
                                "min": 1,
                                "max": 64,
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


def validate_config_update(current: dict[str, Any], incoming: Any) -> tuple[dict[str, Any], list[dict[str, Any]] | None]:
    """Validate incoming config values; returns (new_config, optional spec_capacities list)."""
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

    if "endpoint" in incoming:
        val = incoming["endpoint"]
        if not isinstance(val, str) or not val.strip().startswith(("http://", "https://")):
            raise ValueError("endpoint 必须以 http:// 或 https:// 开头")
        next_cfg["endpoint"] = val.strip()

    if "api_token" in incoming:
        val = incoming["api_token"]
        if not isinstance(val, str) or len(val.strip()) > 512:
            raise ValueError("api_token 必须为不超过 512 字符的字符串")
        stripped = val.strip()
        if stripped:
            next_cfg["api_token"] = stripped

    if "quota_policy" in incoming:
        val = incoming["quota_policy"]
        if val not in ("strict_free", "estimated_allowed"):
            raise ValueError("quota_policy 仅支持 strict_free 或 estimated_allowed")
        next_cfg["quota_policy"] = val

    int_bounds = {
        "boot_delay_ms": (50, 30000),
        "shared_soft_remaining": (0, 20000),
        "shared_hard_remaining": (0, 20000),
        "windows_soft_remaining": (0, 10000),
        "windows_hard_remaining": (0, 10000),
    }
    for key, (lo, hi) in int_bounds.items():
        if key in incoming:
            raw = incoming[key]
            if isinstance(raw, bool) or not isinstance(raw, (int, float)) or int(raw) != raw:
                raise ValueError(f"{key} 必须为整数")
            ival = int(raw)
            if not (lo <= ival <= hi):
                raise ValueError(f"{key} 必须在 {lo}–{hi} 之间")
            next_cfg[key] = ival

    if next_cfg["shared_hard_remaining"] > next_cfg["shared_soft_remaining"]:
        raise ValueError("账户共享硬止损余量不能大于软限余量")
    if next_cfg["windows_hard_remaining"] > next_cfg["windows_soft_remaining"]:
        raise ValueError("Windows 硬止损余量不能大于软限余量")

    if "spec_capacities" in incoming:
        raw_list = incoming["spec_capacities"]
        if not isinstance(raw_list, list):
            raise ValueError("spec_capacities 必须为数组")
        parsed_specs: list[dict[str, Any]] = []
        for idx, item in enumerate(raw_list):
            if not isinstance(item, dict):
                raise ValueError(f"spec_capacities[{idx}] 必须为对象")
            sid = str(item.get("spec_id") or "").strip()
            cap = item.get("capacity")
            if not sid:
                raise ValueError(f"spec_capacities[{idx}].spec_id 不能为空")
            if isinstance(cap, bool) or not isinstance(cap, (int, float)) or int(cap) != cap or not (1 <= int(cap) <= 64):
                raise ValueError(f"spec_capacities[{idx}].capacity 必须为 1–64 的整数")
            parsed_specs.append(
                {
                    "spec_id": sid,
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


def recompute_spec_admission(
    cfg: dict[str, Any],
    quota: dict[str, Any],
    specs: dict[str, dict[str, Any]],
    resources: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    """Recompute per-spec active_count, supply_stage, allocatable, and provider_meta."""
    now = utc_now()
    active_by_spec: dict[str, int] = {sid: 0 for sid in specs}
    for res in resources.values():
        if res.get("state") in ACTIVE_RESOURCE_STATES:
            sid = res.get("spec_id")
            if sid in active_by_spec:
                active_by_spec[sid] += 1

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
            scope = dim.get("scope", "provider")
            if scope == "spec" and dim.get("spec_id") != sid:
                continue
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
    elif any_allocatable:
        provider_status = "ready"
        status_reason = None
    else:
        provider_status = "degraded"
        status_reason = "所有规格当前均不可分配"

    return {
        "provider_id": PROVIDER_ID,
        "display_name": cfg["display_name"],
        "enabled": bool(cfg["enabled"]),
        "status": provider_status,
        "status_reason": status_reason,
        "updated_at": now,
    }
