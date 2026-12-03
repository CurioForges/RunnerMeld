"""Pure compute state model, authoritative Usage API quota evaluation, and settings schema for provider_getmac.

Exposes GetMac Apple M4 (4 vCPU / 8 GiB / macOS ARM64) compute backed by the
dedicated `https://usage.getmac.io/v1/usage` authoritative quota API (100 free
minutes/month, 1 concurrent VM, zero credit card required), with zero upper-layer
consumer coupling.
"""

from __future__ import annotations

from copy import deepcopy
from datetime import datetime, timezone
from typing import Any


PROVIDER_ID = "provider_getmac"

ACTIVE_RESOURCE_STATES = frozenset({"creating", "starting", "ready", "stopping", "releasing"})
TERMINAL_RESOURCE_STATES = frozenset({"released", "failed"})

STAGE_SEVERITY = {
    "healthy": 0,
    "soft_limit": 1,
    "blocked": 2,
    "hard_limit": 3,
}

DEFAULT_FREE_MINUTES = 100.0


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
        "display_name": "GetMac",
        "enabled": True,
        "usage_base": "https://usage.getmac.io/v1",
        "api_base": "https://api.getmac.io/v1",
        "project_id": "",
        "image": "macos-sequoia",
        "usage_api_token": "",
        "cloud_api_key": "",
        "ssh_private_key_path": "",
        "quota_policy": "strict_free",
        "minutes_soft_remaining": 15,
        "minutes_hard_remaining": 3,
    }


def default_specs() -> dict[str, dict[str, Any]]:
    now = utc_now()
    return {
        "macos-arm64": {
            "spec_id": "macos-arm64",
            "display_name": "GetMac Apple M4 (4 vCPU / 8 GiB)",
            "image": "macos-sequoia",
            "enabled": True,
            "allocatable": False,
            "supply_stage": "blocked",
            "allocatable_reason": "unconfigured",
            "capacity": 1,
            "active_count": 0,
            "os": "macos",
            "arch": "arm64",
            "lifecycle_mode": "ephemeral",
            "execution_protocols": ["ssh", "terminal"],
            "hardware": {"cpu_cores": 4, "memory_mb": 8192, "disk_gb": 50, "gpu": None},
            "boot_timeout_seconds": 180,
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
    return bool(str(cfg.get("usage_api_token") or "").strip() or str(cfg.get("cloud_api_key") or "").strip())


def build_quota_from_usage(
    usage_resp: dict[str, Any],
    cfg: dict[str, Any],
    specs: dict[str, dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Translate GetMac `GET /v1/usage` into authoritative `getmac_m4_minutes` dimension."""
    all_spec_ids = sorted((specs or {}).keys())
    used = round(max(0.0, float(usage_resp.get("instance_minutes_used") or 0.0)), 2)
    limit = round(max(0.0, float(usage_resp.get("instance_minutes_limit") or DEFAULT_FREE_MINUTES)), 2)
    if limit <= 0:
        limit = DEFAULT_FREE_MINUTES

    reset_at = (
        usage_resp.get("period_end")
        or usage_resp.get("billing_period_end")
        or (usage_resp.get("billing_period") or {}).get("end")
        or next_month_reset_iso()
    )

    return {
        "status": "authoritative",
        "dimensions": [
            {
                "name": "getmac_m4_minutes",
                "scope": "spec" if len(all_spec_ids) == 1 else "provider",
                "spec_id": all_spec_ids[0] if len(all_spec_ids) == 1 else None,
                "spec_ids": all_spec_ids,
                "unit": "minute",
                "limit": limit,
                "used": used,
                "remaining": round(max(0.0, limit - used), 2),
                "soft_limit_remaining": int(cfg.get("minutes_soft_remaining", 15)),
                "hard_limit_remaining": int(cfg.get("minutes_hard_remaining", 3)),
                "reset_at": str(reset_at),
            }
        ],
        "observed_at": utc_now(),
    }


def build_settings_schema() -> dict[str, Any]:
    return {
        "group_title": "GetMac",
        "group_description": "Apple M4 (4核 / 8GB) 原生 macOS 虚拟机算力（零绑卡长期免费 100 分钟/月，1 并发）",
        "order": 55,
        "sections": [
            {
                "section_id": "connection",
                "title": "GetMac 接入配置",
                "description": "在 GetMac 控制台 Settings -> Usage Monitoring API Keys 生成 Usage Token 即可立刻拉取权威余量与 Project ID。",
                "fields": [
                    {
                        "key": "enabled",
                        "widget": "toggle",
                        "label": "启用 GetMac 算力供给",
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
                        "key": "project_id",
                        "widget": "text",
                        "label": "项目 ID（project_id，可选）",
                        "description": "留空时自动从 Usage API 返回的 project_id 识别。",
                        "placeholder": "留空自动识别",
                        "max_length": 120,
                        "required": False,
                    },
                    {
                        "key": "image",
                        "widget": "text",
                        "label": "macOS 镜像标签",
                        "placeholder": "macos-15",
                        "max_length": 80,
                        "required": True,
                    },
                    {
                        "key": "usage_api_token",
                        "widget": "secret",
                        "label": "Usage Monitoring API Token",
                        "description": "用于调用 https://usage.getmac.io/v1/usage 实时对账；回读脱敏、留空保原值。",
                        "placeholder": "输入 GetMac Usage API Token",
                        "required": False,
                    },
                    {
                        "key": "cloud_api_key",
                        "widget": "secret",
                        "label": "GetMac Cloud API Key（可选）",
                        "description": "用于调用 https://api.getmac.io/v1 按需启停实例；回读脱敏、留空保原值。",
                        "placeholder": "输入 GetMac Cloud API Key",
                        "required": False,
                    },
                    {
                        "key": "ssh_public_key",
                        "widget": "text",
                        "label": "专属 SSH 公钥（自动生成，只读）",
                        "description": "请点击右侧「复制」，将其粘贴到 GetMac 后台 https://cloud.getmac.io/ssh-keys 保存（仅需配置一次，私钥由本机自动托管）。",
                        "readonly": True,
                        "copyable": True,
                        "required": False,
                    },
                ],
            },
            {
                "section_id": "thresholds",
                "title": "免费 M4 分钟保护水位线",
                "description": "免费档每月 100 分钟、1 并发，耗尽自动停止新任务、零超扣。",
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
                        "key": "minutes_soft_remaining",
                        "widget": "number",
                        "label": "免费分钟软限余量",
                        "unit": "minute",
                        "min": 0,
                        "max": 1000,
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
                        "max": 1000,
                        "step": 1,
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

    for key in ("project_id", "image"):
        if key in incoming:
            val = incoming[key]
            if not isinstance(val, str) or len(val.strip()) > 120:
                raise ValueError(f"{key} 必须为不超过 120 字符的字符串")
            next_cfg[key] = val.strip()

    if "ssh_private_key_path" in incoming:
        val = incoming["ssh_private_key_path"]
        if not isinstance(val, str) or len(val.strip()) > 260:
            raise ValueError("ssh_private_key_path 必须为不超过 260 字符的字符串")
        next_cfg["ssh_private_key_path"] = val.strip()

    for secret_key in ("usage_api_token", "cloud_api_key"):
        if secret_key in incoming:
            val = incoming[secret_key]
            if not isinstance(val, str) or len(val.strip()) > 512:
                raise ValueError(f"{secret_key} 必须为不超过 512 字符的字符串")
            if val.strip():
                next_cfg[secret_key] = val.strip()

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
            if not (0 <= ival <= 1000):
                raise ValueError(f"{key} 必须在 0–1000 之间")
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
        status_reason = "请先在设置中配置 GetMac Usage API Token"
    elif any_allocatable:
        provider_status = "ready"
        status_reason = None
    else:
        provider_status = "degraded"
        status_reason = "所有规格当前均不可分配（请检查 M4 免费分钟余量或开关）"

    return {
        "provider_id": PROVIDER_ID,
        "display_name": cfg["display_name"],
        "enabled": bool(cfg["enabled"]),
        "status": provider_status,
        "status_reason": status_reason,
        "updated_at": now,
    }
