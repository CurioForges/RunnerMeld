"""Azure configuration, specification defaults and organization quota observations."""

from __future__ import annotations

from copy import deepcopy
from datetime import datetime, timezone
from typing import Any


PROVIDER_ID = "provider_azure_pipelines"

def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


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
            "display_name": "Azure Hosted Windows x64 (windows-2025)",
            "vm_image": "windows-2025",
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
        "macos-x64": {
            "spec_id": "macos-x64",
            "display_name": "Azure Hosted macOS x64",
            "vm_image": "macOS-26",
            "enabled": True,
            "allocatable": False,
            "supply_stage": "blocked",
            "allocatable_reason": "unconfigured",
            "capacity": 1,
            "active_count": 0,
            "os": "macos",
            "arch": "x64",
            "lifecycle_mode": "ephemeral",
            "execution_protocols": ["pipeline"],
            "hardware": {"cpu_cores": 3, "memory_mb": 14336, "disk_gb": 14, "gpu": None},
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


def hosted_reset_date(now: datetime) -> str:
    # Microsoft documents the calendar day, not a reset timestamp:
    # https://azure.microsoft.com/en-us/pricing/details/devops/azure-devops-services/#faq
    return now.date().replace(year=now.year + (now.month == 12), month=now.month % 12 + 1, day=1).isoformat()


def build_organization_quota(document, cfg, specs, *, now=None) -> dict[str, Any]:
    fields = (
        "hostedAgentMinutesFreeCount", "hostedAgentMinutesUsedCount",
        "freeHostedLicenseCount", "purchasedHostedLicenseCount",
    )
    if (not isinstance(document, dict)
            or document.get("failedToReachAllProviders") is not False
            or type(document.get("hostedLicensesArePremium")) is not bool
            or any(type(document.get(key)) is not int or document[key] < 0 for key in fields)):
        raise ValueError("incomplete Azure hosted license details")
    limit, used, free_slots, paid_slots = (document[key] for key in fields)
    now = datetime.now(timezone.utc) if now is None else now.astimezone(timezone.utc)
    return {
        "status": "authoritative",
        "organization_quota_status": "authoritative",
        "usage_source": "azure_task_hub_license",
        "free_hosted_license_count": free_slots,
        "purchased_hosted_license_count": paid_slots,
        "hosted_licenses_are_premium": document["hostedLicensesArePremium"],
        "dimensions": [{
            "name": "azure_hosted_minutes", "scope": "provider", "spec_id": None,
            "spec_ids": sorted(specs), "unit": "minute", "limit": limit, "used": used,
            "remaining": max(0, limit - used),
            "soft_limit_remaining": int(cfg.get("minutes_soft_remaining", 120)),
            "hard_limit_remaining": int(cfg.get("minutes_hard_remaining", 30)),
            "label": "每月免费托管额度",
            "reset_date": hosted_reset_date(now),
        }],
        "observed_at": now.isoformat().replace("+00:00", "Z"),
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
                "description": "填写组织名、项目名与 PAT；组织级免费额度查询目前仅验证 Full access 可用。",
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
                        "description": "使用 Azure DevOps 中核实的目标流水线数字 ID，不自动选择第一条。",
                        "placeholder": "例如 7",
                        "max_length": 64,
                        "required": False,
                    },
                    {
                        "key": "api_token",
                        "widget": "secret",
                        "label": "Azure DevOps PAT",
                        "description": "同时用于流水线操作及组织免费额度查询；后者当前仅验证 Full access 可用。回读脱敏、留空保原值。",
                        "placeholder": "输入 Azure DevOps PAT",
                        "required": False,
                    },
                ],
            },
            {
                "section_id": "thresholds",
                "title": "月度免费托管分钟保护水位线",
                "description": "额度由组织级 Azure 接口返回；失败时不使用项目记录估算。",
                "fields": [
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
                            {"key": "os", "widget": "text", "label": "OS"},
                            {"key": "arch", "widget": "text", "label": "Architecture"},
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
    next_cfg.pop("default_branch", None)  # Old deployments could point at a temporary branch.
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

    for key in ("organization", "project", "pipeline_id"):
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
            platform = {key: str(item[key]).strip().lower() for key in ("os", "arch")
                        if item.get(key)}
            if (("os" in platform and platform["os"] not in {"linux", "windows", "macos"})
                or ("arch" in platform and platform["arch"] not in {"x64", "arm64"})):
                raise ValueError(f"spec_capacities[{idx}]: invalid OS or architecture")
            parsed_specs.append(
                {
                    "spec_id": sid,
                    **platform,
                    "vm_image": vmi,
                    "capacity": int(cap),
                    "enabled": bool(item.get("enabled", True)),
                }
            )
        spec_updates = parsed_specs

    return next_cfg, spec_updates
