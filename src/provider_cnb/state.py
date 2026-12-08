"""Pure compute state model, quota evaluation, and settings schema for provider_cnb.

Manages CNB Cloud-Native Dev workspace specifications, monthly core-hour quota
dimensions (CPU and GPU), admission stages, and declarative UI settings without
any upper-layer consumer coupling.
"""

from __future__ import annotations

from copy import deepcopy

from .build import DEFAULT_CPU_CORES, render as validate_build_branch
from datetime import datetime, timezone
from typing import Any


PROVIDER_ID = "provider_cnb"

ACTIVE_RESOURCE_STATES = frozenset({"creating", "starting", "ready", "stopping", "releasing", "uncertain"})
TERMINAL_RESOURCE_STATES = frozenset({"released", "failed"})

STAGE_SEVERITY = {
    "healthy": 0,
    "soft_limit": 1,
    "blocked": 2,
    "hard_limit": 3,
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
        "display_name": "CNB Cloud",
        "enabled": True,
        "api_base": "https://api.cnb.cool",
        "org_slug": "",
        "workspace_repo": "",
        "build_branch": "main",
        "api_token": "",
        "quota_policy": "strict_free",
        "cpu_soft_remaining_hours": 40,
        "cpu_hard_remaining_hours": 10,
        "gpu_soft_remaining_hours": 40,
        "gpu_hard_remaining_hours": 10,
    }


def default_specs() -> dict[str, dict[str, Any]]:
    """Specs are auto-discovered from CNB's live free quotas during reconcile."""
    return {}


def make_cnb_spec(
    spec_id: str,
    *,
    display_name: str,
    branch: str,
    arch_tag: str,
    arch: str,
    cpu_cores: int,
    memory_mb: int,
    disk_gb: int,
    gpu: str | None,
    quota_dimension: str,
    capacity: int = 2,
    enabled: bool = True,
) -> dict[str, Any]:
    return {
        "spec_id": spec_id,
        "display_name": display_name,
        "branch": branch,
        "arch_tag": arch_tag,
        "quota_dimension": quota_dimension,
        "enabled": enabled,
        "allocatable": False,
        "supply_stage": "blocked",
        "allocatable_reason": "unconfigured",
        "capacity": capacity,
        "active_count": 0,
        "os": "linux",
        "arch": arch,
        "lifecycle_mode": "ephemeral",
        "execution_protocols": ["ssh"],
        "hardware": {"cpu_cores": cpu_cores, "memory_mb": memory_mb, "disk_gb": disk_gb, "gpu": gpu},
        "boot_timeout_seconds": 240 if gpu else 180,
        "capabilities": {"stoppable": True, "persistent_workspace": False},
        "updated_at": utc_now(),
    }


def sync_specs_from_cnb_quota(
    specs: dict[str, dict[str, Any]],
    quota_resp: dict[str, Any],
) -> list[str]:
    """Auto-discover free-tier CNB specs grouped by canonical arch tag and quota dimension.

    Returns a list of spec_ids removed because their free quota is unavailable (0).
    """
    cpu_free = _sec_to_hours(free_core_seconds(quota_resp.get("dev_in_sec")))
    gpu_free = _sec_to_hours(free_core_seconds(quota_resp.get("dev_gpu_in_sec")))
    removed: list[str] = []

    if cpu_free > 0:
        if "linux-x64" not in specs:
            specs["linux-x64"] = make_cnb_spec(
                "linux-x64",
                display_name="CNB Linux x64 (cnb:arch:amd64)",
                branch="main",
                arch_tag="cnb:arch:amd64",
                arch="x64",
                cpu_cores=8,
                memory_mb=16384,
                disk_gb=64,
                gpu=None,
                quota_dimension="dev_cpu_core_hours",
                capacity=2,
                enabled=True,
            )
        else:
            specs["linux-x64"].setdefault("arch_tag", "cnb:arch:amd64")
            specs["linux-x64"]["quota_dimension"] = "dev_cpu_core_hours"

        if "linux-arm64" not in specs:
            specs["linux-arm64"] = make_cnb_spec(
                "linux-arm64",
                display_name="CNB Linux ARM64 (cnb:arch:arm64:v8)",
                branch="arm64",
                arch_tag="cnb:arch:arm64:v8",
                arch="arm64",
                cpu_cores=8,
                memory_mb=16384,
                disk_gb=64,
                gpu=None,
                quota_dimension="dev_cpu_core_hours",
                capacity=2,
                enabled=True,
            )
        else:
            specs["linux-arm64"].setdefault("arch_tag", "cnb:arch:arm64:v8")
            specs["linux-arm64"]["quota_dimension"] = "dev_cpu_core_hours"

    if gpu_free > 0:
        if "linux-x64-gpu" not in specs:
            specs["linux-x64-gpu"] = make_cnb_spec(
                "linux-x64-gpu",
                display_name="CNB Linux x64 GPU (cnb:arch:amd64:gpu)",
                branch="gpu",
                arch_tag="cnb:arch:amd64:gpu",
                arch="x64",
                cpu_cores=16,
                memory_mb=32768,
                disk_gb=100,
                gpu="cnb-gpu",
                quota_dimension="dev_gpu_core_hours",
                capacity=1,
                enabled=True,
            )
        else:
            specs["linux-x64-gpu"].setdefault("arch_tag", "cnb:arch:amd64:gpu")
            specs["linux-x64-gpu"]["quota_dimension"] = "dev_gpu_core_hours"
    else:
        # Remove auto-seeded GPU spec when org has no free GPU quota and no active resources
        if "linux-x64-gpu" in specs and int(specs["linux-x64-gpu"].get("active_count", 0)) == 0:
            specs.pop("linux-x64-gpu", None)
            removed.append("linux-x64-gpu")

    return removed


def default_quota() -> dict[str, Any]:
    return {
        "status": "unknown",
        "dimensions": [],
        "observed_at": utc_now(),
    }


def is_configured(cfg: dict[str, Any]) -> bool:
    return bool(
        str(cfg.get("org_slug") or "").strip()
        and str(cfg.get("workspace_repo") or "").strip()
        and str(cfg.get("api_token") or "").strip()
    )


def free_core_seconds(item: Any) -> int | None:
    """Swagger QuotaItem.total includes paid and preferential allowance."""
    value = item.get("free") if isinstance(item, dict) else None
    return value if type(value) is int and value >= 0 else None


def remaining_free_core_seconds(quota: dict, volume: dict, metric: str) -> int | None:
    free = free_core_seconds(quota.get(metric))
    used = volume.get(metric)
    frozen = volume.get("freeze_" + metric)
    if frozen is None:
        frozen = 0  # CNB omits the optional field when no volume is frozen.
    if free is None or type(used) is not int or used < 0 or type(frozen) is not int or frozen < 0:
        return None
    return max(0, free - used - frozen)


def _sec_to_hours(val: Any) -> float:
    try:
        return round(max(0.0, float(val or 0)) / 3600.0, 2)
    except (TypeError, ValueError):
        return 0.0


def build_quota_from_cnb(
    quota_resp: dict[str, Any],
    volume_resp: dict[str, Any],
    cfg: dict[str, Any],
    specs: dict[str, dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Translate CNB `/charge/quota` + `/charge/volume` (core-seconds) into native `core_hour` dimensions."""
    reset_at = next_month_reset_iso()
    dimensions: list[dict[str, Any]] = []
    spec_map = specs or {}

    cpu_spec_ids = sorted(
        sid
        for sid, s in spec_map.items()
        if (s.get("quota_dimension") or ("dev_gpu_core_hours" if s.get("hardware", {}).get("gpu") else "dev_cpu_core_hours"))
        == "dev_cpu_core_hours"
    )
    gpu_spec_ids = sorted(
        sid
        for sid, s in spec_map.items()
        if (s.get("quota_dimension") or ("dev_gpu_core_hours" if s.get("hardware", {}).get("gpu") else "dev_cpu_core_hours"))
        == "dev_gpu_core_hours"
    )

    cpu_limit = _sec_to_hours(free_core_seconds(quota_resp.get("dev_in_sec")))
    cpu_remaining = remaining_free_core_seconds(quota_resp, volume_resp, "dev_in_sec")
    cpu_used = round(
        _sec_to_hours(volume_resp.get("dev_in_sec")) + _sec_to_hours(volume_resp.get("freeze_dev_in_sec")),
        2,
    )
    if cpu_remaining is not None:
        dimensions.append(
            {
                "name": "dev_cpu_core_hours",
                "scope": "spec" if len(cpu_spec_ids) == 1 else "group",
                "spec_id": cpu_spec_ids[0] if len(cpu_spec_ids) == 1 else None,
                "spec_ids": cpu_spec_ids,
                "unit": "core_hour",
                "limit": cpu_limit,
                "used": cpu_used,
                "remaining": _sec_to_hours(cpu_remaining),
                "soft_limit_remaining": int(cfg.get("cpu_soft_remaining_hours", 40)),
                "hard_limit_remaining": int(cfg.get("cpu_hard_remaining_hours", 10)),
                "reset_at": reset_at,
            }
        )

    gpu_limit = _sec_to_hours(free_core_seconds(quota_resp.get("dev_gpu_in_sec")))
    gpu_remaining = remaining_free_core_seconds(quota_resp, volume_resp, "dev_gpu_in_sec")
    gpu_used = round(
        _sec_to_hours(volume_resp.get("dev_gpu_in_sec")) + _sec_to_hours(volume_resp.get("freeze_dev_gpu_in_sec")),
        2,
    )
    if gpu_remaining is not None and (gpu_limit > 0 or gpu_used > 0):
        dimensions.append(
            {
                "name": "dev_gpu_core_hours",
                "scope": "spec" if len(gpu_spec_ids) == 1 else "group",
                "spec_id": gpu_spec_ids[0] if len(gpu_spec_ids) == 1 else None,
                "spec_ids": gpu_spec_ids,
                "unit": "core_hour",
                "limit": gpu_limit,
                "used": gpu_used,
                "remaining": _sec_to_hours(gpu_remaining),
                "soft_limit_remaining": int(cfg.get("gpu_soft_remaining_hours", 40)),
                "hard_limit_remaining": int(cfg.get("gpu_hard_remaining_hours", 10)),
                "reset_at": reset_at,
            }
        )

    # Independent ordinary-build pool. This projection must never participate
    # in legacy Workspace admission or double-count the two Linux architectures.
    ci_remaining = remaining_free_core_seconds(quota_resp, volume_resp, "ci_in_sec")
    if ci_remaining is not None:
        ci_free = free_core_seconds(quota_resp.get("ci_in_sec"))
        ci_used = volume_resp["ci_in_sec"]
        ci_frozen = volume_resp.get("freeze_ci_in_sec") or 0
        cores = DEFAULT_CPU_CORES
        dimensions.append({
            "name": "ci_cpu_core_hours",
            "scope": "group",
            "unit": "core_hour",
            "limit": _sec_to_hours(ci_free),
            "used": _sec_to_hours(ci_used),
            "frozen": _sec_to_hours(ci_frozen),
            "remaining": _sec_to_hours(ci_remaining),
            "runtime_reference": {
                "platforms": ["Linux x64", "Linux ARM64"],
                "cpu_cores": cores,
                "remaining_minutes": ci_remaining // (cores * 60),
                "limit_minutes": ci_free // (cores * 60),
            },
            "reset_at": reset_at,
        })

    return {
        "status": "authoritative" if dimensions else "unknown",
        "dimensions": dimensions,
        "observed_at": utc_now(),
    }


def build_settings_schema() -> dict[str, Any]:
    """Declarative UI settings schema registered with `web.register_settings_schema`."""
    return {
        "group_title": "CNB Cloud",
        "group_description": "腾讯云原生开发（cnb.cool）算力供给，按月刷新免费核时额度（1600 核时/月）",
        "order": 20,
        "sections": [
            {
                "section_id": "connection",
                "title": "CNB 平台接入配置",
                "description": "填写顶级组织路径、云原生开发宿主仓库与个人访问令牌（需具备 repo-cnb-trigger、account-engage 等权限）；令牌回读脱敏、不写日志。",
                "fields": [
                    {
                        "key": "enabled",
                        "widget": "toggle",
                        "label": "启用 CNB 算力供给",
                        "description": "关闭后所有 CNB 规格将标记为不可分配，已绑定运行器自动排空下线。",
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
                        "key": "api_base",
                        "widget": "text",
                        "label": "Open API 地址",
                        "placeholder": "https://api.cnb.cool",
                        "max_length": 200,
                        "required": True,
                    },
                    {
                        "key": "org_slug",
                        "widget": "text",
                        "label": "顶级组织路径（org_slug）",
                        "description": "用于调用 /{slug}/-/charge/quota 与 /charge/volume 拉取当月真实剩余核时。",
                        "placeholder": "例如 my-org",
                        "max_length": 120,
                        "required": False,
                    },
                    {
                        "key": "workspace_repo",
                        "widget": "text",
                        "label": "云原生开发宿主仓库（repo）",
                        "description": "包含 .cnb.yml（声明 vscode + ssh 服务）的仓库路径，用于按需启动工作空间。",
                        "placeholder": "例如 my-org/runner-env",
                        "max_length": 180,
                        "required": False,
                    },
                    {
                        "key": "build_branch",
                        "widget": "text",
                        "label": "普通构建源码分支",
                        "description": "x64 与 ARM64 共用此源码分支；节点架构单独指定。",
                        "placeholder": "main",
                        "max_length": 180,
                        "required": False,
                    },
                    {
                        "key": "api_token",
                        "widget": "secret",
                        "label": "CNB 访问令牌（Access Token）",
                        "description": "在 CNB 个人中心生成的访问令牌；保存后立即触发额度对账，留空保持不变。",
                        "placeholder": "输入 CNB Access Token",
                        "required": False,
                    },
                ],
            },
            {
                "section_id": "thresholds",
                "title": "免费额度保护水位线",
                "description": "当月剩余核时低于软限停止新分配，低于硬止损红线立即阻断并触发紧急止损。",
                "fields": [
                    {
                        "key": "quota_policy",
                        "widget": "select",
                        "label": "免费额度保护策略",
                        "options": [
                            {"value": "strict_free", "label": "严格免费（未拉取到权威额度即拒绝分配）"},
                            {"value": "estimated_allowed", "label": "允许估算额度准入"},
                        ],
                        "required": True,
                    },
                    {
                        "key": "cpu_soft_remaining_hours",
                        "widget": "number",
                        "label": "CPU 开发核时软限余量",
                        "unit": "core_hour",
                        "min": 0,
                        "max": 10000,
                        "step": 5,
                        "integer": True,
                        "required": True,
                    },
                    {
                        "key": "cpu_hard_remaining_hours",
                        "widget": "number",
                        "label": "CPU 开发核时硬止损余量",
                        "unit": "core_hour",
                        "min": 0,
                        "max": 10000,
                        "step": 1,
                        "integer": True,
                        "required": True,
                    },
                    {
                        "key": "gpu_soft_remaining_hours",
                        "widget": "number",
                        "label": "GPU 开发核时软限余量",
                        "unit": "core_hour",
                        "min": 0,
                        "max": 10000,
                        "step": 5,
                        "integer": True,
                        "required": True,
                    },
                    {
                        "key": "gpu_hard_remaining_hours",
                        "widget": "number",
                        "label": "GPU 开发核时硬止损余量",
                        "unit": "core_hour",
                        "min": 0,
                        "max": 10000,
                        "step": 1,
                        "integer": True,
                        "required": True,
                    },
                ],
            },
            {
                "section_id": "capacities",
                "title": "算力规格与分支映射（spec.capacity）",
                "description": "每个规格对应宿主仓库中的一个分支（通过分支上的 .cnb.yml 指定 CPU/GPU 档位）与目标并发容量。",
                "fields": [
                    {
                        "key": "spec_capacities",
                        "widget": "kv_list",
                        "label": "规格清单",
                        "max_items": 8,
                        "item_fields": [
                            {"key": "spec_id", "widget": "text", "label": "规格 ID", "required": True},
                            {"key": "branch", "widget": "text", "label": "对应分支", "required": True},
                            {
                                "key": "capacity",
                                "widget": "number",
                                "label": "目标并发",
                                "min": 1,
                                "max": 16,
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

    if "api_base" in incoming:
        val = incoming["api_base"]
        if not isinstance(val, str) or not val.strip().startswith(("http://", "https://")):
            raise ValueError("api_base 必须以 http:// 或 https:// 开头")
        next_cfg["api_base"] = val.strip().rstrip("/")

    for slug_key in ("org_slug", "workspace_repo"):
        if slug_key in incoming:
            val = incoming[slug_key]
            if not isinstance(val, str) or len(val.strip()) > 180:
                raise ValueError(f"{slug_key} 必须为不超过 180 字符的字符串")
            next_cfg[slug_key] = val.strip().strip("/")

    if "build_branch" in incoming:
        branch = incoming["build_branch"]
        if not isinstance(branch, str):
            raise ValueError("CNB build branch is invalid")
        branch = branch.strip()
        validate_build_branch(branch, "x64", 1)
        next_cfg["build_branch"] = branch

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

    for key in (
        "cpu_soft_remaining_hours",
        "cpu_hard_remaining_hours",
        "gpu_soft_remaining_hours",
        "gpu_hard_remaining_hours",
    ):
        if key in incoming:
            raw = incoming[key]
            if isinstance(raw, bool) or not isinstance(raw, (int, float)) or int(raw) != raw:
                raise ValueError(f"{key} 必须为整数")
            ival = int(raw)
            if not (0 <= ival <= 10000):
                raise ValueError(f"{key} 必须在 0–10000 之间")
            next_cfg[key] = ival

    if next_cfg["cpu_hard_remaining_hours"] > next_cfg["cpu_soft_remaining_hours"]:
        raise ValueError("CPU 硬止损余量不能大于软限余量")
    if next_cfg["gpu_hard_remaining_hours"] > next_cfg["gpu_soft_remaining_hours"]:
        raise ValueError("GPU 硬止损余量不能大于软限余量")

    if "spec_capacities" in incoming:
        raw_list = incoming["spec_capacities"]
        if not isinstance(raw_list, list):
            raise ValueError("spec_capacities 必须为数组")
        parsed_specs: list[dict[str, Any]] = []
        for idx, item in enumerate(raw_list):
            if not isinstance(item, dict):
                raise ValueError(f"spec_capacities[{idx}] 必须为对象")
            sid = str(item.get("spec_id") or "").strip()
            branch = str(item.get("branch") or "main").strip()
            cap = item.get("capacity")
            if not sid:
                raise ValueError(f"spec_capacities[{idx}].spec_id 不能为空")
            if not branch:
                raise ValueError(f"spec_capacities[{idx}].branch 不能为空")
            if isinstance(cap, bool) or not isinstance(cap, (int, float)) or int(cap) != cap or not (1 <= int(cap) <= 16):
                raise ValueError(f"spec_capacities[{idx}].capacity 必须为 1–16 的整数")
            parsed_specs.append(
                {
                    "spec_id": sid,
                    "branch": branch,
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


def compute_active_core_hours(
    specs: dict[str, dict[str, Any]],
    resources: dict[str, dict[str, Any]],
    now_dt: datetime | None = None,
) -> float:
    """Compute real-time CNB CPU core-hours of currently active (creating/ready) resources."""
    dt_now = now_dt or datetime.now(timezone.utc)
    total = 0.0
    for res in resources.values():
        if str(res.get("state") or "").lower() not in ACTIVE_RESOURCE_STATES:
            continue
        created = _parse_iso_dt(res.get("created_at"))
        if not created:
            continue
        secs = min(7200.0, max(0.0, (dt_now - created).total_seconds()))
        if secs <= 0.0:
            continue
        spec = specs.get(str(res.get("spec_id") or "")) or {}
        cores = float((spec.get("hardware") or {}).get("cpu_cores") or 4.0)
        total += (secs / 3600.0) * cores
    return round(total, 4)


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

    active_ch = compute_active_core_hours(specs, resources)
    for dim in dimensions:
        if dim.get("name") == "dev_cpu_core_hours":
            api_used = float(dim.get("api_used", dim.get("used", 0.0)))
            dim["api_used"] = round(api_used, 4)
            dim["active_local_used"] = active_ch
            eff_used = round(api_used + active_ch, 2)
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

        spec_dim = spec.get("quota_dimension") or (
            "dev_gpu_core_hours" if (spec.get("hardware") or {}).get("gpu") else "dev_cpu_core_hours"
        )
        relevant_dims = [
            d
            for d in dimensions
            if d.get("scope") == "provider"
            or d.get("name") == spec_dim
            or d.get("spec_id") == sid
            or sid in (d.get("spec_ids") or [])
        ]
        if not relevant_dims and cfg.get("quota_policy") == "strict_free":
            spec["supply_stage"] = "blocked"
            spec["allocatable"] = False
            spec["allocatable_reason"] = "quota_dimension_missing"
            continue

        worst_stage = "healthy"
        worst_reason: str | None = None
        for dim in relevant_dims:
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
        status_reason = "请先在设置中配置 CNB 组织路径、宿主仓库与访问令牌"
    elif any_allocatable:
        provider_status = "ready"
        status_reason = None
    else:
        provider_status = "degraded"
        status_reason = "所有规格当前均不可分配（请检查月度额度或规格开关）"

    return {
        "provider_id": PROVIDER_ID,
        "display_name": cfg["display_name"],
        "enabled": bool(cfg["enabled"]),
        "status": provider_status,
        "status_reason": status_reason,
        "updated_at": now,
    }
