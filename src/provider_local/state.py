"""Pure state model, host auto-detection, and settings schema for provider_local.

Auto-detects the current host's OS, CPU architecture, and core count on startup,
exposes unlimited local concurrency slots (zero cloud quota burn), and allows
adding extra LAN/SSH hosts via declarative UI settings.
"""

from __future__ import annotations

import os
import platform
from pathlib import Path
from copy import deepcopy
from typing import Any

from runnermeld_provider_base.publication import ACTIVE_RESOURCE_STATES, project_supply, utc_now


PROVIDER_ID = "provider_local"

def detect_local_platform() -> tuple[str, str, int]:
    sys_name = platform.system().lower()
    os_name = {"windows":"windows", "darwin":"macos", "linux":"linux"}.get(sys_name, "unknown")
    mach = platform.machine().lower()
    arch = {"amd64":"x64", "x86_64":"x64", "arm64":"arm64", "aarch64":"arm64"}.get(mach, "unknown")
    cores = os.cpu_count() or 4
    return os_name, arch, cores


def default_config() -> dict[str, Any]:
    return {
        "display_name": "Local Host",
        "enabled": True,
        "workspace_root": "",
        "runner_binary": "",
        "runner_supervisor": "",
        "max_concurrent_slots": 4,
    }


def default_specs() -> dict[str, dict[str, Any]]:
    os_name, arch, cores = detect_local_platform()
    sid = f"{os_name}-{arch}"
    now = utc_now()
    return {
        sid: {
            "spec_id": sid,
            "display_name": f"Local Host ({os_name} {arch} · {cores} vCPU)",
            "host": "localhost",
            "enabled": True,
            "allocatable": True,
            "supply_stage": "healthy",
            "allocatable_reason": None,
            "capacity": 2,
            "active_count": 0,
            "os": os_name,
            "arch": arch,
            "lifecycle_mode": "ephemeral",
            "execution_protocols": ["host"],
            "hardware": {"cpu_cores": cores, "memory_mb": 16384, "disk_gb": 100, "gpu": None},
            "boot_timeout_seconds": 30,
            "capabilities": {"stoppable": False, "persistent_workspace": True},
            "updated_at": now,
        }
    }


def build_local_quota(specs: dict[str, dict[str, Any]], resources: dict[str, dict[str, Any]]) -> dict[str, Any]:
    total_cap = sum(int(s.get("capacity", 0)) for s in specs.values() if s.get("enabled", True))
    active = sum(1 for r in resources.values() if r.get("state") in ACTIVE_RESOURCE_STATES)
    all_spec_ids = sorted(specs.keys())
    return {
        "status": "authoritative",
        "dimensions": [
            {
                "name": "local_concurrency_slots",
                "scope": "provider",
                "spec_id": None,
                "spec_ids": all_spec_ids,
                "unit": "slot",
                "limit": max(1, total_cap),
                "used": active,
                "remaining": max(0, total_cap - active),
                "soft_limit_remaining": 0,
                "hard_limit_remaining": -1,
                "reset_at": None,
            }
        ],
        "observed_at": utc_now(),
    }


def build_settings_schema() -> dict[str, Any]:
    return {
        "group_title": "Local Host",
        "group_description": "本机与局域网自建宿主机算力池（零云端额度消耗，支持本机直跑与局域网 SSH 节点）",
        "order": 60,
        "sections": [
            {
                "section_id": "general",
                "title": "本机算力池配置",
                "description": "自动探测当前宿主机系统与架构，随时启用或调整并发槽位，零外部费用。",
                "fields": [
                    {
                        "key": "enabled",
                        "widget": "toggle",
                        "label": "启用本机/局域网算力供给",
                        "required": True,
                    },
                    {
                        "key": "display_name",
                        "widget": "text",
                        "label": "显示名称",
                        "max_length": 64,
                        "required": True,
                    },
                    {
                        "key": "workspace_root",
                        "widget": "text",
                        "label": "默认工作目录（可选）",
                        "placeholder": "留空使用系统临时隔离目录",
                        "max_length": 240,
                        "required": False,
                    },
                    {"key": "runner_binary", "widget": "text", "label": "Native act_runner binary", "required": False},
                    {"key": "runner_supervisor", "widget": "text", "label": "Local Provider supervisor binary", "required": False},
                ],
            },
            {
                "section_id": "hosts",
                "title": "宿主机与局域网节点规格（spec.capacity）",
                "description": "默认包含当前本机规格；可添加局域网 Linux/macOS/NAS 节点（host 填 user@192.168.x.x）。",
                "fields": [
                    {
                        "key": "spec_capacities",
                        "widget": "kv_list",
                        "label": "节点规格清单",
                        "max_items": 16,
                        "item_fields": [
                            {"key": "spec_id", "widget": "text", "label": "规格 ID", "required": True},
                            {"key": "host", "widget": "text", "label": "目标主机", "required": True},
                            {
                                "key": "capacity",
                                "widget": "number",
                                "label": "并发槽位",
                                "min": 1,
                                "max": 32,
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

    if "workspace_root" in incoming:
        val = incoming["workspace_root"]
        if not isinstance(val, str) or len(val.strip()) > 240:
            raise ValueError("workspace_root 必须为不超过 240 字符的字符串")
        next_cfg["workspace_root"] = val.strip()

    for key in ("runner_binary", "runner_supervisor"):
        if key in incoming:
            path = incoming[key]
            if not isinstance(path, str) or len(path) > 500 or (path.strip() and not Path(path.strip()).is_absolute()):
                raise ValueError(f"{key} must be empty or an absolute Provider host path")
            next_cfg[key] = path.strip()

    if "spec_capacities" in incoming:
        raw_list = incoming["spec_capacities"]
        if not isinstance(raw_list, list):
            raise ValueError("spec_capacities 必须为数组")
        parsed_specs: list[dict[str, Any]] = []
        for idx, item in enumerate(raw_list):
            if not isinstance(item, dict):
                raise ValueError(f"spec_capacities[{idx}] 必须为对象")
            sid = str(item.get("spec_id") or "").strip()
            host = str(item.get("host") or "localhost").strip()
            cap = item.get("capacity")
            if not sid or not host:
                raise ValueError(f"spec_capacities[{idx}] 必须填写 spec_id 与 host")
            if isinstance(cap, bool) or not isinstance(cap, (int, float)) or int(cap) != cap or not (1 <= int(cap) <= 32):
                raise ValueError(f"spec_capacities[{idx}].capacity 必须为 1–32 的整数")
            parsed_specs.append(
                {
                    "spec_id": sid,
                    "host": host,
                    "capacity": int(cap),
                    "enabled": bool(item.get("enabled", True)),
                }
            )
        spec_updates = parsed_specs

    return next_cfg, spec_updates


def recompute_spec_admission(
    cfg: dict[str, Any],
    specs: dict[str, dict[str, Any]],
    resources: dict[str, dict[str, Any]],
) -> tuple[dict[str, Any], dict[str, Any]]:
    host_os, host_arch, _ = detect_local_platform()
    managed_ready = host_os in {"windows", "linux"} and all(
        bool(cfg.get(key)) and Path(cfg[key]).is_absolute() and Path(cfg[key]).is_file()
        for key in ("runner_binary", "runner_supervisor")
    )

    for spec in specs.values():
        capabilities = spec.setdefault("capabilities", {})
        if (managed_ready and spec.get("host") in {"localhost", "127.0.0.1"}
                and (spec.get("os"), spec.get("arch")) == (host_os, host_arch)):
            capabilities["runner_lifecycle_version"] = 1
        else:
            capabilities.pop("runner_lifecycle_version", None)

    meta = project_supply(
        cfg, specs, resources, provider_id=PROVIDER_ID,
        pools=[{"pool_id": "local-slots", "name": "本机共享并发槽",
                "limit": max(1, int(cfg.get("max_concurrent_slots", 4))), "spec_ids": specs.keys()}],
        stages={sid: ("healthy", None) for sid in specs},
        status_reasons={"disabled": "本机算力池开关已关闭", "degraded": "所有节点规格均已停用"},
    )
    return meta, build_local_quota(specs, resources)
