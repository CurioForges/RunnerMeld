"""Pure state model, host auto-detection, and settings schema for provider_local.

Auto-detects the current host's OS, CPU architecture, and core count on startup,
publishes independent on-demand capacity for the direct host and SSH Docker nodes.
"""

from __future__ import annotations

import os
import re
from runnermeld_provider_base.domain import fail
from runnermeld_provider_base.lifecycle import VERSION
import platform
from pathlib import Path
from copy import deepcopy
from typing import Any

from runnermeld_provider_base.publication import ACTIVE_RESOURCE_STATES, SupplyFacts, utc_now


PROVIDER_ID = "provider_local"
LOCAL_HOSTS = {"localhost", "127.0.0.1"}
SSH_HOST = r"(?:[A-Za-z0-9_][A-Za-z0-9_.-]*@)?[A-Za-z0-9][A-Za-z0-9.-]*"
DOCKER_IMAGE = r"[a-zA-Z0-9][a-zA-Z0-9_./:@-]{0,254}"
DOCKER_KEYS = ("docker_bundle_root", "docker_runner_sha256", "docker_image")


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
        "docker_bundle_root": "",
        "docker_runner_sha256": "",
        "docker_image": "",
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
            "capacity": 4,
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
                    {"key": "docker_bundle_root", "widget": "text", "label": "SSH Docker host runtime directory", "required": False},
                    {"key": "docker_runner_sha256", "widget": "text", "label": "SSH Docker Runner SHA-256", "required": False},
                    {"key": "docker_image", "widget": "text", "label": "SSH Docker job image", "required": False},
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
                            {"key": "docker_arch", "widget": "text", "label": "SSH Docker architecture (x64 / arm64; blank for direct host)", "required": False},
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

    rules = {
        "docker_bundle_root": r"/(?:[A-Za-z0-9_][A-Za-z0-9_.-]*/)*[A-Za-z0-9_][A-Za-z0-9_.-]*",
        "docker_runner_sha256": r"[0-9a-f]{64}",
        "docker_image": DOCKER_IMAGE,
    }
    for key, pattern in rules.items():
        if key in incoming:
            value = incoming[key]
            if not isinstance(value, str) or len(value) > 500 or (value and not re.fullmatch(pattern, value)):
                raise ValueError(f"Invalid {key}")
            next_cfg[key] = value

    if "spec_capacities" in incoming:
        raw_list = incoming["spec_capacities"]
        if not isinstance(raw_list, list) or not raw_list:
            raise ValueError("spec_capacities must contain at least one specification; disable it instead to offer no capacity")
        parsed_specs: list[dict[str, Any]] = []
        seen = set()
        for idx, item in enumerate(raw_list):
            if not isinstance(item, dict):
                raise ValueError(f"spec_capacities[{idx}] must be an object")
            sid = item.get("spec_id")
            host = item.get("host", "localhost")
            cap = item.get("capacity")
            enabled = item.get("enabled", True)
            if not isinstance(sid, str) or not sid.strip() or not isinstance(host, str) or not host.strip():
                raise ValueError(f"spec_capacities[{idx}] needs a spec ID and a hostname")
            sid, host = sid.strip(), host.strip()
            if sid in seen:
                raise ValueError(f"duplicate spec_id: {sid}")
            seen.add(sid)
            if not isinstance(enabled, bool):
                raise ValueError(f"spec_capacities[{idx}].enabled must be boolean")
            if type(cap) not in (int, float) or not 1 <= cap <= 32 or int(cap) != cap:
                raise ValueError(f"spec_capacities[{idx}].capacity must be an integer between 1 and 32")
            docker_arch = item.get("docker_arch") or ""
            if docker_arch:
                if (docker_arch not in {"x64", "arm64"} or host in LOCAL_HOSTS
                        or not re.fullmatch(SSH_HOST, host) or len(host) > 253):
                    raise ValueError("SSH Docker requires a separate SSH host and Linux x64 or arm64")
                if any(spec["host"] == host and spec["docker_arch"] for spec in parsed_specs):
                    raise ValueError("One Docker capacity entry is allowed per SSH host")
            parsed_specs.append({"spec_id": sid, "host": host, "capacity": int(cap), "enabled": enabled,
                                 "docker_arch": docker_arch})
        spec_updates = parsed_specs

    return next_cfg, spec_updates


def local_supply_facts(
    cfg: dict[str, Any],
    specs: dict[str, dict[str, Any]],
    resources: dict[str, dict[str, Any]],
) -> SupplyFacts:
    host_os, host_arch, _ = detect_local_platform()
    managed_ready = host_os in {"windows", "linux"} and all(
        bool(cfg.get(key)) and Path(cfg[key]).is_absolute() and Path(cfg[key]).is_file()
        for key in ("runner_binary", "runner_supervisor")
    )

    stages = {}
    direct_specs = []
    for sid, spec in specs.items():
        capabilities = spec.setdefault("capabilities", {})
        capabilities.pop("gitea_native_runner", None)
        docker = bool(spec.get("docker_arch")) and spec.get("host") not in LOCAL_HOSTS
        direct = spec.get("host") in LOCAL_HOSTS
        if direct:
            direct_specs.append(sid)
        if ((docker and all(cfg.get(key) for key in DOCKER_KEYS))
                or (direct and managed_ready and (spec.get("os"), spec.get("arch")) == (host_os, host_arch))):
            capabilities["runner_lifecycle_version"] = VERSION
        else:
            capabilities.pop("runner_lifecycle_version", None)
        if docker:
            stages[sid] = ("healthy", None) if "runner_lifecycle_version" in capabilities else ("blocked", "docker_runtime_not_configured")
        else:
            stages[sid] = ("healthy", None) if direct else ("blocked", "remote_runtime_not_configured")

    pools = ({"pool_id": "local-slots", "name": "Local Host slots",
              "limit": max(1, int(cfg.get("max_concurrent_slots", 4))), "spec_ids": tuple(direct_specs)},) if direct_specs else ()
    return SupplyFacts(
        quota=build_local_quota(specs, resources),
        pools=pools,
        stages=stages,
        status_reasons={"disabled": "本机算力池开关已关闭", "degraded": "所有节点规格均已停用"},
    )


def format_config(config: dict[str, Any], specs: dict[str, dict[str, Any]]) -> dict[str, Any]:
    values = deepcopy(config)
    values["spec_capacities"] = [
        {
            "spec_id": spec["spec_id"],
            "host": spec.get("host", "localhost"),
            "capacity": int(spec["capacity"]),
            "enabled": bool(spec["enabled"]),
            **({"docker_arch": spec["docker_arch"]} if spec.get("docker_arch") else {}),
        }
        for spec in sorted(specs.values(), key=lambda s: s["spec_id"])
    ]
    return {"values": values}


def apply_spec_updates(config, next_cfg, specs, resources, spec_updates):
    if any(config.get(k) != next_cfg.get(k) for k in ("workspace_root", "runner_binary", "runner_supervisor")):
        if any(r.get("runner_contract") == VERSION and (
            r["state"] != "released" or r["runner_runtime"]["cleanup"] == "pending"
        ) for r in resources.values()):
            fail("conflict", "Cannot change Local Runner paths while managed obligations remain")

    def outstanding(res):
        return res.get("state") in ACTIVE_RESOURCE_STATES or res.get("runner_runtime", {}).get("cleanup") == "pending"

    if any(config.get(k) != next_cfg.get(k) for k in DOCKER_KEYS):
        if any(r.get("provider_instance_ref") not in LOCAL_HOSTS and outstanding(r) for r in resources.values()):
            fail("conflict", "Cannot change Docker runtime settings with outstanding allocations")

    removed_ids: list[str] = []
    if spec_updates is not None:
        incoming_ids = {item["spec_id"] for item in spec_updates}
        removed_ids = [sid for sid in list(specs.keys()) if sid not in incoming_ids]
        for sid in removed_ids:
            if any(r.get("spec_id") == sid and outstanding(r)
                   for r in resources.values()):
                fail("conflict", f"规格 '{sid}' 仍有活跃资源，无法删除")
        for sid in removed_ids:
            specs.pop(sid, None)
        now = utc_now()
        for item in spec_updates:
            sid = item["spec_id"]
            host = item["host"]
            if sid in specs:
                if (specs[sid].get("host") != host or specs[sid].get("docker_arch", "") != item["docker_arch"]) and any(r.get("spec_id") == sid
                    and r.get("state") in ACTIVE_RESOURCE_STATES for r in resources.values()):
                    fail("conflict", "Cannot repoint a specification with active allocations")
                specs[sid]["host"] = host
                specs[sid]["capacity"] = item["capacity"]
                specs[sid]["enabled"] = item["enabled"]
                is_local = host in ("localhost", "127.0.0.1")
                os_name, arch, _ = detect_local_platform() if is_local else ("unknown", "unknown", 0)
                specs[sid].update({"os":os_name, "arch":arch, "execution_protocols":["host" if is_local else "ssh"]})
            else:
                is_local = host in ("localhost", "127.0.0.1")
                os_name, arch, _ = detect_local_platform() if is_local else ("unknown", "unknown", 0)
                specs[sid] = {
                    "spec_id": sid,
                    "display_name": f"{'Local' if is_local else 'LAN'} {sid} ({host})",
                    "host": host,
                    "enabled": item["enabled"],
                    "allocatable": True,
                    "supply_stage": "healthy",
                    "allocatable_reason": None,
                    "capacity": item["capacity"],
                    "active_count": 0,
                    "os": os_name,
                    "arch": arch,
                    "lifecycle_mode": "ephemeral",
                    "execution_protocols": ["host"] if is_local else ["ssh"],
                    "hardware": {"cpu_cores": 4, "memory_mb": 16384, "disk_gb": 100, "gpu": None},
                    "boot_timeout_seconds": 30,
                    "capabilities": {"stoppable": False, "persistent_workspace": True},
                    "updated_at": now,
                }

            spec = specs[sid]
            spec.pop("native", None)
            spec["capabilities"].pop("gitea_native_runner", None)
            spec["lifecycle_mode"] = "ephemeral"
            if item["docker_arch"]:
                spec.update(docker_arch=item["docker_arch"], os="linux", arch=item["docker_arch"],
                            execution_protocols=["docker"], boot_timeout_seconds=120)
            else:
                spec.pop("docker_arch", None)

    return removed_ids
