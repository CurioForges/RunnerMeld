"""CNB ordinary-build settings and free-core-second observations."""
from __future__ import annotations

import re
from datetime import datetime, timezone

from runnermeld_provider_base.publication import utc_now

from .build import DEFAULT_CPU_CORES, validate_branch

PROVIDER_ID = "provider_cnb"
API_BASE = "https://api.cnb.cool"
CI_METRIC = "ci_in_sec"
CI_DIMENSION = "ci_cpu_core_hours"
CI_QUOTA_LABEL = "普通构建免费额度"
SLUG = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]*(?:/[A-Za-z0-9][A-Za-z0-9_.-]*)*")


def default_config():
    return {"display_name": "CNB Cloud", "enabled": True, "org_slug": "",
            "build_repo": "", "build_branch": "main", "api_token": ""}


def default_specs():
    return {
        f"linux-{arch}": {
            "spec_id": f"linux-{arch}", "display_name": label, "os": "linux", "arch": arch,
            "enabled": True, "capacity": 1, "lifecycle_mode": "ephemeral",
            "hardware": {"cpu_cores": DEFAULT_CPU_CORES, "memory_mb": 6144},
            "boot_timeout_seconds": 180, "capabilities": {},
        }
        for arch, label in (("x64", "CNB Linux x64"), ("arm64", "CNB Linux ARM64"))
    }


def default_quota():
    return {"status": "unknown", "label": CI_QUOTA_LABEL, "dimensions": [], "observed_at": utc_now()}


def is_configured(config):
    org, repo = config.get("org_slug"), config.get("build_repo")
    return (isinstance(org, str) and SLUG.fullmatch(org) is not None
            and isinstance(repo, str) and SLUG.fullmatch(repo) is not None
            and repo.startswith(org + "/") and bool(config.get("api_token")))


def free_core_seconds(item):
    value = item.get("free") if isinstance(item, dict) else None
    return value if type(value) is int and value >= 0 else None


def remaining_free_core_seconds(quota, volume, metric):
    free = free_core_seconds(quota.get(metric))
    used = volume.get(metric)
    frozen = volume.get("freeze_" + metric, 0)
    if free is None or type(used) is not int or used < 0 or type(frozen) is not int or frozen < 0:
        return None
    return max(0, free - used - frozen)


def build_quota_from_cnb(quota, volume):
    remaining = remaining_free_core_seconds(quota, volume, CI_METRIC)
    if remaining is None:
        return default_quota()
    free = free_core_seconds(quota[CI_METRIC])
    used, frozen = volume[CI_METRIC], volume.get("freeze_" + CI_METRIC, 0)
    now = datetime.now(timezone.utc)
    reset = datetime(now.year + (now.month == 12), now.month % 12 + 1, 1, tzinfo=timezone.utc)
    platforms = ["Linux x64", "Linux ARM64"]
    remaining_minutes, limit_minutes = (v // (DEFAULT_CPU_CORES * 60) for v in (remaining, free))
    return {
        "status": "authoritative", "label": CI_QUOTA_LABEL, "observed_at": utc_now(),
        "dimensions": [{
            "name": CI_DIMENSION, "label": CI_QUOTA_LABEL, "scope": "group", "unit": "core_hour",
            **{k: round(v / 3600, 2) for k, v in
               (("limit", free), ("used", used), ("frozen", frozen), ("remaining", remaining))},
            "runtime_reference": {
                "platforms": platforms,
                "cpu_cores": DEFAULT_CPU_CORES,
                "remaining_minutes": remaining_minutes,
                "limit_minutes": limit_minutes,
            },
            "display": {
                "unit": "minute", "remaining": remaining_minutes, "limit": limit_minutes,
                "spec_ids": list(default_specs()),
                "note": " / ".join(platforms) + f" 共享 · 按 {DEFAULT_CPU_CORES} 核换算",
                "occupied_percent": (free - remaining) / free * 100 if free else 0,
            },
            "reset_at": reset.isoformat().replace("+00:00", "Z"),
        }],
    }


def build_settings_schema():
    return {
        "group_title": "CNB Cloud", "group_description": "CNB 普通构建免费额度", "order": 20,
        "sections": [{
            "section_id": "connection", "title": "CNB 连接设置",
            "fields": [
                {"key": "enabled", "widget": "toggle", "label": "启用 CNB", "required": True},
                {"key": "display_name", "widget": "text", "label": "显示名称", "max_length": 64},
                {"key": "org_slug", "widget": "text", "label": "计费组织路径", "max_length": 120},
                {"key": "build_repo", "widget": "text", "label": "普通构建仓库", "max_length": 180},
                {"key": "build_branch", "widget": "text", "label": "构建源分支", "max_length": 180},
                {"key": "api_token", "widget": "secret", "label": "CNB 访问令牌", "max_length": 512},
            ],
        }],
    }


def validate_config_update(current, incoming):
    defaults = default_config()
    if set(incoming) - defaults.keys():
        raise ValueError("Unknown CNB setting")
    config = {key: current.get(key, value) for key, value in defaults.items()}
    for key, value in incoming.items():
        if key == "enabled":
            if type(value) is not bool:
                raise ValueError("enabled must be a boolean")
        else:
            limit = {"display_name": 64, "org_slug": 120, "api_token": 512}.get(key, 180)
            if not isinstance(value, str) or len(value.strip()) > limit:
                raise ValueError(f"Invalid {key}")
            value = value.strip()
            if key == "api_token" and not value:
                continue
            if key == "display_name" and not value:
                raise ValueError("Missing display name")
            if key in {"org_slug", "build_repo"} and value and not SLUG.fullmatch(value):
                raise ValueError(f"Invalid {key}")
            if key == "build_branch":
                validate_branch(value)
        config[key] = value
    org, repo = config["org_slug"], config["build_repo"]
    if org and repo and not repo.startswith(org + "/"):
        raise ValueError("The build repository must belong to the CNB quota organization")
    return config, None


def format_config(config, _specs):
    values = {key: config.get(key, value) for key, value in default_config().items()}
    token = values["api_token"]
    values.update(api_token="", api_token_configured=bool(token),
                  api_token_hint=f"????{token[-4:]}" if len(token) >= 4 else ("????" if token else ""))
    return {"values": values}
