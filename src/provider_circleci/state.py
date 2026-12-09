"""CircleCI catalog identities and settings; no estimated free entitlement."""
from __future__ import annotations

import re
from uuid import UUID
from urllib.parse import urlsplit

from runnermeld_provider_base.publication import utc_now

PROVIDER_ID = "provider_circleci"
API_BASE = "https://circleci.com/api/v2"
SHAPES = {
    "macos-arm64": ("macos", "arm64", "m4pro.medium"),
    "linux-x64": ("linux", "x64", "medium"),
    "linux-arm64": ("linux", "arm64", "arm.medium"),
    "windows-x64": ("windows", "x64", "windows.medium"),
}
FIELDS = {
    "display_name": "显示名称", "org_slug": "CircleCI 组织路径", "project_slug": "CircleCI 项目路径",
    "definition_id": "流水线定义 ID", "host_repository": "宿主 GitHub 仓库",
    "host_branch": "受保护的宿主分支", "host_revision": "宿主版本（提交 SHA）",
    "api_token": "CircleCI 个人令牌", "host_callback_url": "CircleCI 宿主 HTTPS 回调地址",
}
SECRETS = {"api_token"}


def default_config():
    return {**dict.fromkeys(FIELDS, ""), "display_name": "CircleCI", "enabled": False, "free_plan_confirmed": False, "native_context": False}


def default_specs():
    result = {}
    for sid, (system, arch, resource_class) in SHAPES.items():
        name = {"linux": "Linux", "windows": "Windows", "macos": "macOS"}[system]
        result[sid] = {
            "spec_id": sid, "display_name": f"CircleCI {name} {arch}",
            "os": system, "arch": arch, "resource_class": resource_class, "enabled": True,
            "capacity": 1, "lifecycle_mode": "ephemeral", "execution_protocols": ["pipeline"],
            "hardware": {}, "capabilities": {}, "boot_timeout_seconds": 300, "updated_at": utc_now(),
        }
    return result


def default_quota():
    return {"status": "unknown", "observed_at": utc_now(), "dimensions": []}


def build_settings_schema():
    return {
        "group_title": "CircleCI", "group_description": "CircleCI 免费托管运行器", "order": 30,
        "sections": [{"section_id": "connection", "title": "CircleCI 连接",
                      "fields": [{"key": "native_context", "widget": "toggle", "label": "使用 CircleCI 原生 Context（不需要回调）"},
                                 {"key": "enabled", "widget": "toggle", "label": "启用 CircleCI"},
                                 {"key": "free_plan_confirmed", "widget": "toggle", "label": "已确认此组织使用 Free 套餐"},
                                 *({"key": key, "widget": "secret" if key in SECRETS else "text",
                                    "label": title, "max_length": 256} for key, title in FIELDS.items())]}],
    }


def validate_config_update(current, incoming):
    cfg = {key: current.get(key, value) for key, value in default_config().items()}
    if set(incoming) - cfg.keys():
        raise ValueError("Unknown CircleCI setting")
    for key, value in incoming.items():
        if key in {"enabled", "free_plan_confirmed", "native_context"}:
            if type(value) is not bool:
                raise ValueError("Expected a boolean")
        else:
            if not isinstance(value, str) or len(value.strip()) > 256:
                raise ValueError(f"Invalid {key}")
            value = value.strip()
            if key in SECRETS and not value:
                continue
            if key == "display_name" and not value:
                raise ValueError(f"Missing {key}")
            if key == "definition_id" and value:
                value = str(UUID(value))
            if key == "host_callback_url" and value:
                validate_callback_url(value)
            if key == "host_revision" and value and not re.fullmatch(r"[0-9a-f]{40}", value):
                raise ValueError("Invalid CircleCI host revision")
        cfg[key] = value
    return cfg, None


def validate_callback_url(url):
    parts = urlsplit(url)
    if (parts.scheme != "https" or not parts.hostname or parts.username is not None
            or parts.password is not None or parts.query or parts.fragment
            or parts.path != "/runnermeld/circleci/host"):
        raise ValueError("Expected a dedicated CircleCI HTTPS host endpoint")
    return url


def format_config(config, _specs):
    values = {key: config.get(key, value) for key, value in default_config().items()}
    for key in SECRETS:
        values[key + "_configured"] = bool(values[key])
        values[key] = ""
    return {"values": values}
