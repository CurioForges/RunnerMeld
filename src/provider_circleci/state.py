"""CircleCI catalog identities and settings; no estimated free entitlement."""
from __future__ import annotations

import re
from uuid import UUID

from runnermeld_provider_base.publication import utc_now

from .shapes import SHAPES

PROVIDER_ID = "provider_circleci"
API_BASE = "https://circleci.com/api/v2"
# Published plan ceilings, not observations of this organization's live usage.
# https://circleci.com/pricing/#compare-plans
FREE_ORGANIZATION_JOB_LIMIT = 30
FREE_MACOS_JOB_LIMIT = 1
DEFAULT_SHARED_JOB_LIMIT = 3


def free_job_limit(config):
    override = config.get("max_concurrent_jobs", 0)
    return override or DEFAULT_SHARED_JOB_LIMIT

FIELDS = {
    "display_name": "显示名称", "org_slug": "CircleCI 组织路径", "project_slug": "CircleCI 项目路径",
    "definition_id": "流水线定义 ID", "host_repository": "宿主 GitHub 仓库",
    "host_branch": "受保护的宿主分支", "host_revision": "宿主版本（提交 SHA）",
    "api_token": "CircleCI 个人令牌",
}
SECRETS = {"api_token"}


def default_config():
    return {**dict.fromkeys(FIELDS, ""), "display_name": "CircleCI", "enabled": False, "free_plan_confirmed": False, "max_concurrent_jobs": 0}


def default_specs():
    result = {}
    for sid, (system, arch, resource_class) in SHAPES.items():
        name = {"linux": "Linux", "windows": "Windows", "macos": "macOS"}[system]
        result[sid] = {
            "spec_id": sid, "display_name": f"CircleCI {name} {arch}",
            "os": system, "arch": arch, "resource_class": resource_class, "enabled": True,
            "capacity": 0, "lifecycle_mode": "ephemeral", "execution_protocols": ["pipeline"],
            "hardware": {}, "capabilities": {}, "boot_timeout_seconds": 300, "updated_at": utc_now(),
        }
    return result


def default_quota():
    return {"status": "unknown", "observed_at": utc_now(), "dimensions": []}


def build_settings_schema():
    return {
        "group_title": "CircleCI", "group_description": "CircleCI 免费托管运行器", "order": 30,
        "sections": [{"section_id": "connection", "title": "CircleCI 连接",
                      "fields": [{"key": "enabled", "widget": "toggle", "label": "启用 CircleCI"},
                                 {"key": "free_plan_confirmed", "widget": "toggle", "label": "已确认此组织使用 Free 套餐"},
                                 {"key": "max_concurrent_jobs", "widget": "number", "label": "共享并发上限",
                                  "description": "0 使用默认 3，可按组织实际情况调整；macOS 最多 1。",
                                  "min": 0, "max": FREE_ORGANIZATION_JOB_LIMIT, "step": 1, "integer": True},
                                 *({"key": key, "widget": "secret" if key in SECRETS else "text",
                                    "label": title, "max_length": 256} for key, title in FIELDS.items())]}],
    }


def validate_config_update(current, incoming):
    cfg = {key: current.get(key, value) for key, value in default_config().items()}
    if set(incoming) - cfg.keys():
        raise ValueError("Unknown CircleCI setting")
    for key, value in incoming.items():
        if key in {"enabled", "free_plan_confirmed"}:
            if type(value) is not bool:
                raise ValueError("Expected a boolean")
        elif key == "max_concurrent_jobs":
            if type(value) is not int or not 0 <= value <= FREE_ORGANIZATION_JOB_LIMIT:
                raise ValueError("Invalid CircleCI concurrency limit")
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
            if key == "host_revision" and value and not re.fullmatch(r"[0-9a-f]{40}", value):
                raise ValueError("Invalid CircleCI host revision")
        cfg[key] = value
    return cfg, None


def format_config(config, _specs):
    values = {key: config.get(key, value) for key, value in default_config().items()}
    for key in SECRETS:
        values[key + "_configured"] = bool(values[key])
        values[key] = ""
    return {"values": values}
