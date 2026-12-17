"""Kernel entry point for the Local Provider v1 domain."""

import asyncio
from pathlib import Path

from atelier_sdk import AtelierDomain

from runnermeld_provider_base.intake import fail, register_handlers


CONFIG_SCHEMA = {
    "group_title": "Local Host",
    "group_description": "本机算力池的已保存设置",
    "order": 60,
    "sections": [
        {
            "section_id": "general",
            "title": "本机设置",
            "fields": [
                {"key": "enabled", "widget": "toggle", "label": "启用"},
                {"key": "display_name", "widget": "text", "label": "显示名称"},
                {"key": "workspace_root", "widget": "text", "label": "默认工作目录"},
                {"key": "runner_binary", "widget": "text", "label": "Runner 程序路径"},
                {"key": "runner_supervisor", "widget": "text", "label": "Supervisor 程序路径"},
                {"key": "max_concurrent_slots", "widget": "number", "label": "旧配置的并发槽位", "integer": True},
            ],
        },
        {
            "section_id": "local_spec",
            "source": "local_spec",
            "title": "本机规格",
            "fields": [
                {"key": "spec_id", "widget": "text", "label": "规格 ID"},
                {"key": "capacity", "widget": "number", "label": "并发槽位", "integer": True},
            ],
        },
    ],
}

RUNNER_PATHS = ("workspace_root", "runner_binary", "runner_supervisor")


def validate_config_update(current, candidate, changes):
    if "display_name" in changes:
        name = candidate["display_name"].strip()
        if not 1 <= len(name) <= 64:
            raise fail("invalid_request", "display_name must contain 1 to 64 characters")
        candidate["display_name"] = name

    if "workspace_root" in changes:
        path = candidate["workspace_root"].strip()
        if len(path) > 240:
            raise fail("invalid_request", "workspace_root must contain at most 240 characters")
        candidate["workspace_root"] = path

    for key in ("runner_binary", "runner_supervisor"):
        if key in changes:
            path = candidate[key].strip()
            if len(candidate[key]) > 500 or (path and not Path(path).is_absolute()):
                raise fail("invalid_request", f"{key} must be empty or an absolute Provider host path")
            candidate[key] = path

    if "max_concurrent_slots" in changes and candidate["max_concurrent_slots"] < 0:
        raise fail("invalid_request", "max_concurrent_slots must be nonnegative")

    replaced_spec = None
    if {"spec_id", "capacity"} & changes.keys():
        spec = candidate["local_spec"]
        if "spec_id" in changes:
            spec["spec_id"] = spec["spec_id"].strip()
        if not spec.get("spec_id") or "capacity" not in spec:
            raise fail("invalid_request", "Local specification requires a nonempty spec_id and capacity")
        if "capacity" in changes and spec["capacity"] < 0:
            raise fail("invalid_request", "capacity must be nonnegative")
        previous_spec = current.get("local_spec", {}).get("spec_id")
        if previous_spec != spec["spec_id"]:
            replaced_spec = previous_spec

    runner_identity_changed = any(current.get(key, "") != candidate.get(key, "") for key in RUNNER_PATHS)
    return runner_identity_changed, replaced_spec


def local_capacity(config, spec_id):
    spec = config.get("local_spec")
    if spec is None:
        raise fail("unavailable", "Local specification has not been configured", retryable=True)
    if spec_id != spec["spec_id"]:
        raise fail("invalid_intent", "Request does not target the configured Local specification")
    capacity = spec["capacity"]
    if type(capacity) is not int or capacity < 0:
        raise fail("unavailable", "Local specification capacity is invalid", retryable=True)
    return capacity


def create_domain():
    domain = AtelierDomain("provider_local")
    register_handlers(domain, local_capacity, CONFIG_SCHEMA, validate_config_update)
    return domain


if __name__ == "__main__":
    asyncio.run(create_domain().run_async())
