"""Kernel entry point for the Local Provider v1 domain."""

import asyncio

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
    register_handlers(domain, local_capacity, CONFIG_SCHEMA)
    return domain


if __name__ == "__main__":
    asyncio.run(create_domain().run_async())
