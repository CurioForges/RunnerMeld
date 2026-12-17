"""Kernel entry point for the Local Provider v1 domain."""

import asyncio

from atelier_sdk import AtelierDomain

from runnermeld_provider_base.intake import fail, register_handlers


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
    register_handlers(domain, local_capacity)
    return domain


if __name__ == "__main__":
    asyncio.run(create_domain().run_async())
