"""Kernel entry point for the Local Provider v1 domain."""

import asyncio

from atelier_sdk import AtelierDomain

from runnermeld_provider_base.intake import fail, register_handlers


async def admit_local(_intent):
    raise fail("unavailable", "Local resource admission and execution are not yet available")


def create_domain(admit=admit_local):
    domain = AtelierDomain("provider_local")
    register_handlers(domain, admit)
    return domain


if __name__ == "__main__":
    asyncio.run(create_domain().run_async())
