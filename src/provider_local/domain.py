"""Local / LAN Host Compute Provider Domain (`provider_local`).

Exposes the local machine (and optional LAN host entries) through the exact
same 10-handler compute contract as cloud providers. Strictly consumer-agnostic.
Backed directly by `store_provider_local` as the sole SSOT (zero resident business replicas).
"""

from __future__ import annotations

import asyncio
from typing import Any

from atelier_sdk import AtelierDomain
from runnermeld_provider_base.domain import ProviderDomain
from runnermeld_provider_base.handlers import register_handlers

from .adapter import LocalRunnerAdapter, legacy_access_descriptor, reservation_identity

from .state import (
    PROVIDER_ID,
    apply_spec_updates,
    build_settings_schema,
    default_config,
    default_specs,
    format_config,
    recompute_spec_admission,
    validate_config_update,
)

domain = AtelierDomain("provider_local")


class LocalComputeProvider(ProviderDomain):
    """Self-hosted local/LAN compute provider backed directly by `store_provider_local`."""

    def __init__(self, sdk_domain: Any) -> None:
        super().__init__(
            sdk_domain, PROVIDER_ID, default_config=default_config, default_specs=default_specs,
            settings_schema=build_settings_schema, validate_config=validate_config_update,
            apply_spec_updates=apply_spec_updates, format_config=format_config, project=recompute_spec_admission,
            runtime_adapter=LocalRunnerAdapter(), allocate_identity=reservation_identity,
            legacy_access=legacy_access_descriptor,
        )

provider = LocalComputeProvider(domain)


register_handlers(domain, provider)


async def _on_start() -> None:
    await provider.start_domain(provider.observe_managed)


_on_close = provider.close_domain


if __name__ == "__main__":
    asyncio.run(domain.run_async(on_start=_on_start, on_close=_on_close))
