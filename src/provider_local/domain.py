"""Local / LAN Host Compute Provider Domain (`provider_local`).

Exposes the local machine (and optional LAN host entries) through the exact
same 10-handler compute contract as cloud providers. Strictly consumer-agnostic.
Backed directly by `store_provider_local` as the sole SSOT (zero resident business replicas).
"""

from __future__ import annotations

import asyncio
import os
from typing import Any

from runnermeld_provider_base.abi import AtelierDomain
from runnermeld_provider_base.domain import ProviderDomain
from runnermeld_provider_base.contracts import BOOL, COUNT, ID, STRING, array, record
from runnermeld_provider_base.handlers import register_handlers

from .adapter import LocalRunnerAdapter, legacy_access_descriptor, reservation_identity

from .resident import LeaseChannel, LeaseEndpoint, WorkerPeer

from .state import (
    PROVIDER_ID,
    apply_spec_updates,
    build_settings_schema,
    default_config,
    default_specs,
    format_config,
    local_supply_facts,
    validate_config_update,
)

domain = AtelierDomain("provider_local")


class LocalComputeProvider(ProviderDomain):
    """Self-hosted local/LAN compute provider backed directly by `store_provider_local`."""

    def __init__(self, sdk_domain: Any) -> None:
        self.adapter = LocalRunnerAdapter()
        self.lease_endpoint = None
        super().__init__(
            sdk_domain, PROVIDER_ID, default_config=default_config, default_specs=default_specs,
            settings_schema=build_settings_schema, validate_config=validate_config_update,
            apply_spec_updates=apply_spec_updates, format_config=format_config, supply_facts=self._supply_facts,
            runtime_adapter=self.adapter, allocate_identity=reservation_identity,
            legacy_access=legacy_access_descriptor,
        )

    def _supply_facts(self, cfg, specs, resources):
        channel = self.adapter.channel
        return local_supply_facts(cfg, specs, resources, channel.peer.host if channel and channel.ready else None)


provider = LocalComputeProvider(domain)


register_handlers(domain, provider, PROVIDER_ID, {
    "enabled": BOOL, "display_name": STRING, "workspace_root": STRING,
    "runner_binary": STRING, "runner_supervisor": STRING,
    "spec_capacities": array(record({"spec_id": ID, "capacity": COUNT}, {
        "host": ID, "enabled": BOOL, "resident": BOOL, "resident_arch": STRING,
    })),
})


async def _on_start() -> None:
    binding = domain.bindings.get("gitea_runner")
    peer_path = os.environ.get("RUNNERMELD_LOCAL_RESIDENT_PEER")
    if binding or peer_path:
        if not (binding and peer_path):
            raise RuntimeError("A Local resident peer and a kernel-managed port are both required")
        provider.adapter.channel = LeaseChannel(WorkerPeer.load(peer_path))
        provider.lease_endpoint = LeaseEndpoint(binding, provider.adapter.channel)
    await provider.start_domain()
    if provider.adapter.channel:
        provider.resident_watch = asyncio.create_task(_supply_watch())


async def _supply_watch():
    # Publish only changes to worker connectivity, not each heartbeat.
    last = None
    while True:
        ready = provider.adapter.channel.ready
        if ready != last:
            try:
                await provider.reconcile({})
            except Exception:
                await asyncio.sleep(2)
                continue
            last = ready
        await asyncio.sleep(1)


async def _on_close():
    watch = getattr(provider, "resident_watch", None)
    if watch:
        watch.cancel()
        await asyncio.gather(watch, return_exceptions=True)
    if provider.lease_endpoint:
        await provider.lease_endpoint.close()
    await provider.close_domain()


if __name__ == "__main__":
    asyncio.run(domain.run_async(on_start=_on_start, on_close=_on_close))
