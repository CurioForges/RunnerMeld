"""Local / LAN Host Compute Provider Domain (`provider_local`).

Exposes the local machine (and optional LAN host entries) through the exact
same 10-handler compute contract as cloud providers. Strictly consumer-agnostic.
Backed directly by `store_provider_local` as the sole SSOT (zero resident business replicas).
"""

from __future__ import annotations

import asyncio
import os
from typing import Any

from atelier_sdk import AtelierDomain
from runnermeld_provider_base.domain import ProviderDomain
from runnermeld_provider_base.handlers import register_handlers

from .adapter import LocalRunnerAdapter, legacy_access_descriptor, reservation_identity
from .runner_gateway import RunnerGateway, RunnerPeer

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
        self.runner_gateway = None
        super().__init__(
            sdk_domain, PROVIDER_ID, default_config=default_config, default_specs=default_specs,
            settings_schema=build_settings_schema, validate_config=validate_config_update,
            apply_spec_updates=apply_spec_updates, format_config=format_config, supply_facts=local_supply_facts,
            runtime_adapter=LocalRunnerAdapter(), allocate_identity=reservation_identity,
            legacy_access=legacy_access_descriptor,
        )

    async def admit_resident_fetch(self, peer: RunnerPeer) -> bool:
        async with self.lock:
            cfg, _ = await self.store.load_config(self.default_config)
            specs, _ = await self.store.load_specs(self.default_specs)
            spec = specs.get(peer.spec_id, {})
            native = spec.get("native") or {}
            if not cfg.get("enabled") or not spec.get("enabled") or (
                native.get("id"), native.get("name")
            ) != (peer.runner_id, peer.runner_name):
                return False
            capacity = spec.get("capacity")
        if type(capacity) is not int or capacity < 1:
            return False
        receipt = await self.sdk.request(
            "cluster.get_resident_runner_usage", "GetResidentRunnerUsage",
            data={"gitea_url": peer.upstream, "runner_id": peer.runner_id, "runner_name": peer.runner_name},
            timeout=6,
        )
        running = receipt["data"].get("running")
        if type(running) is not int or not 0 <= running < capacity:
            return False
        # Recheck enablement after the network observation. In-flight accepted
        # assignments are never cancelled when the capacity is disabled.
        async with self.lock:
            latest, _ = await self.store.load_config(self.default_config)
            specs, _ = await self.store.load_specs(self.default_specs)
            current = specs.get(peer.spec_id, {})
            return bool(latest.get("enabled") and current.get("enabled")
                        and current.get("native") == native and current.get("capacity") == capacity)


provider = LocalComputeProvider(domain)


register_handlers(domain, provider)


async def _on_start() -> None:
    await provider.start_domain()
    binding = domain.bindings.get("gitea_runner")
    config_path = os.environ.get("RUNNERMELD_LOCAL_RUNNER_GATEWAY")
    if config_path or binding:
        if not (config_path and binding):
            raise RuntimeError("Local Runner configuration and managed gitea_runner port must be supplied together")
        peer = RunnerPeer.load(config_path)
        provider.runner_gateway = RunnerGateway(binding, peer, lambda: provider.admit_resident_fetch(peer))


async def _on_close():
    if provider.runner_gateway is not None:
        await provider.runner_gateway.close()
    await provider.close_domain()


if __name__ == "__main__":
    asyncio.run(domain.run_async(on_start=_on_start, on_close=_on_close))
