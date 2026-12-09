"""CircleCI assembly of the shared ProviderDomain and ephemeral Runner contract."""
from __future__ import annotations

import asyncio
from dataclasses import dataclass
from uuid import uuid4

from atelier_sdk import AtelierDomain
from runnermeld_provider_base.domain import ProviderDomain, fail
from runnermeld_provider_base.handlers import register_handlers
from runnermeld_provider_base.lifecycle import IdentityConflict, VERSION
from runnermeld_provider_base.publication import ACTIVE_RESOURCE_STATES, SupplyFacts
from runnermeld_provider_base.reservation import ReservationIdentity

from .client import CircleCiApiError, CircleCiClient
from .managed import CircleCiAdapter
from .state import (
    API_BASE, PROVIDER_ID, SHAPES, build_settings_schema, default_config,
    default_quota, default_specs, format_config, validate_config_update,
)


def reservation_identity(_spec):
    rid = f"cci-{uuid4().hex}"
    return ReservationIdentity(rid, rid, "creating")


def apply_spec_updates(config, next_config, _specs, resources, _updates):
    if (any(config.get(key) != next_config.get(key) for key in default_config() if key not in {"enabled", "display_name"})
            and any(row.get("state") in ACTIVE_RESOURCE_STATES
                    or row.get("runner_runtime", {}).get("cleanup") == "pending" for row in resources.values())):
        fail("conflict", "Cannot change CircleCI host binding while resources or cleanup are outstanding")
    return []


async def unverified_free_entitlement(_config):
    # Only an authoritative organization free-cap check may replace this.
    # Neither catalog availability nor rolling Insights spend proves the plan.
    return None


def verified_free(quota):
    return (isinstance(quota, dict) and quota.get("status") == "authoritative"
            and quota.get("free_only") is True)


@dataclass(frozen=True)
class CircleCiSupply(SupplyFacts):
    catalog: dict | None = None

    def project(self, config, specs, resources, provider_id):
        builtins = default_specs()
        for sid, spec in builtins.items():
            spec["enabled"] = specs.get(sid, {}).get("enabled", True)
            if self.catalog and sid in self.catalog:
                spec.update(self.catalog[sid])
        specs.clear()
        specs.update(builtins)
        return super().project(config, specs, resources, provider_id)


class CircleCiComputeProvider(ProviderDomain):
    def __init__(self, sdk_domain, client_factory=CircleCiClient, *,
                 free_entitlement=unverified_free_entitlement):
        self._client_factory = client_factory
        self.free_entitlement = free_entitlement
        adapter = CircleCiAdapter(self, self._client, self.admit)
        super().__init__(
            sdk_domain, PROVIDER_ID, default_config=default_config, default_specs=default_specs,
            settings_schema=build_settings_schema, validate_config=validate_config_update,
            apply_spec_updates=apply_spec_updates, format_config=format_config,
            runtime_adapter=adapter, allocate_identity=reservation_identity, fetch_supply=self.fetch_circleci_supply,
        )
        self._supply = CircleCiSupply(default_quota())

    def _client(self, config):
        return self._client_factory(API_BASE, config.get("api_token", ""))

    async def bound_pipeline(self, config, client):
        return await client.resolve_host_binding(
            config.get("project_slug", ""), org_slug=config.get("org_slug", ""),
            repository=config.get("host_repository", ""), definition_id=config.get("definition_id", ""),
            branch=config.get("host_branch", ""),
        )

    async def admit(self, config, spec_id):
        if (not config.get("enabled") or spec_id != "macos-arm64"
                or not all(config.get(key) for key in ("host_revision", "mailbox_origin", "mailbox_repo",
                                                       "mailbox_branch", "mailbox_token"))
                or not verified_free(await self.free_entitlement(config))):
            raise IdentityConflict("circleci_free_admission_unverified")
        try:
            return await self.bound_pipeline(config, self._client(config))
        except CircleCiApiError:
            raise IdentityConflict("circleci_host_binding_unverified") from None

    async def fetch_circleci_supply(self, config, _specs):
        if not config.get("api_token"):
            return CircleCiSupply(default_quota(), status_reasons={"degraded": "circleci_not_configured"})
        client = self._client(config)
        try:
            catalog = await client.get_resource_classes()
        except CircleCiApiError:
            return CircleCiSupply(default_quota(), status_reasons={"degraded": "circleci_catalog_unavailable"})
        observed = {}
        for sid, (executor, _, resource_class) in SHAPES.items():
            value = catalog.get(executor, {}).get(resource_class)
            if not isinstance(value, dict):
                continue
            cpu, ram, credits = value.get("cpu"), value.get("ram_mb"), value.get("credits_per_min")
            observed[sid] = {
                "hardware": {"cpu_cores": cpu if type(cpu) is int and cpu > 0 else None,
                             "memory_mb": ram if type(ram) is int and ram > 0 else None},
                "credits_per_min": credits if type(credits) is int and credits > 0 else None,
            }
        try:
            quota = await self.free_entitlement(config)
            eligible = "macos-arm64" in observed and observed["macos-arm64"]["credits_per_min"] is not None
            if eligible and verified_free(quota):
                await self.admit(config, "macos-arm64")
                observed["macos-arm64"]["capabilities"] = {"runner_lifecycle_version": VERSION, "stoppable": True}
                return CircleCiSupply(quota, pools=({"pool_id": "circleci-free", "name": "CircleCI Free",
                                                     "limit": 1, "spec_ids": ["macos-arm64"]},),
                                      stages={"macos-arm64": ("healthy", None)}, catalog=observed)
        except IdentityConflict:
            pass
        return CircleCiSupply(default_quota(), catalog=observed,
                              status_reasons={"degraded": "circleci_free_admission_unverified"})


domain = AtelierDomain("provider_circleci")
provider = CircleCiComputeProvider(domain)
register_handlers(domain, provider)


if __name__ == "__main__":
    asyncio.run(domain.run_async(on_start=provider.start_domain, on_close=provider.close_domain))
