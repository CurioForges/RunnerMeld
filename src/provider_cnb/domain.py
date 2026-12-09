"""CNB assembly of the shared Provider domain and ordinary-build quota."""
from __future__ import annotations

import asyncio
from uuid import uuid4

from atelier_sdk import AtelierDomain
from runnermeld_provider_base.domain import ProviderDomain, fail
from runnermeld_provider_base.handlers import register_handlers
from runnermeld_provider_base.lifecycle import AdapterUnavailable
from runnermeld_provider_base.publication import ACTIVE_RESOURCE_STATES, SupplyFacts
from runnermeld_provider_base.reservation import ReservationIdentity

from .client import CnbApiError, CnbClient
from .state import (
    API_BASE, PROVIDER_ID, build_quota_from_cnb, build_settings_schema, default_config,
    default_quota, default_specs, format_config, is_configured, validate_config_update,
)


def reservation_identity(_spec):
    rid = f"cnb-{uuid4().hex}"
    return ReservationIdentity(rid, rid, "creating")


def apply_spec_updates(config, next_config, _specs, resources, _updates):
    target = ("org_slug", "build_repo", "build_branch")
    if (any(config.get(key) != next_config[key] for key in target)
            and any(row.get("state") in ACTIVE_RESOURCE_STATES for row in resources.values())):
        fail("conflict", "Cannot change CNB build target while resources occupy capacity")
    return []


class CnbRuntimeUnavailable:
    """Do not admit workloads before the authenticated host adapter is attached."""

    def open_resource(self, _config, _resource):
        raise AdapterUnavailable()

    async def release_compute(self, _config, _resource, _operation_id):
        raise AdapterUnavailable()


class CnbComputeProvider(ProviderDomain):
    def __init__(self, sdk_domain, client_factory=CnbClient):
        self._client_factory = client_factory
        super().__init__(
            sdk_domain, PROVIDER_ID, default_config=default_config, default_specs=default_specs,
            settings_schema=build_settings_schema, validate_config=validate_config_update,
            apply_spec_updates=apply_spec_updates, format_config=format_config,
            runtime_adapter=CnbRuntimeUnavailable(), allocate_identity=reservation_identity,
            fetch_supply=self.fetch_cnb_supply,
        )

    async def fetch_cnb_supply(self, config, specs):
        if not is_configured(config):
            return SupplyFacts(default_quota(), status_reasons={"degraded": "cnb_not_configured"})
        client = self._client_factory(API_BASE, config["api_token"])
        try:
            quota, volume = await asyncio.gather(client.get_charge_quota(config["org_slug"]),
                                                  client.get_charge_volume(config["org_slug"]))
        except CnbApiError:
            return SupplyFacts(default_quota(), status_reasons={"degraded": "cnb_quota_unavailable"})
        quota = build_quota_from_cnb(quota, volume)
        reason = "cnb_managed_host_unavailable"
        return SupplyFacts(quota, stages={sid: ("blocked", reason) for sid in specs},
                           status_reasons={"degraded": reason if quota["status"] == "authoritative"
                                           else "cnb_quota_unavailable"})


domain = AtelierDomain("provider_cnb")
provider = CnbComputeProvider(domain)
register_handlers(domain, provider)


if __name__ == "__main__":
    asyncio.run(domain.run_async(on_start=provider.start_domain, on_close=provider.close_domain))
