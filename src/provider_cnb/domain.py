"""CNB assembly of the shared Provider domain and ordinary-build quota."""
from __future__ import annotations

import asyncio
import os
from uuid import uuid4

from runnermeld_provider_base.abi import AtelierDomain
from runnermeld_provider_base.domain import ProviderDomain, fail
from runnermeld_provider_base.contracts import BOOL, STRING
from runnermeld_provider_base.handlers import register_handlers
from runnermeld_provider_base.lifecycle import AdapterUnavailable, IdentityConflict, VERSION
from runnermeld_provider_base.publication import ACTIVE_RESOURCE_STATES, SupplyFacts
from runnermeld_provider_base.reservation import ReservationIdentity
from runnermeld_provider_base.store import StorageReadError

from .client import CnbApiError, CnbClient
from .deployment import load_artifacts
from .managed import CnbRuntimeAdapter, free_build_allowed
from .state import (
    API_BASE, PROVIDER_ID, build_quota_from_cnb, build_settings_schema, default_config,
    default_quota, default_specs, format_config, is_configured, validate_config_update,
)


def reservation_identity(_spec):
    rid = f"cnb-{uuid4().hex}"
    return ReservationIdentity(rid, rid, "creating")


def apply_spec_updates(config, next_config, _specs, resources, _updates):
    target = ("org_slug", "build_repo", "build_branch", "api_token")
    if (any(config.get(key) != next_config[key] for key in target)
            and any(row.get("state") in ACTIVE_RESOURCE_STATES for row in resources.values())):
        fail("conflict", "Cannot change CNB build target while resources occupy capacity")
    return []


class CnbComputeProvider(ProviderDomain):
    def __init__(self, sdk_domain, client_factory=CnbClient, *, artifacts=None):
        self._client_factory = client_factory
        if artifacts is None:
            artifacts = load_artifacts(os.environ.get("RUNNERMELD_CNB_HOST_MANIFEST"))
        self._artifacts = artifacts
        adapter = CnbRuntimeAdapter(self, self._client, artifacts)
        super().__init__(
            sdk_domain, PROVIDER_ID, default_config=default_config, default_specs=default_specs,
            settings_schema=build_settings_schema, validate_config=validate_config_update,
            apply_spec_updates=apply_spec_updates, format_config=format_config,
            runtime_adapter=adapter, allocate_identity=reservation_identity,
            fetch_supply=self.fetch_cnb_supply,
        )

    def _client(self, config):
        return self._client_factory(API_BASE, config["api_token"])

    def project(self, config, specs, resources):
        # CNB defines the two fixed shapes. Persisted rows supply operator
        # enablement, not the authoritative hardware or per-shape capacity.
        builtins = default_specs()
        for sid, spec in builtins.items():
            spec["enabled"] = specs.get(sid, {}).get("enabled", True)
            if spec["arch"] in self._artifacts:
                spec["capabilities"] = {"runner_lifecycle_version": VERSION, "stoppable": True}
        specs.clear()
        specs.update(builtins)
        return super().project(config, specs, resources)

    async def reconcile(self, data):
        result = await super().reconcile(data)
        if not isinstance(data, dict) or data.get("backfill_compute_usage") is not True:
            return result
        try:
            async with self.lock:
                resources = await self.store.load_resources()
        except StorageReadError as exc:
            fail("storage_error", str(exc), retryable=True)
        recent = sorted((row for row in resources.values()
                         if row["state"] == "released" and row.get("compute_usage") is None
                         and (row.get("cnb_run") or {}).get("submission") == "accepted"),
                        key=lambda row: row.get("created_at", ""), reverse=True)[:30]
        updated = []
        try:
            async with asyncio.timeout(12):
                for i in range(0, len(recent), 4):
                    await asyncio.gather(*(self._backfill_usage(row["resource_id"], updated)
                                           for row in recent[i:i + 4]))
        except TimeoutError:
            pass  # Existing rows can be retried on the next explicit reconciliation.
        for rid in updated:
            await self._notify_changed("resource", f"res:{rid}")
        result["compute_usage_backfilled"] = len(updated)
        return result

    async def _backfill_usage(self, rid, updated):
        lock = self._runtime_lock(rid)
        if lock.locked():
            return
        try:
            async with lock:
                async with self.lock:
                    config, _ = await self.store.load_config(self.default_config)
                    row = await self.store.load_resource(rid)
                if not row or row["state"] != "released" or row.get("compute_usage") is not None:
                    return
                resource = self.managed.adapter.open_resource(config, row)
                receipt, build = await resource.build()
                if resource.record_compute_usage(receipt, build):
                    await self.store.save_resource(row)
                    updated.append(rid)
        except (StorageReadError, AdapterUnavailable, IdentityConflict):
            return  # Display-only evidence; never re-open capacity or replay a release.

    async def fetch_cnb_supply(self, config, specs):
        if not is_configured(config):
            return SupplyFacts(default_quota(), status_reasons={"degraded": "cnb_not_configured"})
        client = self._client(config)
        try:
            quota, volume = await asyncio.gather(client.get_charge_quota(config["org_slug"]),
                                                  client.get_charge_volume(config["org_slug"]))
        except CnbApiError:
            return SupplyFacts(default_quota(), status_reasons={"degraded": "cnb_quota_unavailable"})
        projection = build_quota_from_cnb(quota, volume)
        reason = ("cnb_quota_unavailable" if projection["status"] != "authoritative"
                  else "cnb_free_only_quota_unconfirmed" if not free_build_allowed(quota, volume)
                  else None)
        specs = default_specs()
        eligible = sorted(sid for sid, spec in specs.items() if spec["arch"] in self._artifacts)
        stages = {sid: ("healthy", None) if sid in eligible and not reason
                  else ("blocked", reason if sid in eligible else "cnb_managed_host_unavailable")
                  for sid in specs}
        # One shared allocation budget; never count the same free balance twice.
        pools = ({"pool_id": "cnb-build-free", "name": "CNB ordinary build", "limit": 1,
                  "spec_ids": eligible},) if eligible else ()
        return SupplyFacts(projection, pools=pools, stages=stages,
                           status_reasons={"degraded": reason or "cnb_managed_host_unavailable"})


domain = AtelierDomain("provider_cnb")
provider = CnbComputeProvider(domain)
register_handlers(domain, provider, PROVIDER_ID, {
    "enabled": BOOL,
    **dict.fromkeys(("display_name", "org_slug", "build_repo", "build_branch", "api_token"), STRING),
})


if __name__ == "__main__":
    asyncio.run(domain.run_async(on_start=provider.start_domain, on_close=provider.close_domain))
