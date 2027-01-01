"""CircleCI assembly of the shared ProviderDomain and ephemeral Runner contract."""
from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import datetime, timezone
from uuid import uuid4

from runnermeld_provider_base.abi import AtelierDomain, DomainExecutionFailed
from runnermeld_provider_base.domain import ProviderDomain, fail
from runnermeld_provider_base.contracts import BOOL, COUNT, STRING
from runnermeld_provider_base.handlers import register_handlers
from runnermeld_provider_base.lifecycle import AdapterUnavailable, IdentityConflict, VERSION
from runnermeld_provider_base.store import StorageReadError
from runnermeld_provider_base.publication import ACTIVE_RESOURCE_STATES, SupplyFacts
from runnermeld_provider_base.reservation import ReservationIdentity

from .client import CircleCiApiError, CircleCiClient
from .managed import CircleCiAdapter
from .quota import BillingBaseline, projection, reservation_credits
from .shapes import SHAPES
from .state import (
    FIELDS, API_BASE, FREE_MACOS_JOB_LIMIT, PROVIDER_ID, build_settings_schema, default_config,
    default_quota, default_specs, format_config, free_job_limit, validate_config_update,
)


def apply_spec_updates(config, next_config, _specs, resources, _updates):
    if (any(config.get(key) != next_config.get(key) for key in default_config() if key not in {"enabled", "display_name", "max_concurrent_jobs"})
            and any(row.get("state") in ACTIVE_RESOURCE_STATES
                    or row.get("runner_runtime", {}).get("cleanup") == "pending" for row in resources.values())):
        fail("conflict", "Cannot change CircleCI host binding while resources or cleanup are outstanding")
    return []


@dataclass(frozen=True)
class CircleCiSupply(SupplyFacts):
    catalog: dict | None = None
    baseline: dict | None = None
    org_id: str | None = None
    host_ready: bool = False

    def project(self, config, specs, resources, provider_id):
        builtins = default_specs()
        for sid, spec in builtins.items():
            spec["enabled"] = specs.get(sid, {}).get("enabled", True)
            if self.catalog and sid in self.catalog:
                spec.update(self.catalog[sid])
        specs.clear()
        specs.update(builtins)
        now = datetime.now(timezone.utc)
        rates = {sid: value["credits_per_min"] for sid, value in (self.catalog or {}).items()
                 if value.get("credits_per_min") is not None}
        budget = projection(self.baseline, resources, now, self.org_id, rates,
                            free_plan=config.get("free_plan_confirmed"))
        if budget is None:
            return super().project(config, specs, resources, provider_id)
        balance = budget["dimensions"][0]
        ready = [sid for sid in builtins if self.host_ready and sid in rates]
        costs = {sid: reservation_credits(rates[sid]) for sid in ready}
        balance["admission_costs"] = {sid: cost for sid, cost in costs.items() if builtins[sid]["enabled"]}
        stages = {}
        limit = free_job_limit(config)
        for sid, spec in builtins.items():
            if sid in ready:
                spec["capacity"] = min(limit, FREE_MACOS_JOB_LIMIT) if spec["os"] == "macos" else limit
                spec["capabilities"] = {"runner_lifecycle_version": VERSION, "stoppable": True}
                stages[sid] = (("healthy", None) if balance["remaining"] >= costs[sid]
                               else ("blocked", "circleci_free_budget_insufficient"))
            else:
                stages[sid] = ("blocked", "circleci_host_not_configured" if not self.host_ready
                               else "circleci_catalog_unavailable")
        pool = ({"pool_id": "circleci-free", "name": "CircleCI Free · 组织共享并发上限", "limit": limit,
                 "spec_ids": list(builtins)},) if ready else ()
        return SupplyFacts(budget, pools=pool, stages=stages, status_reasons={
            "degraded": "circleci_free_admission_unverified",
        }).project(config, specs, resources, provider_id)


class CircleCiComputeProvider(ProviderDomain):
    def __init__(self, sdk_domain, client_factory=CircleCiClient):
        self._client_factory = client_factory
        adapter = CircleCiAdapter(self, self._client, self.registration_binding)
        super().__init__(
            sdk_domain, PROVIDER_ID, default_config=default_config, default_specs=default_specs,
            settings_schema=build_settings_schema, validate_config=validate_config_update,
            apply_spec_updates=apply_spec_updates, format_config=format_config,
            runtime_adapter=adapter, allocate_identity=self.reservation_identity, fetch_supply=self.fetch_circleci_supply,
        )
        self._supply = CircleCiSupply(default_quota())
        self.billing = BillingBaseline(self.store)

    async def start_domain(self, *background):
        await super().start_domain(self.refresh_billing, *background)

    async def refresh_billing(self):
        # Reuse the common supply reconciliation; only the export receipt is polled.
        while True:
            try:
                state = await self.store.read_one("circleci-billing") or {}
                request = state.get("request") or {}
                await asyncio.sleep(45 if request.get("job") else 300)
                await self.reconcile({"quota_only": True})
            except (DomainExecutionFailed, StorageReadError):
                await asyncio.sleep(60)

    def _client(self, config):
        return self._client_factory(API_BASE, config.get("api_token", ""))

    async def bound_pipeline(self, config, client):
        return await client.resolve_host_binding(
            config.get("project_slug", ""), org_slug=config.get("org_slug", ""),
            repository=config.get("host_repository", ""), definition_id=config.get("definition_id", ""),
            branch=config.get("host_branch", ""),
        )

    async def _cluster_projection_resources(self):
        # Use one ledger read for both occupied slots and unbilled terminal
        # debits. A terminal transition cannot fall between two queries.
        resources = await self.store.load_resources()
        occupied = {rid: row for rid, row in resources.items() if row["state"] in ACTIVE_RESOURCE_STATES}
        return occupied, resources

    def reservation_identity(self, spec):
        rid = f"cci-{uuid4().hex}"
        rate = spec["credits_per_min"]
        return ReservationIdentity(rid, rid, "creating", {"circleci_reservation": {
            "org": self._supply.org_id, "credits_rate": rate, "credits_reserved": reservation_credits(rate),
        }})

    async def registration_binding(self, config, org):
        if (not config.get("enabled") or not config.get("host_revision")
                or config.get("free_plan_confirmed") is not True):
            raise IdentityConflict("circleci_free_admission_unverified")
        try:
            client = self._client(config)
            binding = await self.bound_pipeline(config, client)
            project = await client.get_project(binding.project_slug)
            if project.get("organization_id") == org:
                return binding
        except CircleCiApiError:
            pass
        raise IdentityConflict("circleci_host_binding_unverified")

    async def settle_late_usage(self, config):
        """Retry late native timestamps without holding an already released VM slot."""
        if not hasattr(self.store.sdk, "storage_query"):
            return
        rows = await self.store.load_resources()
        now = datetime.now(timezone.utc)
        candidates = [r["resource_id"] for r in rows.values() if (
            r.get("state") == "released"
            and r.get("circleci_run", {}).get("pipeline")
            and r["circleci_run"].get("estimated_credits") is None
            and r["circleci_run"].get("billing_ended_at", "").startswith(now.strftime("%Y-%m")))]
        # Native workflow may be terminal before billing timestamps are
        # published. Retry the oldest unresolved receipts in bounded batches.
        if not candidates:
            return
        candidates.sort()
        offset = getattr(self, "_usage_retry_offset", 0) % len(candidates)
        self._usage_retry_offset = offset + 3
        for rid in (candidates[offset:] + candidates[:offset])[:3]:
            async with self._runtime_lock(rid):
                row = await self.store.load_resource(rid)
                if not row or row.get("state") != "released":
                    continue
                receipt = row.get("circleci_run", {})
                if receipt.get("estimated_credits") is not None:
                    continue
                resource = self.managed.adapter.open_resource(config, row)
                try:
                    workflow, _, host, ended = await resource.held_or_host(receipt)
                    if ended and host:
                        resource.settle_terminal_usage(receipt, workflow, host)
                        if receipt.get("estimated_credits") is not None:
                            await self.store.save_resource(row)
                except (AdapterUnavailable, IdentityConflict, KeyError, TypeError, ValueError):
                    continue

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
        org_id = snapshot = None
        host_ready = False
        try:
            if config.get("project_slug") and config.get("org_slug"):
                p = await client.get_project(config["project_slug"])
                if (isinstance(p, dict) and p.get("slug") == config["project_slug"]
                        and config["project_slug"].rsplit("/", 1)[0] == config["org_slug"]):
                    org_id = p.get("organization_id")
                    if isinstance(org_id, str) and org_id:
                        snapshot = await self.billing.update(client, org_id)
                        if snapshot:
                            await self.settle_late_usage(config)
            if snapshot and config.get("free_plan_confirmed") and config.get("host_revision"):
                await self.bound_pipeline(config, client)
                host_ready = True
        except (CircleCiApiError, StorageReadError):
            pass
        quota = default_quota()
        if snapshot is not None:
            quota["dimensions"] = [{"name": "circleci_billed_credits", "label": "CircleCI 已入账用量",
                                    "scope": "provider", "unit": "credit",
                                    "used": snapshot["used"], "display": {"used": snapshot["used"], "unit": "credit"}}]
            quota["observed_at"] = snapshot["through"]
        return CircleCiSupply(quota, catalog=observed, baseline=snapshot, org_id=org_id,
                              host_ready=host_ready, status_reasons={"degraded": "circleci_free_admission_unverified"})


domain = AtelierDomain("provider_circleci")
provider = CircleCiComputeProvider(domain)
register_handlers(domain, provider, PROVIDER_ID, {
    **dict.fromkeys(FIELDS, STRING),
    "enabled": BOOL, "free_plan_confirmed": BOOL, "max_concurrent_jobs": COUNT,
})


if __name__ == "__main__":
    asyncio.run(domain.run_async(on_start=provider.start_domain, on_close=provider.close_domain))
