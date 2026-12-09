"""CircleCI assembly of the shared ProviderDomain and ephemeral Runner contract."""
from __future__ import annotations

import asyncio
import os
from dataclasses import dataclass
from datetime import datetime, timezone
from uuid import uuid4

from atelier_sdk import AtelierDomain, DomainExecutionFailed
from runnermeld_provider_base.domain import ProviderDomain, fail
from runnermeld_provider_base.handlers import register_handlers
from runnermeld_provider_base.lifecycle import AdapterUnavailable, IdentityConflict, VERSION
from runnermeld_provider_base.store import StorageReadError
from runnermeld_provider_base.publication import ACTIVE_RESOURCE_STATES, SupplyFacts
from runnermeld_provider_base.reservation import ReservationIdentity

from .client import CircleCiApiError, CircleCiClient
from .managed import CircleCiAdapter, WORKFLOW, JOB
from .quota import BillingBaseline, projection
from .state import (
    API_BASE, PROVIDER_ID, SHAPES, build_settings_schema, default_config,
    default_quota, default_specs, format_config, validate_callback_url, validate_config_update,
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
        rate = builtins["macos-arm64"].get("credits_per_min")
        budget = projection(self.baseline, resources, datetime.now(timezone.utc), self.org_id, rate,
                            free_plan=config.get("free_plan_confirmed"))
        if budget:
            available = self.host_ready and budget["can_start"]
            if self.host_ready:
                builtins["macos-arm64"]["capabilities"] = {"runner_lifecycle_version": VERSION, "stoppable": True}
            pool = ({"pool_id": "circleci-free", "name": "CircleCI Free",
                     "limit": 1, "spec_ids": ["macos-arm64"]},) if self.host_ready else ()
            stages = {"macos-arm64": ("healthy", None) if available else
                      ("blocked", "circleci_host_not_configured" if not self.host_ready else "circleci_free_budget_insufficient")}
            return SupplyFacts(budget, pools=pool, stages=stages, status_reasons={
                "degraded": stages["macos-arm64"][1],
            }).project(config, specs, resources, provider_id)
        return super().project(config, specs, resources, provider_id)


class CircleCiComputeProvider(ProviderDomain):
    def __init__(self, sdk_domain, client_factory=CircleCiClient):
        self._client_factory = client_factory
        adapter = CircleCiAdapter(self, self._client, self.admit)
        super().__init__(
            sdk_domain, PROVIDER_ID, default_config=default_config, default_specs=default_specs,
            settings_schema=build_settings_schema, validate_config=validate_config_update,
            apply_spec_updates=apply_spec_updates, format_config=format_config,
            runtime_adapter=adapter, allocate_identity=reservation_identity, fetch_supply=self.fetch_circleci_supply,
        )
        self._supply = CircleCiSupply(default_quota())
        self.billing = BillingBaseline(self.store)
        self._callback_runner = None

    async def start_domain(self, *background):
        port = os.environ.get("RUNNERMELD_CIRCLECI_HOST_LISTEN_PORT")
        if port:
            from aiohttp import web
            from .callback import Callback

            callback = Callback(self)
            runner = web.AppRunner(callback.app(), access_log=None)
            await runner.setup()
            try:
                await web.TCPSite(runner, "127.0.0.1", int(port)).start()
            except (OSError, ValueError):
                await runner.cleanup()
                raise
            self._callback_runner = runner
            self.managed.adapter.channel = callback.channel
        try:
            await super().start_domain(self.refresh_billing, *background)
        except BaseException:
            await self.close_domain()
            raise

    async def close_domain(self):
        await super().close_domain()
        if self._callback_runner:
            await self._callback_runner.cleanup()
            self._callback_runner = None
            self.managed.adapter.channel = None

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

    async def admit(self, config, spec_id):
        if (not config.get("enabled") or spec_id != "macos-arm64"
                or not config.get("host_revision")
                or not (config.get("native_context") or (
                    config.get("host_callback_url") and self.managed.adapter.channel is not None))
                or config.get("free_plan_confirmed") is not True):
            raise IdentityConflict("circleci_free_admission_unverified")
        try:
            if not config.get("native_context"):
                validate_callback_url(config['host_callback_url'])
            client = self._client(config)
            binding = await self.bound_pipeline(config, client)
            project = await client.get_project(binding.project_slug)
            catalog = await client.get_resource_classes()
            rate = catalog.get("macos", {}).get("m4pro.medium", {}).get("credits_per_min")
            record = await self.store.read_one("circleci-billing") or {}
            rows = await self.store.load_resources()
            budget = projection(record.get("snapshot"), rows, datetime.now(timezone.utc),
                                project.get("organization_id"), rate, free_plan=True)
            if not budget or not budget["can_start"]:
                raise IdentityConflict("circleci_free_budget_insufficient")
            return binding, rate, project['organization_id']
        except (CircleCiApiError, StorageReadError, ValueError, KeyError):
            raise IdentityConflict("circleci_host_binding_unverified") from None

    async def verify_unstarted_releases(self, config):
        """Repair unsettled reservations only from exact terminal native evidence."""
        if not hasattr(self.store.sdk, "storage_query"):
            return
        rows = await self.store.load_resources()
        now = datetime.now(timezone.utc)
        candidates = [r["resource_id"] for r in rows.values() if (
            r.get("state") == "released"
            and r.get("circleci_run", {}).get("pipeline")
            and r["circleci_run"].get("estimated_credits") is None
            and r["circleci_run"].get("billing_ended_at", "").startswith(now.strftime("%Y-%m")))]
        for rid in candidates[:3]:
            async with self._runtime_lock(rid):
                row = await self.store.load_resource(rid)
                if not row or row.get("state") != "released":
                    continue
                receipt = row.get("circleci_run", {})
                if receipt.get("estimated_credits") is not None:
                    continue
                resource = self.managed.adapter.open_resource(config, row)
                try:
                    workflows, ended, exact = await resource.inventory(receipt)
                    if not ended or not exact or len(workflows) != 1 or workflows[0].get("name") != WORKFLOW:
                        continue
                    jobs = await resource.get(resource.client.list_workflow_jobs, workflows[0]["id"], receipt["slug"])
                    hosts = [j for j in jobs if j.get("name") == JOB and j.get("type") == "build"]
                    if len(hosts) != 1:
                        continue
                    host = hosts[0]
                    if (host.get("status") not in {"canceled", "unauthorized", "not_run"}
                            or host.get("started_at") is not None or not host.get("stopped_at")
                            or receipt.get("job_uuid", host["id"]) != host["id"]):
                        continue
                    receipt.update(job_uuid=host["id"], estimated_credits=0)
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
                            await self.verify_unstarted_releases(config)
            if (snapshot and config.get("free_plan_confirmed") and config.get("host_revision")
                    and (config.get("native_context") or (
                        config.get("host_callback_url") and self.managed.adapter.channel is not None))):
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
register_handlers(domain, provider)


if __name__ == "__main__":
    asyncio.run(domain.run_async(on_start=provider.start_domain, on_close=provider.close_domain))
