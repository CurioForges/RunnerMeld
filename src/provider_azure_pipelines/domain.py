"""Azure Pipelines assembly for the shared Provider contract."""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from uuid import uuid4

from atelier_sdk import AtelierDomain
from runnermeld_provider_base.domain import ProviderDomain, fail
from runnermeld_provider_base.handlers import register_handlers
from runnermeld_provider_base.lifecycle import VERSION, AdapterUnavailable, IdentityConflict
from runnermeld_provider_base.publication import ACTIVE_RESOURCE_STATES, SupplyFacts, utc_now
from runnermeld_provider_base.reservation import ReservationIdentity
from runnermeld_provider_base.store import StorageReadError

from .client import AzurePipelinesApiError, AzurePipelinesClient
from .runs import RunProvisioner, RunTarget
from .state import (
    PROVIDER_ID, build_quota_from_builds,
    build_settings_schema, default_config, default_quota, default_specs,
    is_configured, mask_secret_hint, validate_config_update,
)


def scope(config):
    return [str(config.get(k) or "").strip().rstrip("/") for k in (
        "api_base", "organization", "project", "pipeline_id",
    )]


def occupied(row):
    return (row.get("state") in ACTIVE_RESOURCE_STATES
            or row.get("runner_runtime", {}).get("cleanup") == "pending")


def format_config(config, specs):
    values = dict(config)
    token = str(values.pop("api_token", "") or "")
    values.update(api_token="", api_token_configured=bool(token), api_token_hint=mask_secret_hint(token),
                  spec_capacities=[{
                      "spec_id": sid, "vm_image": spec["vm_image"], "capacity": spec["capacity"],
                      "enabled": spec["enabled"],
                  } for sid, spec in sorted(specs.items())])
    return {"values": values}


def apply_spec_updates(config, next_cfg, specs, resources, updates):
    active = [row for row in resources.values() if occupied(row)]
    if (scope(config) != scope(next_cfg) or config.get("default_branch") != next_cfg.get("default_branch")) and active:
        fail("conflict", "Cannot change Azure target while resources still occupy capacity")
    if updates is None:
        return []
    incoming = {item["spec_id"]: item for item in updates}
    if not incoming or len(incoming) != len(updates):
        fail("invalid_request", "Use unique Azure specifications; disable the last one instead of deleting it")
    for row in active:
        sid = row.get("spec_id")
        if sid not in incoming or incoming[sid]["vm_image"] != specs.get(sid, {}).get("vm_image"):
            fail("conflict", "Cannot remove or repoint an occupied Azure specification")
    defaults = default_specs()
    removed = sorted(set(specs) - set(incoming))
    for sid in removed:
        specs.pop(sid)
    for sid, item in incoming.items():
        spec = specs.setdefault(sid, {
            **defaults.get(sid, defaults["linux-x64"]),
            "display_name": f"Azure Hosted {sid}", "os": "unknown", "arch": "unknown",
        })
        spec.update(item)
    return removed


def reservation_identity(_spec):
    rid = f"azp-{uuid4().hex}"
    return ReservationIdentity(rid, rid, "creating")


def matches_build(build, run_id, pipeline_id):
    definition = build.get("definition")
    return (run_id.isdecimal() and pipeline_id.isdecimal()
            and str(build.get("id")) == run_id and isinstance(definition, dict)
            and str(definition.get("id")) == pipeline_id)


def ended(build):
    return str(build.get("status") or "").lower() == "completed" and str(
        build.get("result") or ""
    ).lower() in {"succeeded", "partiallysucceeded", "failed", "canceled", "cancelled"}


class AzureRuntimeAdapter:
    """Fail closed until the hosted job's authenticated control transport exists."""

    def __init__(self, get_store, make_client):
        self.get_store = get_store
        self.make_client = make_client

    def open_resource(self, _config, _resource):
        raise AdapterUnavailable()

    async def release_compute(self, config, resource, _operation_id):
        runtime = resource["runner_runtime"]
        attempt = resource.get("azure_run")
        if attempt is None:
            return (runtime["phase"] == "never_started"
                    and resource.get("provider_instance_ref") == resource["resource_id"]
                    and not resource.get("azure_build_scope"))
        start = runtime.get("operations", {}).get("start", {}).get("id")
        if not start or not is_configured(config) or not isinstance(attempt, dict):
            return False
        try:
            target = RunTarget(*attempt["target"])
            if (config["organization"], config["project"], str(config["pipeline_id"])) != (
                    target.organization, target.project, str(target.pipeline_id)):
                return False
            provisioner = RunProvisioner(self.get_store(), self.make_client(config), target)
            if provisioner.submission_rejected(resource, start):
                return runtime["phase"] == "never_started"
            evidence = await provisioner.observe(resource, start)
        except (IdentityConflict, KeyError, TypeError, ValueError):
            return False
        return evidence is not None and await provisioner.compute_ended(evidence)

    async def lookup_runner(self, _target, _admin, _identity):
        raise AdapterUnavailable()

    async def delete_runner(self, _target, _admin, _identity):
        raise AdapterUnavailable()


class AzurePipelinesComputeProvider(ProviderDomain):
    def __init__(self, sdk_domain, client_factory=AzurePipelinesClient):
        self._client_factory = client_factory
        super().__init__(
            sdk_domain, PROVIDER_ID, default_config=default_config, default_specs=default_specs,
            settings_schema=build_settings_schema, validate_config=validate_config_update,
            apply_spec_updates=apply_spec_updates, format_config=format_config,
            runtime_adapter=AzureRuntimeAdapter(lambda: self.store, self._client),
            allocate_identity=reservation_identity,
            fetch_supply=self.fetch_azure_supply,
        )

    def _client(self, config):
        return self._client_factory(config["api_base"], config["organization"], config["api_token"])

    async def fetch_azure_supply(self, config, specs):
        if not is_configured(config):
            return SupplyFacts(default_quota())
        now = datetime.now(timezone.utc)
        since = now.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
        try:
            builds = await self._client(config).list_builds(config["project"], min_time=since.isoformat())
        except AzurePipelinesApiError:
            return SupplyFacts(default_quota(), status_reasons={"degraded": "Azure usage unavailable"})
        quota = build_quota_from_builds(builds, config, specs, now=now)
        # Neither paid/free entitlement nor organization-wide parallel capacity
        # is proven by this project sample. Do not synthesize a shared pool.
        return SupplyFacts(quota, stages={sid: ("blocked", "azure_runtime_unverified") for sid in specs},
                           status_reasons={"degraded": "Azure hosted runtime not verified"})

    def project(self, config, specs, resources):
        # Strip stale public capability flags; no config or old ledger can turn
        # this into a claim that the managed transport is ready.
        for spec in specs.values():
            caps = dict(spec.get("capabilities") or {})
            caps.pop("runner_lifecycle_version", None)
            spec["capabilities"] = caps
        return super().project(config, specs, resources)

    async def release_resource(self, data):
        if not isinstance(data, dict) or "runner_contract" in data:
            return await super().release_resource(data)
        rid = str(data.get("resource_id") or "").strip()
        op = str(data.get("operation_id") or "").strip()
        if not rid or not op:
            fail("invalid_request", "Missing Azure resource or release operation")
        try:
            async with self._runtime_lock(rid):
                return await self._release_legacy(rid, op, data)
        except StorageReadError as exc:
            fail("storage_error", str(exc), retryable=True)

    async def _release_legacy(self, rid, op, data):
        """Drain an existing Azure build; never open a new legacy allocation."""
        async with self.lock:
            cached = await self._check_op_dedup_locked(op, "release_resource", data)
            if cached is not None:
                return cached
            cfg, _ = await self.store.load_config(default_config)
            row = await self.store.load_resource(rid)
            if not row:
                fail("not_found", "Unknown Azure resource")
            if row.get("runner_contract") == VERSION:
                fail("conflict", "Managed resource requires its lifecycle contract")
            if row.get("state") == "released":
                return {"resource_id": rid, "state": "released", "idempotent_hit": True}
            run = str(row.get("provider_instance_ref") or "")
            expected = scope(cfg)
            if not run.isdecimal() or not int(run):
                fail("resource_not_ready", "Azure build identity is unconfirmed", retryable=True)
            if not is_configured(cfg) or row.get("azure_build_scope") != expected or not expected[3].isdecimal():
                fail("conflict", "Azure build target is unconfirmed")
            row.update(state="releasing", updated_at=utc_now())
            await self.store.save_resource(row)
            await self._publish_runtime_supply_locked()

        client = self._client(cfg)
        state, detail = "uncertain", "Azure build identity or terminal status is unconfirmed"
        try:
            build = await client.get_build(cfg["project"], run)
            if matches_build(build, run, expected[3]):
                remote = str(build.get("status") or "").lower()
                if ended(build):
                    state, detail = "released", None
                elif remote in {"cancelling", "canceling"}:
                    state, detail = "releasing", None
                elif remote in {"notstarted", "inprogress", "postponed"} and not row.get("legacy_cancel_requested"):
                    # Persist intent before PATCH. A retry only reads Azure;
                    # cancellation acceptance is not compute release.
                    row["legacy_cancel_requested"] = True
                    async with self.lock:
                        await self.store.save_resource(row)
                    receipt = await client.cancel_build(cfg["project"], run)
                    if str(receipt.get("id")) == run:
                        state, detail = "releasing", None
        except AzurePipelinesApiError:
            pass

        async with self.lock:
            current_cfg, _ = await self.store.load_config(default_config)
            current = await self.store.load_resource(rid)
            if not current or scope(current_cfg) != expected or str(current.get("provider_instance_ref")) != run:
                fail("conflict", "Azure build ownership changed during release", retryable=True)
            current.update(state=state, last_error=detail, updated_at=utc_now())
            await self.store.save_resource(current)
            await self._publish_runtime_supply_locked()
            result = {"resource_id": rid, "state": state}
            if state == "released":
                await self.store.record_op_dedup(op, "release_resource", data, result)
        await self._notify_changed("resource", f"res:{rid}")
        return result


domain = AtelierDomain("provider_azure_pipelines")
provider = AzurePipelinesComputeProvider(domain)
register_handlers(domain, provider)


if __name__ == "__main__":
    asyncio.run(domain.run_async(on_start=provider.start_domain, on_close=provider.close_domain))
