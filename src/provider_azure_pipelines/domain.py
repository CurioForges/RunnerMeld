"""Azure Pipelines assembly for the shared Provider contract."""

from __future__ import annotations

import asyncio
import re
from uuid import uuid4

from runnermeld_provider_base.abi import AtelierDomain
from runnermeld_provider_base.domain import ProviderDomain, fail
from runnermeld_provider_base.contracts import BOOL, COUNT, ID, STRING, array, record
from runnermeld_provider_base.handlers import register_handlers
from runnermeld_provider_base.lifecycle import VERSION, AdapterUnavailable, IdentityConflict
from runnermeld_provider_base.publication import ACTIVE_RESOURCE_STATES, SupplyFacts, utc_now
from runnermeld_provider_base.reservation import ReservationIdentity
from runnermeld_provider_base.runner import gitea_runner as instance_runner
from runnermeld_provider_base.store import StorageReadError

from .client import AzurePipelinesApiError, AzurePipelinesClient, read_organization_hosted_license
from .hosted_resource import AzureHostedResource, ended, matches_build, scope
from .targets import hosted_target_issue
from .state import (
    PROVIDER_ID, build_organization_quota,
    build_settings_schema, default_config, default_quota, default_specs,
    is_configured, mask_secret_hint, validate_config_update,
)


def occupied(row):
    return (row.get("state") in ACTIVE_RESOURCE_STATES
            or row.get("runner_runtime", {}).get("cleanup") == "pending")


def format_config(config, specs):
    values = dict(config)
    values.pop("default_branch", None)
    token = str(values.pop("api_token", "") or "")
    values.update(api_token="", api_token_configured=bool(token), api_token_hint=mask_secret_hint(token),
                  spec_capacities=[{
                      "spec_id": sid, "vm_image": spec["vm_image"], "capacity": spec["capacity"],
                      "enabled": spec["enabled"],
                      "os": spec.get("os", "").replace("unknown", ""),
                      "arch": spec.get("arch", "").replace("unknown", ""),
                  } for sid, spec in sorted(specs.items())])
    return {"values": values}


def apply_spec_updates(config, next_cfg, specs, resources, updates):
    active = [row for row in resources.values() if occupied(row)]
    if scope(config) != scope(next_cfg) and active:
        fail("conflict", "Cannot change Azure target while resources still occupy capacity")
    if updates is None:
        return []
    incoming = {item["spec_id"]: item for item in updates}
    if not incoming or len(incoming) != len(updates):
        fail("invalid_request", "Use unique Azure specifications; disable the last one instead of deleting it")
    for row in active:
        sid = row.get("spec_id")
        if sid not in incoming or any(key in incoming[sid] and incoming[sid][key] != specs.get(sid, {}).get(key)
                                      for key in ("vm_image", "os", "arch")):
            fail("conflict", "Cannot remove or repoint an occupied Azure specification")
    defaults = default_specs()
    removed = sorted(set(specs) - set(incoming))
    for sid in removed:
        specs.pop(sid)
    for sid, item in incoming.items():
        spec = specs.setdefault(sid, {
            **defaults.get(sid, defaults["linux-x64"]),
            "display_name": f"Azure Hosted {sid}",
            **({"os": "unknown", "arch": "unknown"} if sid not in defaults else {}),
        })
        spec.update(item)
    return removed


def reservation_identity(_spec):
    rid = f"azp-{uuid4().hex}"
    return ReservationIdentity(rid, rid, "creating")


class AzureRuntimeAdapter:
    def __init__(self, client):
        self.client = client
        self.store = None

    def open_resource(self, config, resource):
        if not is_configured(config):
            raise AdapterUnavailable()
        if scope(config)[0] != "https://dev.azure.com" or not re.fullmatch(r"[1-9][0-9]{0,9}", scope(config)[3]):
            raise AdapterUnavailable()
        return AzureHostedResource(self.client(config), self.store, config, resource)

    async def release_compute(self, config, resource, _operation_id):
        if resource.get("azure_build_scope"):
            return False
        if resource.get("azure_run") is None:
            # Submission always saves its intent before contacting Azure.
            if resource["runner_runtime"]["phase"] != "never_started":
                return False
            resource["runner_runtime"]["cleanup"] = "none"
            return True
        try:
            return await self.open_resource(config, resource).release()
        except IdentityConflict:
            raise AdapterUnavailable() from None

    async def lookup_runner(self, target, admin, identity):
        return await self._instance_call(target, admin, identity, "GET")

    async def delete_runner(self, target, admin, identity):
        await self._instance_call(target, admin, identity, "DELETE")

    @staticmethod
    async def _instance_call(target, admin, identity, method):
        if type(identity) is not int or identity <= 0:
            raise IdentityConflict()
        try:
            return await asyncio.to_thread(instance_runner, target, admin, identity, method)
        except ValueError:
            raise IdentityConflict() from None
        except (OSError, KeyError, TypeError):
            raise AdapterUnavailable() from None


class AzurePipelinesComputeProvider(ProviderDomain):
    def __init__(self, sdk_domain, client_factory=AzurePipelinesClient):
        self._client_factory = client_factory
        adapter = AzureRuntimeAdapter(self._client)
        super().__init__(
            sdk_domain, PROVIDER_ID, default_config=default_config, default_specs=default_specs,
            settings_schema=build_settings_schema, validate_config=validate_config_update,
            apply_spec_updates=apply_spec_updates, format_config=format_config,
            runtime_adapter=adapter,
            allocate_identity=reservation_identity,
            fetch_supply=self.fetch_azure_supply,
        )
        adapter.store = self.store

    async def bootstrap(self):
        # The original default labelled Intel macOS-latest as ARM64. Replace only
        # that retired default, preserving explicit alternative images and live rows.
        async with self.lock:
            specs, stored = await self.store.load_specs(default_specs)
            old = specs.get("macos-arm64")
            if stored and old and str(old.get("vm_image", "")).casefold() == "macos-latest":
                if "macos-x64" not in specs:
                    new = default_specs()["macos-x64"]
                    new.update(enabled=old["enabled"], capacity=old["capacity"])
                    await self.sdk.storage_insert("spec:macos-x64", "spec", new, upsert=True)
                resources = await self.store.load_resources()
                if not any(row.get("spec_id") == "macos-arm64" and occupied(row)
                           for row in resources.values()):
                    await self.sdk.storage_delete(record_id="spec:macos-arm64")
        await super().bootstrap()

    def _client(self, config):
        return self._client_factory(config["api_base"], config["organization"], config["api_token"])

    async def fetch_azure_supply(self, config, specs):
        if not is_configured(config):
            return SupplyFacts(default_quota())
        organization = config["organization"]
        pat = config["api_token"]
        quota = default_quota()
        reason = "Azure organization quota requires a valid dev.azure.com organization"
        if (config["api_base"].rstrip("/") == "https://dev.azure.com"
                and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9-]{0,49}", organization)):
            try:
                details = await read_organization_hosted_license(organization, pat)
                quota = build_organization_quota(details, config, specs)
                reason = "Azure hosted runtime unavailable"
            except AzurePipelinesApiError as exc:
                reason = ("Azure organization quota credential was rejected"
                          if exc.status_code in (401, 403) else "Azure organization quota unavailable")
            except ValueError:
                reason = "Azure organization quota response was incomplete"
        compatibility = {sid: hosted_target_issue(config, spec)
                         for sid, spec in specs.items()}
        eligible = sorted(sid for sid, issue in compatibility.items() if issue is None)
        stages = {sid: ("blocked", issue or reason) for sid, issue in compatibility.items()}
        if quota["status"] != "authoritative":
            return SupplyFacts(quota, stages=stages, status_reasons={"degraded": reason})
        if not eligible:
            return SupplyFacts(quota, stages=stages,
                               status_reasons={"degraded": next(iter(compatibility.values()), None)})

        pools = ()
        gates = (
            (quota["purchased_hosted_license_count"] != 0 or quota["hosted_licenses_are_premium"]
             or quota["free_hosted_license_count"] < 1, "azure_free_only_unconfirmed"),
            (quota["dimensions"][0]["remaining"] <= max(11, config["minutes_soft_remaining"],
                                                       config["minutes_hard_remaining"]),
             "azure_free_minutes_below_threshold"),
        )
        block = next((label for blocked, label in gates if blocked), None)
        if not block:
            try:
                observation = await self._client(config).hosted_pool_occupancy(config["project"])
                project_id = observation["projectId"].casefold()
                if not project_id or not isinstance(observation["requests"], list):
                    raise ValueError("invalid hosted job observation")
                rows = await self.store.load_resources()
                managed = {
                    str(row["azure_run"]["id"]) for row in rows.values()
                    if row.get("state") in ACTIVE_RESOURCE_STATES
                    and row.get("azure_run", {}).get("scope") == scope(config)
                    and row["azure_run"].get("submit") == "accepted" and type(row["azure_run"].get("id")) is int
                }
                outside = {
                    (job["poolId"], job["id"]) for job in observation["requests"]
                    if not (str(job.get("projectId") or "").casefold() == project_id
                            and str(job.get("planType") or "").casefold() == "build"
                            and str(job.get("pipelineId")) == str(config["pipeline_id"])
                            and str(job.get("buildId")) in managed)
                }
                # Retain members with live obligations even if a template
                # becomes unavailable between admission and release.
                held_specs = {
                    row.get("spec_id") for row in rows.values()
                    if row.get("runner_contract") == VERSION
                    and row.get("state") in ACTIVE_RESOURCE_STATES and row.get("spec_id") in specs
                }
                pools = ({"pool_id": "azure-hosted-free", "name": "Azure hosted free",
                          "limit": 1, "externally_active": len(outside),
                          "spec_ids": sorted(set(eligible) | held_specs)},)
                if outside:
                    block = "azure_hosted_pool_busy"
            except (AzurePipelinesApiError, StorageReadError, AttributeError, TypeError, KeyError, ValueError):
                block = "azure_hosted_occupancy_unknown"
        for sid in eligible:
            stages[sid] = ("blocked", block) if block else ("healthy", None)
        if pools and len(pools[0]["spec_ids"]) > 1:
            platforms = {"macos": "macOS", "windows": "Windows", "linux": "Linux"}
            labels = []
            for sid in pools[0]["spec_ids"]:
                spec = specs[sid]
                os_name, arch = spec.get("os"), spec.get("arch")
                labels.append(f"{platforms[os_name]} {'ARM64' if arch == 'arm64' else arch}"
                              if os_name in platforms and arch else sid)
            quota["dimensions"][0]["display"] = {"note": " / ".join(labels) + " 共享"}
        return SupplyFacts(quota, pools=pools, stages=stages, status_reasons={"degraded": block})

    def project(self, config, specs, resources):
        for spec in specs.values():
            caps = dict(spec.get("capabilities") or {})
            caps.pop("runner_lifecycle_version", None)
            if hosted_target_issue(config, spec) is None:
                caps.update(runner_lifecycle_version=VERSION, stoppable=True)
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
register_handlers(domain, provider, PROVIDER_ID, {
    "enabled": BOOL,
    **dict.fromkeys(("display_name", "organization", "project", "pipeline_id", "api_token"), STRING),
    "quota_policy": {"enum": ["strict_free", "estimated_allowed"]},
    "minutes_soft_remaining": COUNT, "minutes_hard_remaining": COUNT,
    "spec_capacities": array(record({"spec_id": ID, "vm_image": ID, "capacity": COUNT},
                                    {"enabled": BOOL, "os": STRING, "arch": STRING})),
})


if __name__ == "__main__":
    asyncio.run(domain.run_async(on_start=provider.start_domain, on_close=provider.close_domain))
