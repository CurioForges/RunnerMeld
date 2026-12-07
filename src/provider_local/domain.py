"""Local / LAN Host Compute Provider Domain (`provider_local`).

Exposes the local machine (and optional LAN host entries) through the exact
same 10-handler compute contract as cloud providers. Strictly consumer-agnostic.
Backed directly by `store_provider_local` as the sole SSOT (zero resident business replicas).
"""

from __future__ import annotations

import asyncio
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from pathlib import Path
import tempfile
from typing import Any
from weakref import WeakValueDictionary

from atelier_sdk import AtelierDomain, DomainExecutionFailed
from runnermeld_provider_base.admission import AdmissionDenied
from runnermeld_provider_base.handlers import register_handlers
from runnermeld_provider_base.domain import ProviderDomain, fail as _fail
from runnermeld_provider_base.store import StorageReadError, extract_rows_strict

from runnermeld_provider_base.lifecycle import ManagedRunner, ManagedError, VERSION

from runnermeld_provider_base.publication import publish_changed, without_time
from runnermeld_provider_base.reservation import reserve_resource

from .adapter import LocalRunnerAdapter, reservation_identity

from .state import (
    ACTIVE_RESOURCE_STATES,
    PROVIDER_ID,
    apply_spec_updates,
    build_settings_schema,
    default_config,
    default_specs,
    format_config,
    recompute_spec_admission,
    utc_now,
    validate_config_update,
)

domain = AtelierDomain("provider_local")


def managed_facts(resource: dict[str, Any]) -> tuple[str, dict[str, Any]]:
    runtime = deepcopy(resource["runner_runtime"])
    runtime.pop("operations", None)
    return resource["state"], without_time(runtime)


class LocalComputeProvider(ProviderDomain):
    """Self-hosted local/LAN compute provider backed directly by `store_provider_local`."""

    def __init__(self, sdk_domain: Any) -> None:
        super().__init__(
            sdk_domain, PROVIDER_ID, default_config=default_config, default_specs=default_specs,
            settings_schema=build_settings_schema, validate_config=validate_config_update,
            apply_spec_updates=apply_spec_updates, format_config=format_config, project=recompute_spec_admission,
        )
        self.managed = ManagedRunner(self.store, LocalRunnerAdapter())
        self._runtime_locks: WeakValueDictionary[str, asyncio.Lock] = WeakValueDictionary()

    async def create_resource(self, data: dict[str, Any]) -> dict[str, Any]:
        try:
            async with self.lock:
                response, changed = await reserve_resource(
                    data, self.store, self._load_state_locked, recompute_spec_admission, reservation_identity,
                )
        except AdmissionDenied as exc:
            _fail(exc.code, str(exc), retryable=exc.retryable, details=exc.details)
        except StorageReadError as exc:
            _fail("storage_error", str(exc), retryable=True)
        if changed:
            await self._notify_changed("resource", f"res:{changed}")
        return response

    async def acquire_access(self, data: dict[str, Any]) -> dict[str, Any]:
        if not isinstance(data, dict) or not str(data.get("resource_id") or "").strip():
            _fail("invalid_request", "acquire_access 必须提供 resource_id")
        res_id = str(data["resource_id"]).strip()

        async with self.lock:
            try:
                res = await self.store.load_resource(res_id)
                config, _ = await self.store.load_config(default_config)
            except StorageReadError as exc:
                _fail("storage_error", str(exc), retryable=True)
            if not res:
                _fail("not_found", f"未找到计算资源 '{res_id}'")
            if res.get("runner_contract") == VERSION:
                _fail("not_supported", "Managed Runner access stays inside the Provider")
            if res.get("state") != "ready":
                _fail("conflict", f"计算资源 '{res_id}' 当前处于 {res.get('state')}")
            host = str(res.get("provider_instance_ref") or "localhost")
            root = str(config.get("workspace_root") or "").strip() or str(Path(tempfile.gettempdir()) / "runnermeld-local")
            is_local = host in ("localhost", "127.0.0.1")
            access = {
                "protocol": "host" if is_local else "ssh",
                "host": host,
                "workspace_dir": str(Path(root) / res_id),
            }

        lease_exp = (datetime.now(timezone.utc) + timedelta(hours=2)).isoformat().replace("+00:00", "Z")
        return {"resource_id": res_id, "state": "ready", "access": access, "lease_expires_at": lease_exp}

    def _runtime_lock(self, resource_id: str) -> asyncio.Lock:
        # Active callers hold the lock strongly; no process-lifetime map of old IDs.
        return self._runtime_locks.setdefault(resource_id, asyncio.Lock())

    async def _publish_runtime_supply_locked(self) -> bool:
        cfg, specs, resources = await self._load_state_locked()
        saved_specs = deepcopy(specs)
        return await publish_changed(
            self.store, saved_specs, specs, recompute_spec_admission(cfg, specs, resources),
        )

    async def _managed_operation(self, action: str, data: dict[str, Any]) -> dict[str, Any]:
        res_id = data.get("resource_id")
        if not isinstance(res_id, str) or not res_id:
            _fail("invalid_request", "Missing resource identity")
        # Keep one writer per resource; never hold the admission/settings lock
        # across native preparation, signals, or Gitea identity I/O.
        async with self._runtime_lock(res_id):
            try:
                async with self.lock:
                    cfg, _ = await self.store.load_config(default_config)
                    res = await self.store.load_resource(res_id)
                    if res is None or res.get("runner_contract") != VERSION:
                        _fail("not_found", "Managed resource not found")
                    spec = None
                    if action == "start":
                        specs, _ = await self.store.load_specs(default_specs)
                        spec = specs.get(res.get("spec_id"))
                        if not spec or spec.get("capabilities", {}).get("runner_lifecycle_version") != VERSION:
                            _fail("not_supported", "Managed Runner capability unavailable")
                before = managed_facts(res)
                supply_changed = False
                if action == "start":
                    output = await self.managed.start(data, res, cfg, spec)
                elif action == "stop":
                    output = await self.managed.stop(data, res, cfg)
                else:
                    output = await self.managed.release(data, res, cfg)
                    async with self.lock:
                        supply_changed = await self._publish_runtime_supply_locked()
            except StorageReadError as exc:
                _fail("storage_error", str(exc), retryable=True)
            except ManagedError as exc:
                _fail(exc.code, "Managed Runner operation was not applied")
        if supply_changed or before != managed_facts(output):
            await self._notify_changed("resource", f"res:{res_id}")
        return output

    async def start_resource(self, data: dict[str, Any]) -> dict[str, Any]:
        if isinstance(data, dict) and data.get("runner_contract") == VERSION:
            return await self._managed_operation("start", data)
        _fail("invalid_request", "Local start requires a managed Runner allocation")

    async def stop_resource(self, data: dict[str, Any]) -> dict[str, Any]:
        if isinstance(data, dict) and data.get("runner_contract") == VERSION:
            return await self._managed_operation("stop", data)
        _fail("invalid_request", "Local stop requires a managed Runner allocation")

    async def observe_managed(self) -> None:
        recovery = True
        while True:
            changed: list[str] = []
            try:
                rows = await self.sdk.storage_query(category="resource",
                    filter={"runner_contract": VERSION, "state":"ready"}, limit=2**32-1)
                for resource in extract_rows_strict(rows, "Local managed runtime observation", require_complete=True):
                    rid = resource["resource_id"]
                    lock = self._runtime_lock(rid)
                    if lock.locked():
                        # In-flight work owns this resource. Other observations
                        # should not queue behind its host or network I/O.
                        continue
                    async with lock:
                        async with self.lock:
                            cfg, _ = await self.store.load_config(default_config)
                            current = await self.store.load_resource(rid)
                        if current and await self.managed.observe(current, cfg, recover=recovery):
                            changed.append(rid)
                recovery = False
                for rid in changed:
                    await self._notify_changed("resource", f"res:{rid}")
            except (StorageReadError, DomainExecutionFailed):
                pass
            await asyncio.sleep(1 if changed else 3)

    async def release_resource(self, data: dict[str, Any]) -> dict[str, Any]:
        if not isinstance(data, dict):
            _fail("invalid_request", "请求载荷必须为对象")
        op_id = str(data.get("operation_id") or "").strip()
        res_id = str(data.get("resource_id") or "").strip()
        if not op_id or not res_id:
            _fail("invalid_request", "release_resource 必须提供 operation_id 与 resource_id")

        if data.get("runner_contract") == VERSION:
            return await self._managed_operation("release", data)
        async with self.lock:
            cached = await self._check_op_dedup_locked(op_id, "release_resource", data)
            if cached is not None:
                return cached
            config, specs, resources = await self._load_state_locked()
            res = resources.get(res_id)
            if not res:
                _fail("not_found", f"未找到计算资源 '{res_id}'")
            if res.get("runner_contract") == VERSION:
                _fail("conflict", "Managed resource requires a matching lifecycle contract")
            res["state"] = "released"
            res["updated_at"] = utc_now()
            meta, quota = recompute_spec_admission(config, specs, resources)
            await self.store.publish_supply(
                config=None,
                meta=meta,
                quota=quota,
                specs=specs,
                changed_resources=[res],
            )
            result = {"resource_id": res_id, "state": "released"}
            await self.store.record_op_dedup(op_id, "release_resource", data, result)

        await self._notify_changed("resource", f"res:{res_id}")
        return result

    async def reconcile(self, data: dict[str, Any]) -> dict[str, Any]:
        async with self.lock:
            config, specs, resources = await self._load_state_locked()
            meta, quota = recompute_spec_admission(config, specs, resources)
            await self.store.publish_supply(config=None, meta=meta, quota=quota, specs=specs)
            out = {
                "provider_id": PROVIDER_ID,
                "reconciled": True,
                "provider_status": meta["status"],
                "specs_count": len(specs),
                "observed_at": quota["observed_at"],
            }
        await self._notify_changed("quota", "current")
        return out


provider = LocalComputeProvider(domain)


register_handlers(domain, provider)


async def _on_start() -> None:
    await provider.start_domain(provider.observe_managed)


_on_close = provider.close_domain


if __name__ == "__main__":
    asyncio.run(domain.run_async(on_start=_on_start, on_close=_on_close))
