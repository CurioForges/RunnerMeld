"""Shared Provider settings handlers and domain lifecycle."""
from __future__ import annotations

import asyncio
import time
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from itertools import chain, repeat
from weakref import WeakValueDictionary
from typing import Any

from runnermeld_provider_base.abi import DomainExecutionFailed

from .admission import AdmissionDenied
from .lifecycle import AdapterUnavailable, ManagedError, ManagedRunner, VERSION
from .publication import SupplyFacts, publish_changed, unknown_supply, utc_now, without_time
from .resource_facts import resource_history_fact
from .reservation import reserve_resource
from .peer_link import create_provider_peer_link
from .store import FULL_QUERY_LIMIT, ProviderStore, StorageReadError, indexed_rows


def cluster_spec_view(row: dict) -> dict:
    keys = ("spec_id", "os", "arch", "enabled", "allocatable", "supply_stage", "allocatable_reason", "capacity", "active_count", "pool_id")
    return {**{key: row[key] for key in keys if key in row},
            "managed_runner": row.get("capabilities", {}).get("runner_lifecycle_version") == VERSION,
            "gpu": row.get("hardware", {}).get("gpu")}


def cluster_resource_view(row: dict) -> dict:
    runtime = row.get("runner_runtime") or {}
    ops = runtime.get("operations") or {}
    create = ops.get("create") or {}
    return {**{key: row.get(key) for key in ("resource_id", "spec_id", "client_ref", "runner_contract",
                                             "state", "lifecycle_mode")},
            "runner_runtime": {**{key: runtime.get(key) for key in ("phase", "cleanup", "registration_accepted",
                                                                     "gitea_runner_id")},
                               "operations": {"create": {"id": create.get("id")},
                                              "stop": True if ops.get("stop") is not None else None,
                                              "release": True if ops.get("release") is not None else None}}}


def fail(code: str, message: str, *, retryable: bool = False, details: dict[str, Any] | None = None) -> None:
    raise DomainExecutionFailed(
        {
            "error": {
                "code": code,
                "message": message,
                "retryable": retryable,
                "details": details or {},
            }
        }
    )


def managed_facts(resource: dict[str, Any]) -> tuple[str, dict[str, Any]]:
    runtime = deepcopy(resource["runner_runtime"])
    runtime.pop("operations", None)
    return resource["state"], without_time(runtime)


class ProviderDomain:
    """Common in-process configuration and domain bootstrap for migrated Providers."""

    def __init__(self, sdk, provider_id, *, default_config, default_specs, settings_schema,
                 validate_config, apply_spec_updates, format_config, runtime_adapter, allocate_identity,
                 supply_facts=None, legacy_access=None, fetch_supply=None):
        self.sdk = sdk
        self.store = ProviderStore(sdk, provider_id)
        self.peer_link = create_provider_peer_link(sdk, provider_id, settings_schema)
        self.default_config = default_config
        self.default_specs = default_specs
        self.settings_schema = settings_schema
        self.validate_config = validate_config
        self.apply_spec_updates = apply_spec_updates
        self.format_config = format_config
        if (supply_facts is None) == (fetch_supply is None):
            raise ValueError("specify one supply fact source")
        self.supply_facts = supply_facts or (lambda _cfg, _specs, _rows: self._supply)
        self.fetch_supply = fetch_supply
        self._supply = unknown_supply()
        self._supply_generation = 0
        self._supply_refresh = asyncio.Lock()
        self.managed = ManagedRunner(self.store, runtime_adapter)
        self.allocate_identity = allocate_identity
        self.legacy_access = legacy_access
        self._runtime_locks: WeakValueDictionary[str, asyncio.Lock] = WeakValueDictionary()
        self.lock = asyncio.Lock()
        self._bg_tasks: set[asyncio.Task[Any]] = set()
        self._web_enabled = False
        self._web_dirty = asyncio.Event()
        self._web_pending = False
        self._web_revision = 0

    async def start_domain(self, *background) -> None:
        await self.bootstrap()
        for task in (self.observe_managed, *background, self.register_settings_with_ui, self._push_web_views):
            self._spawn(task())

    async def close_domain(self) -> None:
        tasks = list(self._bg_tasks)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    def _spawn(self, coro) -> asyncio.Task[Any]:
        task = asyncio.create_task(coro)
        self._bg_tasks.add(task)
        task.add_done_callback(self._bg_tasks.discard)
        return task

    async def _load_state_locked(self) -> tuple[dict[str, Any], dict[str, dict[str, Any]], dict[str, dict[str, Any]]]:
        try:
            config, _ = await self.store.load_config(self.default_config)
            specs, _ = await self.store.load_specs(self.default_specs)
            resources = await self.store.load_resources()
            return config, specs, resources
        except StorageReadError as exc:
            fail("storage_error", str(exc), retryable=True)
            raise  # unreachable

    async def _check_op_dedup_locked(
        self,
        op_id: str,
        action: str,
        payload: dict[str, Any],
    ) -> dict[str, Any] | None:
        try:
            status, cached = await self.store.lookup_op_dedup(op_id, action, payload)
        except StorageReadError as exc:
            fail("storage_error", str(exc), retryable=True)
            return None
        if status == "hit" and cached is not None:
            return deepcopy(cached)
        if status == "conflict":
            fail("conflict", f"operation_id '{op_id}' 已被用于不同的操作或参数载荷")
        return None

    def project(self, config, specs, resources):
        snapshot = self.supply_facts(config, specs, resources)
        meta, quota = snapshot.project(config, specs, resources, self.store.provider_id)
        # Bootstrap proves coverage before becoming ready. The shared writer
        # updates the phase and the native selector in the same record write.
        return {**meta, "resource_state_contract": 2}, quota

    def _invalidate_supply_locked(self):
        if self.fetch_supply is not None:
            self._supply_generation += 1
            self._supply = unknown_supply()

    async def _refresh_supply(self) -> None:
        if self.fetch_supply is None:
            return
        # Serialize refreshes without holding the lock for admission/settings.
        async with self._supply_refresh:
            async with self.lock:
                config, specs, _ = await self._load_state_locked()
                generation = self._supply_generation
            try:
                facts = await self.fetch_supply(config, specs)
            except AdapterUnavailable:
                facts = unknown_supply()
            async with self.lock:
                if generation == self._supply_generation:
                    self._supply = facts if isinstance(facts, SupplyFacts) else unknown_supply()

    async def bootstrap(self) -> None:
        await self._refresh_supply()
        async with self.lock:
            config, has_cfg = await self.store.load_config(self.default_config)
            specs, _ = await self.store.load_specs(self.default_specs)
            resources = await self.store.load_resources()
            await self.store.prepare_occupied_filter(resources)
            meta, quota = self.project(config, specs, resources)
            await self.store.publish_supply(
                config=config if not has_cfg else None,
                meta=meta,
                quota=quota,
                specs=specs,
            )

    async def _cluster_projection_resources(self):
        occupied = await self.store.load_occupied_resources()
        return occupied, occupied

    async def get_cluster_supply(self, data: dict[str, Any]) -> dict:
        linked = data.get("linked_resource_ids", []) if isinstance(data, dict) else None
        if not isinstance(linked, list) or any(not isinstance(rid, str) or not rid for rid in linked):
            fail("invalid_request", "Expected linked_resource_ids", retryable=False)
        try:
            async with self.lock:
                config, _ = await self.store.load_config(self.default_config)
                specs, _ = await self.store.load_specs(self.default_specs)
                occupied, resources = await self._cluster_projection_resources()
                if any(row.get("spec_id") not in specs for row in occupied.values()):
                    fail("invalid_supply_snapshot", "An occupied resource refers to a missing spec", retryable=True)
                # Counts and rows come from the SAME indexed read, not separate
                # published generations. Linked reads are display-only; a row
                # found here cannot retroactively change this occupancy sample.
                meta, quota = self.project(config, specs, resources)
                extra = {}
                for rid in dict.fromkeys(linked):
                    if rid not in occupied:
                        row = await self.store.load_resource(rid)
                        if row is not None:
                            extra[rid] = cluster_resource_view(row)
        except StorageReadError as exc:
            fail("storage_error", str(exc), retryable=True)
        quota_keys = ("spec_id", "spec_ids", "limit", "remaining", "hard_limit_remaining", "reset_at", "admission_costs")
        return {"version":1, "provider_id":self.store.provider_id,
                "display_name":meta["display_name"], "enabled":meta["enabled"],
                "pools":meta["shared_pools"],
                "specs":[cluster_spec_view(row) for row in specs.values()],
                "occupied":[cluster_resource_view(row) for row in occupied.values()],
                "linked":extra,
                "quota":{"status":quota.get("status"),
                         "dimensions":[{key:row[key] for key in quota_keys if key in row}
                                       for row in quota.get("dimensions", [])]}}

    async def get_web_view(self, source: str) -> dict:
        if source == "runnermeld_web":
            self._web_enabled = True
            if self._web_pending:
                self._web_dirty.set()
        return await self._build_web_view()

    async def _build_web_view(self) -> dict:
        async with self.lock:
            meta = await self.store.read_one("state")
            quota, _ = await self.store.load_quota(lambda: {"status":"unknown", "dimensions":[]})
            specs, _ = await self.store.load_specs(dict)
            if not meta:
                fail("provider_unavailable", "Provider view has not been published", retryable=True)
            self._web_revision = max(self._web_revision + 1, time.time_ns() // 1000)
            visible = {key: meta.get(key) for key in
                       ("provider_id", "display_name", "enabled", "status", "status_reason",
                        "shared_pools", "updated_at")}
            for pool in visible["shared_pools"] or ():
                pool["occupied"] = pool.get("active", 0) + pool.get("reserved", 0)
            for dim in quota.get("dimensions", ()):
                if not isinstance(dim.get("display"), dict):
                    dim["display"] = {}
                show = dim["display"]
                # Numerator and denominator must come from the same unit.
                # Display limits may be converted (credits -> minutes).
                if "occupied_percent" not in show:
                    if "limit" in show or "unit" in show or "remaining" in show or "used" in show:
                        limit = show.get("limit")
                        used, free = show.get("used"), show.get("remaining")
                        if limit is None and show.get("unit", dim.get("unit")) == dim.get("unit"):
                            limit = dim.get("limit")
                    else:
                        limit, used, free = dim.get("limit"), dim.get("used"), dim.get("remaining")
                    if type(limit) in (int, float) and limit > 0:
                        if type(free) in (int, float):
                            used = limit - free
                        if type(used) in (int, float):
                            show["occupied_percent"] = min(100, max(0, used / limit * 100))
                remaining, floor = dim.get("remaining"), dim.get("soft_limit_remaining")
                dim["low"] = type(remaining) in (int,float) and type(floor) in (int,float) and remaining <= floor
                if "spec_ids" not in show and dim.get("scope") == "spec" and dim.get("spec_id"):
                    show["spec_ids"] = [dim["spec_id"]]
            visible.update(online=True, specs=[specs[k] for k in sorted(specs)], quota=quota,
                           specs_status="complete", has_settings=True)
            return {"version": 1, "revision": self._web_revision, "view": visible}

    async def _push_web_views(self) -> None:
        while True:
            await self._web_dirty.wait()
            self._web_pending = True
            # Keep retrying only the outstanding delivery; success returns to waiting.
            for delay in chain((.12, .25, 1), repeat(4)):
                await asyncio.sleep(delay)
                self._web_dirty.clear()
                try:
                    view = await self._build_web_view()
                    receipt = await self.sdk.request("runnermeld_web.accept_view", "PushDashboardView", {}, view, timeout=3)
                    if receipt["data"].get("accepted") is True:
                        self._web_pending = False
                        break
                except Exception:  # An active Web can time out before accepting the view.
                    continue

    async def _notify_changed(
        self, category: str, record_id: str | None = None, *, history_changed: bool | None = None,
    ) -> None:
        if self._web_enabled:
            self._web_dirty.set()
        try:
            await self.sdk.notify(
                "info",
                f"{self.store.provider_id} {category} updated",
                title="StateChanged",
                details={
                    "category": category, "record_id": record_id,
                    "history_changed": history_changed,
                },
            )
        except Exception:  # noqa: BLE001
            pass
        payload = {"provider_id": self.store.provider_id, "category": category, "record_id": record_id}
        if category == "resource" and history_changed is not False and record_id and record_id.startswith("res:"):
            try:
                resource = await self.store.load_resource(record_id[len("res:"):])
            except (StorageReadError, DomainExecutionFailed):
                resource = None  # Preserve the original invalidation, never synthesize facts.
            if resource is not None:
                fact = resource_history_fact(resource)
                if fact is not None:
                    payload["resource_fact"] = fact
        await self.peer_link.notify_peer(
            "cluster",
            "cluster.notify_provider_changed",
            "NotifyProviderChanged",
            payload,
        )

    async def register_settings_with_ui(self) -> None:
        await self.peer_link.start()

    def get_config_schema(self) -> dict[str, Any]:
        return self.settings_schema()

    async def get_redacted_config(self) -> dict[str, Any]:
        async with self.lock:
            try:
                config, _ = await self.store.load_config(self.default_config)
                specs, _ = await self.store.load_specs(self.default_specs)
            except StorageReadError as exc:
                fail("storage_error", str(exc), retryable=True)
            return self.format_config(config, specs)

    async def set_config(self, data: dict[str, Any]) -> dict[str, Any]:
        if not isinstance(data, dict):
            fail("invalid_request", "请求载荷必须为对象")
        values = data.get("values") if isinstance(data.get("values"), dict) else data
        op_id = str(data.get("operation_id") or "")

        async with self.lock:
            cached = await self._check_op_dedup_locked(op_id, "set_config", data)
            if cached is not None:
                return cached
            config, specs, resources = await self._load_state_locked()
            try:
                next_cfg, spec_updates = self.validate_config(config, values)
            except ValueError as exc:
                fail("invalid_request", str(exc))

            saved_specs = deepcopy(specs)
            removed_ids = self.apply_spec_updates(config, next_cfg, specs, resources, spec_updates)
            settings_changed = next_cfg != config or (
                {sid: without_time(row) for sid, row in saved_specs.items()} !=
                {sid: without_time(row) for sid, row in specs.items()}
            )
            if settings_changed:
                self._invalidate_supply_locked()
            meta, quota = self.project(next_cfg, specs, resources)
            if settings_changed:
                for sid in removed_ids:
                    await self.sdk.storage_delete(record_id=f"spec:{sid}")
                await self.store.publish_supply(config=next_cfg, meta=meta, quota=quota, specs=specs)
            else:
                settings_changed = await publish_changed(self.store, saved_specs, specs, (meta, quota))
            result = {
                "updated": True,
                "provider_status": meta["status"],
                "values": self.format_config(next_cfg, specs)["values"],
            }
            await self.store.record_op_dedup(op_id, "set_config", data, result)

        if settings_changed:
            await self._notify_changed("spec", "state")
        return result

    async def set_enabled(self, data: dict[str, Any]) -> dict[str, Any]:
        if not isinstance(data, dict) or not isinstance(data.get("enabled"), bool):
            fail("invalid_request", "enabled 必须为布尔值")
        enabled = data["enabled"]
        spec_id = data.get("spec_id")
        op_id = str(data.get("operation_id") or "")

        async with self.lock:
            cached = await self._check_op_dedup_locked(op_id, "set_enabled", data)
            if cached is not None:
                return cached
            config, specs, resources = await self._load_state_locked()
            saved_specs = deepcopy(specs)
            if spec_id is not None:
                sid = str(spec_id)
                if sid not in specs:
                    fail("not_found", f"未知算力规格 '{sid}'")
                changed = specs[sid].get("enabled", True) != enabled
                specs[sid]["enabled"] = enabled
                write_cfg = None
            else:
                changed = config.get("enabled", True) != enabled
                config["enabled"] = enabled
                write_cfg = config
            meta, quota = self.project(config, specs, resources)
            if changed:
                await self.store.publish_supply(config=write_cfg, meta=meta, quota=quota, specs=specs)
            else:
                changed = await publish_changed(self.store, saved_specs, specs, (meta, quota))
            result = {
                "provider_id": self.store.provider_id,
                "spec_id": spec_id,
                "enabled": enabled,
                "provider_status": meta["status"],
            }
            await self.store.record_op_dedup(op_id, "set_enabled", data, result)

        if changed:
            await self._notify_changed("spec", f"spec:{spec_id}" if spec_id else "state")
        return result

    async def create_resource(self, data: dict[str, Any]) -> dict[str, Any]:
        if self.legacy_access is None and isinstance(data, dict) and data.get("runner_contract") is None:
            fail("not_supported", "Legacy direct reservation is not available")
        try:
            async with self.lock:
                response, changed = await reserve_resource(
                    data, self.store, self._load_state_locked, self.project, self.allocate_identity,
                )
        except AdmissionDenied as exc:
            fail(exc.code, str(exc), retryable=exc.retryable, details=exc.details)
        except StorageReadError as exc:
            fail("storage_error", str(exc), retryable=True)
        if changed:
            await self._notify_changed("resource", f"res:{changed}", history_changed=False)
        return response

    async def acquire_access(self, data: dict[str, Any]) -> dict[str, Any]:
        if not isinstance(data, dict) or not str(data.get("resource_id") or "").strip():
            fail("invalid_request", "acquire_access 必须提供 resource_id")
        res_id = str(data["resource_id"]).strip()

        async with self.lock:
            try:
                res = await self.store.load_resource(res_id)
                config, _ = await self.store.load_config(self.default_config)
            except StorageReadError as exc:
                fail("storage_error", str(exc), retryable=True)
            if not res:
                fail("not_found", f"未找到计算资源 '{res_id}'")
            if res.get("runner_contract") == VERSION:
                fail("not_supported", "Managed Runner access stays inside the Provider")
            if res.get("state") != "ready":
                fail("conflict", f"计算资源 '{res_id}' 当前处于 {res.get('state')}")
            if self.legacy_access is None:
                fail("not_supported", "Legacy direct access is not available")
            access = self.legacy_access(config, res, res_id)

        lease_exp = (datetime.now(timezone.utc) + timedelta(hours=2)).isoformat().replace("+00:00", "Z")
        return {"resource_id": res_id, "state": "ready", "access": access, "lease_expires_at": lease_exp}

    def _runtime_lock(self, resource_id: str) -> asyncio.Lock:
        # Active callers hold the lock strongly; no process-lifetime map of old IDs.
        return self._runtime_locks.setdefault(resource_id, asyncio.Lock())

    async def _publish_runtime_supply_locked(self) -> bool:
        cfg, specs, resources = await self._load_state_locked()
        saved_specs = deepcopy(specs)
        return await publish_changed(
            self.store, saved_specs, specs, self.project(cfg, specs, resources),
        )

    async def _managed_operation(self, action: str, data: dict[str, Any]) -> dict[str, Any]:
        res_id = data.get("resource_id")
        if not isinstance(res_id, str) or not res_id:
            fail("invalid_request", "Missing resource identity")
        # Keep one writer per resource; never hold the admission/settings lock
        # across native preparation, signals, or Gitea identity I/O.
        async with self._runtime_lock(res_id):
            try:
                async with self.lock:
                    cfg, _ = await self.store.load_config(self.default_config)
                    res = await self.store.load_resource(res_id)
                    if res is None or res.get("runner_contract") != VERSION:
                        fail("not_found", "Managed resource not found")
                    spec = None
                    if action == "start":
                        specs, _ = await self.store.load_specs(self.default_specs)
                        spec = specs.get(res.get("spec_id"))
                        if not spec or spec.get("capabilities", {}).get("runner_lifecycle_version") != VERSION:
                            fail("not_supported", "Managed Runner capability unavailable")
                before = managed_facts(res)
                supply_changed = False
                if action == "start":
                    output = await self.managed.start(data, res, cfg, spec)
                elif action == "stop":
                    output = await self.managed.stop(data, res, cfg)
                else:
                    output = await self.managed.release(data, res, cfg)
                if action == "release" or output["state"] != before[0]:
                    async with self.lock:
                        supply_changed = await self._publish_runtime_supply_locked()
            except StorageReadError as exc:
                fail("storage_error", str(exc), retryable=True)
            except ManagedError as exc:
                fail(exc.code, "Managed Runner operation was not applied")
        if supply_changed or before != managed_facts(output):
            await self._notify_changed("resource", f"res:{res_id}",
                                       history_changed=any(state in ("released", "stopped", "failed")
                                                           for state in (before[0], output["state"])))
        return output

    async def start_resource(self, data: dict[str, Any]) -> dict[str, Any]:
        if isinstance(data, dict) and data.get("runner_contract") == VERSION:
            return await self._managed_operation("start", data)
        fail("invalid_request", "start_resource requires a managed Runner allocation")

    async def stop_resource(self, data: dict[str, Any]) -> dict[str, Any]:
        if isinstance(data, dict) and data.get("runner_contract") == VERSION:
            return await self._managed_operation("stop", data)
        fail("invalid_request", "stop_resource requires a managed Runner allocation")

    async def _observe_managed_once(self, *, recover=False) -> list[str]:
        changed = {}
        resources = {}
        for state in ("ready", "creating", "starting"):
            rows = await self.sdk.storage_query(category="resource",
                filter={"runner_contract": VERSION, "state": state}, limit=FULL_QUERY_LIMIT)
            observed = indexed_rows(rows, f"{self.store.provider_id} managed observation", "resource_id", "res")
            for rid, resource in observed.items():
                if resource.get("runner_contract") == VERSION and resource.get("state") == state:
                    if rid in resources:
                        raise StorageReadError(f"{self.store.provider_id}: inconsistent managed observation")
                    resources[rid] = resource
        for rid in resources:
            lock = self._runtime_lock(rid)
            if lock.locked():
                continue
            async with lock:
                async with self.lock:
                    cfg, _ = await self.store.load_config(self.default_config)
                    current = await self.store.load_resource(rid)
                    spec = None
                    if current and current["runner_runtime"]["phase"] == "registering":
                        specs, _ = await self.store.load_specs(self.default_specs)
                        candidate = specs.get(current["spec_id"])
                        if candidate and candidate.get("capabilities", {}).get("runner_lifecycle_version") == VERSION:
                            spec = candidate
                if current is None:
                    continue
                prior_state = current["state"]
                if await self.managed.observe(current, cfg, recover=recover, spec=spec):
                    if current["state"] != prior_state:
                        async with self.lock:
                            await self._publish_runtime_supply_locked()
                    changed[rid] = current["state"] in ("released", "stopped", "failed")
        for rid, history_changed in changed.items():
            await self._notify_changed("resource", f"res:{rid}", history_changed=history_changed)
        return list(changed)

    async def observe_managed(self) -> None:
        recovery = True
        while True:
            changed = []
            try:
                changed = await self._observe_managed_once(recover=recovery)
                recovery = False
            except (StorageReadError, DomainExecutionFailed):
                pass
            await asyncio.sleep(1 if changed else 3)

    async def release_resource(self, data: dict[str, Any]) -> dict[str, Any]:
        if not isinstance(data, dict):
            fail("invalid_request", "请求载荷必须为对象")
        op_id = str(data.get("operation_id") or "").strip()
        res_id = str(data.get("resource_id") or "").strip()
        if not op_id or not res_id:
            fail("invalid_request", "release_resource 必须提供 operation_id 与 resource_id")

        if data.get("runner_contract") == VERSION:
            return await self._managed_operation("release", data)
        if self.legacy_access is None:
            fail("not_supported", "Legacy direct release is not available")
        async with self.lock:
            cached = await self._check_op_dedup_locked(op_id, "release_resource", data)
            if cached is not None:
                return cached
            config, specs, resources = await self._load_state_locked()
            res = resources.get(res_id)
            if not res:
                fail("not_found", f"未找到计算资源 '{res_id}'")
            if res.get("runner_contract") == VERSION:
                fail("conflict", "Managed resource requires a matching lifecycle contract")
            res["state"] = "released"
            res["updated_at"] = utc_now()
            meta, quota = self.project(config, specs, resources)
            await self.store.publish_supply(
                config=None,
                meta=meta,
                quota=quota,
                specs=specs,
                changed_resources=[res],
            )
            result = {"resource_id": res_id, "state": "released"}
            await self.store.record_op_dedup(op_id, "release_resource", data, result)

        await self._notify_changed("resource", f"res:{res_id}", history_changed=True)
        return result

    async def reconcile(self, data: dict[str, Any]) -> dict[str, Any]:
        await self._refresh_supply()
        try:
            await self._observe_managed_once()
        except StorageReadError as exc:
            fail("storage_error", str(exc), retryable=True)
        async with self.lock:
            config, specs, resources = await self._load_state_locked()
            saved_specs = deepcopy(specs)
            meta, quota = self.project(config, specs, resources)
            changed = await publish_changed(self.store, saved_specs, specs, (meta, quota))
            out = {
                "provider_id": self.store.provider_id,
                "reconciled": True,
                "provider_status": meta["status"],
                "specs_count": len(specs),
                "observed_at": quota["observed_at"],
            }
        if changed:
            await self._notify_changed("quota", "current")
        return out
