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
import uuid
from weakref import WeakValueDictionary

from atelier_sdk import AtelierDomain, DomainExecutionFailed
from provider_peer_link import create_provider_peer_link
from provider_store import ProviderStore, StorageReadError, extract_rows_strict

from .managed_runner import ManagedRunner, ManagedError, result as managed_result
from .runtime import VERSION

from .state import (
    ACTIVE_RESOURCE_STATES,
    PROVIDER_ID,
    build_settings_schema,
    default_config,
    default_specs,
    detect_local_platform,
    recompute_spec_admission,
    utc_now,
    validate_config_update,
)

domain = AtelierDomain("provider_local")


def _fail(code: str, message: str, *, retryable: bool = False, details: dict[str, Any] | None = None) -> None:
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


def _format_redacted_config(config: dict[str, Any], specs: dict[str, dict[str, Any]]) -> dict[str, Any]:
    values = deepcopy(config)
    values["spec_capacities"] = [
        {
            "spec_id": spec["spec_id"],
            "host": spec.get("host", "localhost"),
            "capacity": int(spec["capacity"]),
            "enabled": bool(spec["enabled"]),
        }
        for spec in sorted(specs.values(), key=lambda s: s["spec_id"])
    ]
    return {"values": values}


def without_time(row: dict[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in row.items() if k not in {"updated_at", "observed_at"}}


def managed_facts(resource: dict[str, Any]) -> tuple[str, dict[str, Any]]:
    runtime = deepcopy(resource["runner_runtime"])
    runtime.pop("operations", None)
    return resource["state"], without_time(runtime)


class LocalComputeProvider:
    """Self-hosted local/LAN compute provider backed directly by `store_provider_local`."""

    def __init__(self, sdk_domain: Any) -> None:
        self.sdk = sdk_domain
        self.store = ProviderStore(sdk_domain, PROVIDER_ID)
        self.managed = ManagedRunner(self.store)
        self.peer_link = create_provider_peer_link(sdk_domain, PROVIDER_ID, build_settings_schema)
        self.lock = asyncio.Lock()
        self._runtime_locks: WeakValueDictionary[str, asyncio.Lock] = WeakValueDictionary()
        self._bg_tasks: set[asyncio.Task[Any]] = set()

    def _spawn(self, coro) -> asyncio.Task[Any]:
        task = asyncio.create_task(coro)
        self._bg_tasks.add(task)
        task.add_done_callback(self._bg_tasks.discard)
        return task

    async def _load_state_locked(self) -> tuple[dict[str, Any], dict[str, dict[str, Any]], dict[str, dict[str, Any]]]:
        try:
            config, _ = await self.store.load_config(default_config)
            specs, _ = await self.store.load_specs(default_specs)
            resources = await self.store.load_resources()
            return config, specs, resources
        except StorageReadError as exc:
            _fail("storage_error", str(exc), retryable=True)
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
            _fail("storage_error", str(exc), retryable=True)
            return None
        if status == "hit" and cached is not None:
            return deepcopy(cached)
        if status == "conflict":
            _fail("conflict", f"operation_id '{op_id}' 已被用于不同的操作或参数载荷")
        return None

    async def bootstrap(self) -> None:
        async with self.lock:
            config, has_cfg = await self.store.load_config(default_config)
            specs, _ = await self.store.load_specs(default_specs)
            resources = await self.store.load_resources()
            meta, quota = recompute_spec_admission(config, specs, resources)
            await self.store.publish_supply(
                config=config if not has_cfg else None,
                meta=meta,
                quota=quota,
                specs=specs,
            )

    async def _notify_changed(self, category: str, record_id: str | None = None) -> None:
        try:
            await self.sdk.notify(
                "info",
                f"{PROVIDER_ID} {category} updated",
                title="StateChanged",
                details={"category": category, "record_id": record_id},
            )
        except Exception:  # noqa: BLE001
            pass
        await self.peer_link.notify_peer(
            "cluster",
            "cluster.notify_provider_changed",
            "NotifyProviderChanged",
            {"provider_id": PROVIDER_ID, "category": category, "record_id": record_id},
        )

    async def register_settings_with_ui(self) -> None:
        await self.peer_link.start()

    def get_config_schema(self) -> dict[str, Any]:
        return build_settings_schema()

    async def get_redacted_config(self) -> dict[str, Any]:
        async with self.lock:
            try:
                config, _ = await self.store.load_config(default_config)
                specs, _ = await self.store.load_specs(default_specs)
            except StorageReadError as exc:
                _fail("storage_error", str(exc), retryable=True)
            return _format_redacted_config(config, specs)

    async def set_config(self, data: dict[str, Any]) -> dict[str, Any]:
        if not isinstance(data, dict):
            _fail("invalid_request", "请求载荷必须为对象")
        values = data.get("values") if isinstance(data.get("values"), dict) else data
        op_id = str(data.get("operation_id") or "")

        async with self.lock:
            cached = await self._check_op_dedup_locked(op_id, "set_config", data)
            if cached is not None:
                return cached
            config, specs, resources = await self._load_state_locked()
            try:
                next_cfg, spec_updates = validate_config_update(config, values)
            except ValueError as exc:
                _fail("invalid_request", str(exc))

            if any(config.get(k) != next_cfg.get(k) for k in ("workspace_root", "runner_binary", "runner_supervisor")):
                if any(r.get("runner_contract") == VERSION and (
                    r["state"] != "released" or r["runner_runtime"]["cleanup"] == "pending"
                ) for r in resources.values()):
                    _fail("conflict", "Cannot change Local Runner paths while managed obligations remain")

            removed_ids: list[str] = []
            if spec_updates is not None:
                incoming_ids = {item["spec_id"] for item in spec_updates}
                removed_ids = [sid for sid in list(specs.keys()) if sid not in incoming_ids]
                for sid in removed_ids:
                    if int(specs[sid].get("active_count", 0)) > 0:
                        _fail("conflict", f"规格 '{sid}' 仍有活跃资源，无法删除")
                for sid in removed_ids:
                    specs.pop(sid, None)
                now = utc_now()
                for item in spec_updates:
                    sid = item["spec_id"]
                    host = item["host"]
                    if sid in specs:
                        if specs[sid].get("host") != host and any(r.get("spec_id") == sid
                            and r.get("state") in ACTIVE_RESOURCE_STATES for r in resources.values()):
                            _fail("conflict", "Cannot repoint a specification with active allocations")
                        specs[sid]["host"] = host
                        specs[sid]["capacity"] = item["capacity"]
                        specs[sid]["enabled"] = item["enabled"]
                        is_local = host in ("localhost", "127.0.0.1")
                        os_name, arch, _ = detect_local_platform() if is_local else ("unknown", "unknown", 0)
                        specs[sid].update({"os":os_name, "arch":arch, "execution_protocols":["host" if is_local else "ssh"]})
                    else:
                        is_local = host in ("localhost", "127.0.0.1")
                        os_name, arch, _ = detect_local_platform() if is_local else ("unknown", "unknown", 0)
                        specs[sid] = {
                            "spec_id": sid,
                            "display_name": f"{'Local' if is_local else 'LAN'} {sid} ({host})",
                            "host": host,
                            "enabled": item["enabled"],
                            "allocatable": True,
                            "supply_stage": "healthy",
                            "allocatable_reason": None,
                            "capacity": item["capacity"],
                            "active_count": 0,
                            "os": os_name,
                            "arch": arch,
                            "lifecycle_mode": "ephemeral",
                            "execution_protocols": ["host"] if is_local else ["ssh"],
                            "hardware": {"cpu_cores": 4, "memory_mb": 16384, "disk_gb": 100, "gpu": None},
                            "boot_timeout_seconds": 30,
                            "capabilities": {"stoppable": False, "persistent_workspace": True},
                            "updated_at": now,
                        }

            meta, quota = recompute_spec_admission(next_cfg, specs, resources)
            for sid in removed_ids:
                await self.sdk.storage_delete(record_id=f"spec:{sid}")
            await self.store.publish_supply(config=next_cfg, meta=meta, quota=quota, specs=specs)
            result = {
                "updated": True,
                "provider_status": meta["status"],
                "values": _format_redacted_config(next_cfg, specs)["values"],
            }
            await self.store.record_op_dedup(op_id, "set_config", data, result)

        await self._notify_changed("spec", "state")
        return result

    async def set_enabled(self, data: dict[str, Any]) -> dict[str, Any]:
        if not isinstance(data, dict) or not isinstance(data.get("enabled"), bool):
            _fail("invalid_request", "enabled 必须为布尔值")
        enabled = data["enabled"]
        spec_id = data.get("spec_id")
        op_id = str(data.get("operation_id") or "")

        async with self.lock:
            cached = await self._check_op_dedup_locked(op_id, "set_enabled", data)
            if cached is not None:
                return cached
            config, specs, resources = await self._load_state_locked()
            if spec_id is not None:
                sid = str(spec_id)
                if sid not in specs:
                    _fail("not_found", f"未知算力规格 '{sid}'")
                specs[sid]["enabled"] = enabled
                write_cfg = None
            else:
                config["enabled"] = enabled
                write_cfg = config
            meta, quota = recompute_spec_admission(config, specs, resources)
            await self.store.publish_supply(config=write_cfg, meta=meta, quota=quota, specs=specs)
            result = {
                "provider_id": PROVIDER_ID,
                "spec_id": spec_id,
                "enabled": enabled,
                "provider_status": meta["status"],
            }
            await self.store.record_op_dedup(op_id, "set_enabled", data, result)

        await self._notify_changed("spec", f"spec:{spec_id}" if spec_id else "state")
        return result

    async def create_resource(self, data: dict[str, Any]) -> dict[str, Any]:
        if not isinstance(data, dict):
            _fail("invalid_request", "请求载荷必须为对象")
        op_id = str(data.get("operation_id") or "").strip()
        client_ref = str(data.get("client_ref") or "").strip()
        spec_id = str(data.get("spec_id") or "").strip()
        if not op_id or not client_ref or not spec_id:
            _fail("invalid_request", "create_resource 必须提供 operation_id、client_ref 与 spec_id")

        version = data.get("runner_contract")
        if version is not None and (type(version) is not int or version != VERSION):
            _fail("not_supported", "Unsupported Runner lifecycle contract")

        async with self.lock:
            cached = await self._check_op_dedup_locked(op_id, "create_resource", data)
            if cached is not None:
                return cached
            config, specs, resources = await self._load_state_locked()
            for existing in resources.values():
                if existing.get("client_ref") != client_ref:
                    if (existing.get("runner_contract") == VERSION
                        and existing["runner_runtime"]["operations"]["create"]["id"] == op_id):
                        _fail("conflict", "Allocation create operation already belongs to another resource")
                    continue
                if existing.get("runner_contract") == VERSION or version == VERSION:
                    if existing.get("runner_contract") != version or existing.get("spec_id") != spec_id or existing["runner_runtime"]["operations"]["create"]["id"] != op_id:
                        _fail("conflict", "Allocation create identity conflict")
                    return managed_result(existing)
                if existing.get("state") in ACTIVE_RESOURCE_STATES:
                    return {
                        "resource_id": existing["resource_id"],
                        "spec_id": existing["spec_id"],
                        "state": existing["state"],
                        "idempotent_hit": True,
                    }
            if spec_id not in specs:
                _fail("not_found", f"未知算力规格 '{spec_id}'")
            meta, quota = recompute_spec_admission(config, specs, resources)
            spec = specs[spec_id]
            if version == VERSION and spec.get("capabilities", {}).get("runner_lifecycle_version") != VERSION:
                _fail("not_supported", "Managed Runner unavailable for this specification")
            if not config.get("enabled", True) or not spec.get("enabled", True):
                _fail("disabled", f"本机算力池或规格 '{spec_id}' 已停用")
            if int(spec["active_count"]) >= int(spec["capacity"]):
                _fail(
                    "capacity_unavailable",
                    f"规格 '{spec_id}' 并发槽位已满 ({spec['active_count']}/{spec['capacity']})",
                    retryable=True,
                )
            for pool in meta.get("shared_pools") or []:
                if spec_id in (pool.get("spec_ids") or []):
                    occupied = int(pool.get("active", 0)) + int(pool.get("reserved", 0))
                    limit = int(pool.get("limit", 1))
                    if occupied >= limit:
                        _fail(
                            "capacity_unavailable",
                            f"本机共享并发槽池 '{pool.get('pool_id')}' 已满 ({occupied}/{limit})",
                            retryable=True,
                            details={"pool_id": pool.get("pool_id"), "limit": limit, "occupied": occupied},
                        )

            res_id = f"loc-{uuid.uuid4().hex}"
            now = utc_now()
            resource = {
                "resource_id": res_id,
                "provider_id": PROVIDER_ID,
                "spec_id": spec_id,
                "lifecycle_mode": "ephemeral",
                "state": "ready",
                "client_ref": client_ref,
                "provider_instance_ref": spec.get("host", "localhost"),
                "created_at": now,
                "updated_at": now,
                "last_error": None,
            }
            if version == VERSION:
                resource.update({
                    "runner_contract": VERSION,
                    "runner_runtime": {"phase": "reserved", "cleanup": "none", "operations": {"create": {"id": op_id}}},
                })
            resources[res_id] = resource
            meta, quota = recompute_spec_admission(config, specs, resources)
            await self.store.publish_supply(
                config=None,
                meta=meta,
                quota=quota,
                specs=specs,
                changed_resources=[resource],
            )
            result = {
                "resource_id": res_id,
                "spec_id": spec_id,
                "state": "ready",
                "provider_instance_ref": resource["provider_instance_ref"],
            }
            if version == VERSION:
                result = managed_result(resource)
            else:
                await self.store.record_op_dedup(op_id, "create_resource", data, result)

        await self._notify_changed("resource", f"res:{res_id}")
        return result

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
        prior_meta = extract_rows_strict(
            await self.sdk.storage_query(record_id="state"), "Local supply projection")
        prior_quota, _ = await self.store.load_quota(dict)
        meta, quota = recompute_spec_admission(cfg, specs, resources)
        # Compare the persisted projection, excluding observation timestamps.
        if (without_time(prior_meta[0] if prior_meta else {}) == without_time(meta)
            and without_time(prior_quota) == without_time(quota)
            and {sid: without_time(row) for sid, row in saved_specs.items()}
                == {sid: without_time(row) for sid, row in specs.items()}):
            return False
        await self.store.publish_supply(config=None, meta=meta, quota=quota, specs=specs)
        return True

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


@domain.handler("get_config_schema")
async def get_config_schema(_msg: Any) -> dict[str, Any]:
    return provider.get_config_schema()


@domain.handler("get_config")
async def get_config(_msg: Any) -> dict[str, Any]:
    return await provider.get_redacted_config()


@domain.handler("set_config")
async def set_config(msg: Any) -> dict[str, Any]:
    return await provider.set_config(msg.data)


@domain.handler("set_enabled")
async def set_enabled(msg: Any) -> dict[str, Any]:
    return await provider.set_enabled(msg.data)


@domain.handler("create_resource")
async def create_resource(msg: Any) -> dict[str, Any]:
    if isinstance(msg.data, dict) and "runner_contract" in msg.data and msg.source_domain != "cluster":
        _fail("unauthorized", "Managed control requires the Cluster domain")
    return await provider.create_resource(msg.data)


@domain.handler("acquire_access")
async def acquire_access(msg: Any) -> dict[str, Any]:
    return await provider.acquire_access(msg.data)


@domain.handler("start_resource")
async def start_resource(msg: Any) -> dict[str, Any]:
    if isinstance(msg.data, dict) and "runner_contract" in msg.data and msg.source_domain != "cluster":
        _fail("unauthorized", "Managed control requires the Cluster domain")
    return await provider.start_resource(msg.data)


@domain.handler("stop_resource")
async def stop_resource(msg: Any) -> dict[str, Any]:
    if isinstance(msg.data, dict) and "runner_contract" in msg.data and msg.source_domain != "cluster":
        _fail("unauthorized", "Managed control requires the Cluster domain")
    return await provider.stop_resource(msg.data)


@domain.handler("release_resource")
async def release_resource(msg: Any) -> dict[str, Any]:
    if isinstance(msg.data, dict) and "runner_contract" in msg.data and msg.source_domain != "cluster":
        _fail("unauthorized", "Managed control requires the Cluster domain")
    return await provider.release_resource(msg.data)


@domain.handler("reconcile")
async def reconcile(msg: Any) -> dict[str, Any]:
    return await provider.reconcile(msg.data)


async def _on_start() -> None:
    await provider.bootstrap()
    provider._spawn(provider.observe_managed())
    provider._spawn(provider.register_settings_with_ui())


async def _on_close() -> None:
    for task in list(provider._bg_tasks):
        task.cancel()


if __name__ == "__main__":
    asyncio.run(domain.run_async(on_start=_on_start, on_close=_on_close))
