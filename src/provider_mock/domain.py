"""Generic mock compute Provider domain implementing the aligned 10-handler contract.

Stores all authoritative state in `store_provider_mock` via `kernel.storage`,
enforces atomic quota and concurrency checks on `create_resource` / `start_resource`,
issues ephemeral execution access descriptors solely via `acquire_access`, and
registers its declarative settings schema with `web.register_settings_schema`.
"""

from __future__ import annotations

import asyncio
import uuid
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from typing import Any

from atelier_sdk import AtelierDomain, DomainExecutionFailed, DomainRequestError

from .state import (
    ACTIVE_RESOURCE_STATES,
    PROVIDER_ID,
    build_settings_schema,
    default_config,
    default_quota,
    default_specs,
    mask_secret_hint,
    recompute_spec_admission,
    utc_now,
    validate_config_update,
)

domain = AtelierDomain("provider_mock")


def _fail(code: str, message: str, *, retryable: bool = False, details: dict[str, Any] | None = None):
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


def _extract_rows(result: Any) -> list[dict[str, Any]]:
    if not isinstance(result, dict):
        return []
    raw = result.get("records")
    if raw is None:
        raw = result.get("rows")
    if raw is None:
        raw = result.get("items")
    if not isinstance(raw, list):
        return []
    rows: list[dict[str, Any]] = []
    for item in raw:
        if not isinstance(item, dict):
            continue
        data = item.get("data")
        rows.append(data if isinstance(data, dict) else item)
    return rows


class MockComputeProvider:
    """Stateful generic compute provider backed by `store_provider_mock`."""

    def __init__(self, sdk_domain: Any) -> None:
        self.sdk = sdk_domain
        self.lock = asyncio.Lock()
        self.config: dict[str, Any] = default_config()
        self.specs: dict[str, dict[str, Any]] = default_specs()
        self.quota: dict[str, Any] = default_quota(self.config)
        self.resources: dict[str, dict[str, Any]] = {}
        self.op_dedup: dict[str, dict[str, Any]] = {}
        self.meta: dict[str, Any] = {}
        # Ephemeral access descriptors live ONLY in memory while state == "ready"
        self._ephemeral_access: dict[str, dict[str, Any]] = {}
        self._bg_tasks: set[asyncio.Task[Any]] = set()

    def _spawn(self, coro) -> asyncio.Task[Any]:
        task = asyncio.create_task(coro)
        self._bg_tasks.add(task)
        task.add_done_callback(self._bg_tasks.discard)
        return task

    async def bootstrap(self) -> None:
        """Load persisted authoritative records from store_provider_mock or seed defaults."""
        async with self.lock:
            cfg_rows = _extract_rows(await self.sdk.storage_query(record_id="global"))
            if cfg_rows:
                self.config = {**default_config(), **cfg_rows[0]}

            spec_rows = _extract_rows(await self.sdk.storage_query(category="spec"))
            if spec_rows:
                self.specs = {str(s["spec_id"]): s for s in spec_rows if isinstance(s.get("spec_id"), str)}
            else:
                self.specs = default_specs()

            quota_rows = _extract_rows(await self.sdk.storage_query(record_id="current"))
            if quota_rows:
                self.quota = quota_rows[0]
            else:
                self.quota = default_quota(self.config)

            res_rows = _extract_rows(await self.sdk.storage_query(category="resource"))
            self.resources = {
                str(r["resource_id"]): r for r in res_rows if isinstance(r.get("resource_id"), str)
            }

            op_rows = _extract_rows(await self.sdk.storage_query(category="op_dedup"))
            self.op_dedup = {
                str(o["operation_id"]): o for o in op_rows if isinstance(o.get("operation_id"), str)
            }

            await self._persist_all_locked()

    async def _persist_all_locked(self) -> None:
        self._sync_quota_thresholds_locked()
        self.meta = recompute_spec_admission(self.config, self.quota, self.specs, self.resources)
        await self.sdk.storage_insert("global", "config", self.config, upsert=True)
        await self.sdk.storage_insert("state", "provider_meta", self.meta, upsert=True)
        await self.sdk.storage_insert("current", "quota", self.quota, upsert=True)
        for sid, spec in self.specs.items():
            await self.sdk.storage_insert(f"spec:{sid}", "spec", spec, upsert=True)
        for rid, res in self.resources.items():
            await self.sdk.storage_insert(f"res:{rid}", "resource", res, upsert=True)

    def _sync_quota_thresholds_locked(self) -> None:
        for dim in self.quota.get("dimensions") or []:
            if dim.get("scope") == "provider":
                dim["soft_limit_remaining"] = int(self.config["shared_soft_remaining"])
                dim["hard_limit_remaining"] = int(self.config["shared_hard_remaining"])
            elif dim.get("scope") == "spec" and dim.get("spec_id") == "windows-x64":
                dim["soft_limit_remaining"] = int(self.config["windows_soft_remaining"])
                dim["hard_limit_remaining"] = int(self.config["windows_hard_remaining"])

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

    async def register_settings_with_ui(self) -> None:
        """Best-effort registration of declarative settings schema with optional UI host."""
        try:
            await self.sdk.request(
                "web.register_settings_schema",
                "RegisterSettingsSchema",
                {},
                build_settings_schema(),
                timeout=3.0,
            )
            self.sdk.logger.info("Registered settings schema with web host", component=PROVIDER_ID)
        except DomainRequestError:
            # Optional UI host may not be mounted or not active yet; ignore gracefully.
            pass
        except Exception:  # noqa: BLE001
            pass

    def get_config_schema(self) -> dict[str, Any]:
        return build_settings_schema()

    def get_redacted_config(self) -> dict[str, Any]:
        values = deepcopy(self.config)
        values.pop("credential_secret_ref", None)
        raw_token = str(values.get("api_token") or "")
        values["api_token"] = ""
        values["api_token_configured"] = bool(raw_token)
        values["api_token_hint"] = mask_secret_hint(raw_token)
        values["spec_capacities"] = [
            {
                "spec_id": spec["spec_id"],
                "capacity": int(spec["capacity"]),
                "enabled": bool(spec["enabled"]),
            }
            for spec in sorted(self.specs.values(), key=lambda s: s["spec_id"])
        ]
        return {"values": values}

    async def set_config(self, data: dict[str, Any]) -> dict[str, Any]:
        if not isinstance(data, dict):
            _fail("invalid_request", "请求载荷必须为对象")
        values = data.get("values") if isinstance(data.get("values"), dict) else data
        op_id = str(data.get("operation_id") or "")

        async with self.lock:
            if op_id and op_id in self.op_dedup:
                return deepcopy(self.op_dedup[op_id]["result"])

            try:
                next_cfg, spec_updates = validate_config_update(self.config, values)
            except ValueError as exc:
                _fail("invalid_request", str(exc))

            if spec_updates is not None:
                for item in spec_updates:
                    sid = item["spec_id"]
                    if sid not in self.specs:
                        _fail("not_found", f"未知算力规格 '{sid}'")
                for item in spec_updates:
                    sid = item["spec_id"]
                    self.specs[sid]["capacity"] = item["capacity"]
                    self.specs[sid]["enabled"] = item["enabled"]

            self.config = next_cfg
            await self._persist_all_locked()
            result = {
                "updated": True,
                "provider_status": self.meta["status"],
                "values": self.get_redacted_config()["values"],
            }
            if op_id:
                rec = {"operation_id": op_id, "action": "set_config", "result": result, "updated_at": utc_now()}
                self.op_dedup[op_id] = rec
                await self.sdk.storage_insert(f"op:{op_id}", "op_dedup", rec, upsert=True)

        await self._notify_changed("spec", "state")
        return result

    async def set_enabled(self, data: dict[str, Any]) -> dict[str, Any]:
        if not isinstance(data, dict) or not isinstance(data.get("enabled"), bool):
            _fail("invalid_request", "enabled 必须为布尔值")
        enabled = data["enabled"]
        spec_id = data.get("spec_id")
        op_id = str(data.get("operation_id") or "")

        async with self.lock:
            if op_id and op_id in self.op_dedup:
                return deepcopy(self.op_dedup[op_id]["result"])

            if spec_id is not None:
                sid = str(spec_id)
                if sid not in self.specs:
                    _fail("not_found", f"未知算力规格 '{sid}'")
                self.specs[sid]["enabled"] = enabled
            else:
                self.config["enabled"] = enabled

            await self._persist_all_locked()
            result = {
                "provider_id": PROVIDER_ID,
                "spec_id": spec_id,
                "enabled": enabled,
                "provider_status": self.meta["status"],
            }
            if op_id:
                rec = {"operation_id": op_id, "action": "set_enabled", "result": result, "updated_at": utc_now()}
                self.op_dedup[op_id] = rec
                await self.sdk.storage_insert(f"op:{op_id}", "op_dedup", rec, upsert=True)

        await self._notify_changed("spec", f"spec:{spec_id}" if spec_id else "state")
        return result

    async def create_resource(self, data: dict[str, Any]) -> dict[str, Any]:
        if not isinstance(data, dict):
            _fail("invalid_request", "请求载荷必须为对象")
        op_id = str(data.get("operation_id") or "").strip()
        client_ref = str(data.get("client_ref") or "").strip()
        spec_id = str(data.get("spec_id") or "").strip()
        lease_seconds = int(data.get("lease_seconds") or 3600)

        if not op_id or not spec_id:
            _fail("invalid_request", "create_resource 必须提供 operation_id 与 spec_id")

        async with self.lock:
            if op_id in self.op_dedup:
                return deepcopy(self.op_dedup[op_id]["result"])

            if client_ref:
                for existing in self.resources.values():
                    if existing.get("client_ref") == client_ref and existing.get("state") not in {"released", "failed"}:
                        return {
                            "operation_id": op_id,
                            "client_ref": client_ref,
                            "resource_id": existing["resource_id"],
                            "spec_id": existing["spec_id"],
                            "state": existing["state"],
                        }

            if spec_id not in self.specs:
                _fail("not_found", f"未知算力规格 '{spec_id}'")

            # Atomic verification of provider/spec enablement, quota admission, and concurrency ceiling
            self.meta = recompute_spec_admission(self.config, self.quota, self.specs, self.resources)
            spec = self.specs[spec_id]
            if not self.config["enabled"] or not spec["enabled"]:
                _fail("disabled", f"规格 '{spec_id}' 或本厂商当前已停用")
            if not spec["allocatable"]:
                code = "quota_unavailable" if spec["allocatable_reason"] == "quota_unavailable" else "quota_exhausted"
                _fail(code, str(spec["allocatable_reason"] or "配额不足，拒绝创建计算资源"))
            if int(spec["active_count"]) >= int(spec["capacity"]):
                _fail("capacity_unavailable", f"规格 '{spec_id}' 并发已达上限 ({spec['capacity']})", retryable=True)

            now = utc_now()
            resource_id = f"res-{uuid.uuid4().hex[:8]}"
            lease_expires_at = (
                (datetime.now(timezone.utc) + timedelta(seconds=max(60, lease_seconds)))
                .isoformat()
                .replace("+00:00", "Z")
            )
            record = {
                "resource_id": resource_id,
                "client_ref": client_ref or None,
                "spec_id": spec_id,
                "lifecycle_mode": spec["lifecycle_mode"],
                "state": "creating",
                "vendor_ref": f"mock-vm-{resource_id[-6:]}",
                "created_at": now,
                "updated_at": now,
                "lease_expires_at": lease_expires_at,
                "last_operation": {
                    "operation_id": op_id,
                    "action": "create",
                    "status": "accepted",
                },
            }
            self.resources[resource_id] = record
            await self._persist_all_locked()

            result = {
                "operation_id": op_id,
                "client_ref": client_ref or None,
                "resource_id": resource_id,
                "spec_id": spec_id,
                "state": "creating",
            }
            dedup = {"operation_id": op_id, "client_ref": client_ref or None, "resource_id": resource_id, "action": "create", "result": result, "updated_at": now}
            self.op_dedup[op_id] = dedup
            await self.sdk.storage_insert(f"op:{op_id}", "op_dedup", dedup, upsert=True)

        await self._notify_changed("resource", f"res:{resource_id}")
        self._spawn(self._finish_boot(resource_id, op_id, expected_state="creating"))
        return result

    async def _finish_boot(self, resource_id: str, op_id: str, expected_state: str) -> None:
        delay = max(0.05, int(self.config.get("boot_delay_ms", 600)) / 1000.0)
        await asyncio.sleep(delay)
        async with self.lock:
            res = self.resources.get(resource_id)
            if not res or res.get("state") != expected_state:
                return
            res["state"] = "ready"
            res["updated_at"] = utc_now()
            res["last_operation"] = {"operation_id": op_id, "action": expected_state, "status": "succeeded"}
            self._ephemeral_access[resource_id] = {
                "protocol": "ssh",
                "host": "127.0.0.1",
                "port": 2222,
                "user": "mock-exec",
                "workspace_dir": f"/workspace/{resource_id}",
                "credential_ref": f"ephemeral://mock/{resource_id}/{uuid.uuid4().hex[:8]}",
            }
            await self._persist_all_locked()
        await self._notify_changed("resource", f"res:{resource_id}")

    async def acquire_access(self, data: dict[str, Any]) -> dict[str, Any]:
        if not isinstance(data, dict) or not data.get("resource_id"):
            _fail("invalid_request", "acquire_access 必须提供 resource_id")
        resource_id = str(data["resource_id"])
        async with self.lock:
            res = self.resources.get(resource_id)
            if not res:
                _fail("not_found", f"未找到计算资源 '{resource_id}'")
            if res.get("state") != "ready":
                _fail("conflict", f"计算资源 '{resource_id}' 当前处于 {res.get('state')}，尚未就绪")
            access = self._ephemeral_access.get(resource_id)
            if not access:
                access = {
                    "protocol": "ssh",
                    "host": "127.0.0.1",
                    "port": 2222,
                    "user": "mock-exec",
                    "workspace_dir": f"/workspace/{resource_id}",
                    "credential_ref": f"ephemeral://mock/{resource_id}/{uuid.uuid4().hex[:8]}",
                }
                self._ephemeral_access[resource_id] = access
            return {
                "resource_id": resource_id,
                "state": "ready",
                "access": deepcopy(access),
                "lease_expires_at": res.get("lease_expires_at"),
            }

    async def start_resource(self, data: dict[str, Any]) -> dict[str, Any]:
        if not isinstance(data, dict):
            _fail("invalid_request", "请求载荷必须为对象")
        op_id = str(data.get("operation_id") or "").strip()
        resource_id = str(data.get("resource_id") or "").strip()
        if not op_id or not resource_id:
            _fail("invalid_request", "start_resource 必须提供 operation_id 与 resource_id")

        async with self.lock:
            if op_id in self.op_dedup:
                return deepcopy(self.op_dedup[op_id]["result"])
            res = self.resources.get(resource_id)
            if not res:
                _fail("not_found", f"未找到计算资源 '{resource_id}'")
            if res["state"] in {"starting", "ready"}:
                return {"operation_id": op_id, "resource_id": resource_id, "state": res["state"]}
            if res["state"] != "stopped":
                _fail("conflict", f"资源 '{resource_id}' 当前状态为 {res['state']}，无法启动")

            spec = self.specs[res["spec_id"]]
            self.meta = recompute_spec_admission(self.config, self.quota, self.specs, self.resources)
            if not self.config["enabled"] or not spec["enabled"]:
                _fail("disabled", "厂商或该规格已停用")
            if not spec["allocatable"]:
                _fail("quota_exhausted", str(spec["allocatable_reason"] or "配额不足"))
            if int(spec["active_count"]) >= int(spec["capacity"]):
                _fail("capacity_unavailable", f"规格 '{spec['spec_id']}' 并发已满", retryable=True)

            res["state"] = "starting"
            res["updated_at"] = utc_now()
            res["last_operation"] = {"operation_id": op_id, "action": "start", "status": "accepted"}
            await self._persist_all_locked()

            result = {"operation_id": op_id, "resource_id": resource_id, "state": "starting"}
            dedup = {"operation_id": op_id, "resource_id": resource_id, "action": "start", "result": result, "updated_at": utc_now()}
            self.op_dedup[op_id] = dedup
            await self.sdk.storage_insert(f"op:{op_id}", "op_dedup", dedup, upsert=True)

        await self._notify_changed("resource", f"res:{resource_id}")
        self._spawn(self._finish_boot(resource_id, op_id, expected_state="starting"))
        return result

    async def stop_resource(self, data: dict[str, Any]) -> dict[str, Any]:
        if not isinstance(data, dict):
            _fail("invalid_request", "请求载荷必须为对象")
        op_id = str(data.get("operation_id") or "").strip()
        resource_id = str(data.get("resource_id") or "").strip()
        if not op_id or not resource_id:
            _fail("invalid_request", "stop_resource 必须提供 operation_id 与 resource_id")

        async with self.lock:
            if op_id in self.op_dedup:
                return deepcopy(self.op_dedup[op_id]["result"])
            res = self.resources.get(resource_id)
            if not res:
                _fail("not_found", f"未找到计算资源 '{resource_id}'")
            spec = self.specs.get(res["spec_id"])
            if not spec or not spec.get("capabilities", {}).get("stoppable", False):
                _fail("invalid_request", f"规格 '{res['spec_id']}' 为临时型算力不支持停机，请调用 release_resource")
            if res["state"] in {"stopping", "stopped"}:
                return {"operation_id": op_id, "resource_id": resource_id, "state": res["state"]}

            res["state"] = "stopping"
            res["updated_at"] = utc_now()
            res["last_operation"] = {"operation_id": op_id, "action": "stop", "status": "accepted"}
            self._ephemeral_access.pop(resource_id, None)
            await self._persist_all_locked()

            result = {"operation_id": op_id, "resource_id": resource_id, "state": "stopping"}
            dedup = {"operation_id": op_id, "resource_id": resource_id, "action": "stop", "result": result, "updated_at": utc_now()}
            self.op_dedup[op_id] = dedup
            await self.sdk.storage_insert(f"op:{op_id}", "op_dedup", dedup, upsert=True)

        await self._notify_changed("resource", f"res:{resource_id}")
        self._spawn(self._finish_teardown(resource_id, op_id, target_state="stopped"))
        return result

    async def release_resource(self, data: dict[str, Any]) -> dict[str, Any]:
        if not isinstance(data, dict):
            _fail("invalid_request", "请求载荷必须为对象")
        op_id = str(data.get("operation_id") or "").strip()
        resource_id = str(data.get("resource_id") or "").strip()
        if not op_id or not resource_id:
            _fail("invalid_request", "release_resource 必须提供 operation_id 与 resource_id")

        async with self.lock:
            if op_id in self.op_dedup:
                return deepcopy(self.op_dedup[op_id]["result"])
            res = self.resources.get(resource_id)
            if not res:
                _fail("not_found", f"未找到计算资源 '{resource_id}'")
            if res["state"] in {"releasing", "released"}:
                return {"operation_id": op_id, "resource_id": resource_id, "state": res["state"]}

            res["state"] = "releasing"
            res["updated_at"] = utc_now()
            res["last_operation"] = {"operation_id": op_id, "action": "release", "status": "accepted"}
            self._ephemeral_access.pop(resource_id, None)
            await self._persist_all_locked()

            result = {"operation_id": op_id, "resource_id": resource_id, "state": "releasing"}
            dedup = {"operation_id": op_id, "resource_id": resource_id, "action": "release", "result": result, "updated_at": utc_now()}
            self.op_dedup[op_id] = dedup
            await self.sdk.storage_insert(f"op:{op_id}", "op_dedup", dedup, upsert=True)

        await self._notify_changed("resource", f"res:{resource_id}")
        self._spawn(self._finish_teardown(resource_id, op_id, target_state="released"))
        return result

    async def _finish_teardown(self, resource_id: str, op_id: str, target_state: str) -> None:
        await asyncio.sleep(0.15)
        async with self.lock:
            res = self.resources.get(resource_id)
            if not res:
                return
            res["state"] = target_state
            res["updated_at"] = utc_now()
            res["last_operation"] = {"operation_id": op_id, "action": target_state, "status": "succeeded"}
            self._ephemeral_access.pop(resource_id, None)
            # Settle 1 simulated minute of quota usage on teardown
            for dim in self.quota.get("dimensions") or []:
                scope = dim.get("scope", "provider")
                if scope == "provider" or (scope == "spec" and dim.get("spec_id") == res.get("spec_id")):
                    dim["used"] = int(dim.get("used", 0)) + 1
                    dim["remaining"] = max(0, int(dim.get("limit", 0)) - int(dim["used"]))
            self.quota["observed_at"] = utc_now()
            await self._persist_all_locked()
        await self._notify_changed("resource", f"res:{resource_id}")

    async def reconcile(self, data: dict[str, Any] | None = None) -> dict[str, Any]:
        async with self.lock:
            self.quota["observed_at"] = utc_now()
            for res in self.resources.values():
                if res.get("state") == "uncertain":
                    res["state"] = "released"
                    res["updated_at"] = utc_now()
            await self._persist_all_locked()
            summary = {
                "provider_id": PROVIDER_ID,
                "status": self.meta["status"],
                "specs": {sid: {"allocatable": s["allocatable"], "capacity": s["capacity"], "active_count": s["active_count"]} for sid, s in self.specs.items()},
                "observed_at": self.quota["observed_at"],
            }
        await self._notify_changed("spec", "state")
        return summary


provider = MockComputeProvider(domain)


@domain.handler("get_config_schema")
async def get_config_schema(msg):
    """Return the mock provider declarative settings schema."""
    return provider.get_config_schema()


@domain.handler("get_config")
async def get_config(msg):
    """Return redacted mock provider configuration."""
    return provider.get_redacted_config()


@domain.handler("set_config")
async def set_config(msg):
    """Validate and persist mock provider configuration and secret references into store_provider_mock."""
    return await provider.set_config(msg.data)


@domain.handler("set_enabled")
async def set_enabled(msg):
    """Toggle mock provider or spec supply switch in store_provider_mock and emit a change hint."""
    return await provider.set_enabled(msg.data)


@domain.handler("create_resource")
async def create_resource(msg):
    """Atomically verify quota and concurrency capacity, then persist an idempotent creation intent."""
    return await provider.create_resource(msg.data)


@domain.handler("acquire_access")
async def acquire_access(msg):
    """Issue and return an ephemeral execution environment access descriptor for a ready resource."""
    return await provider.acquire_access(msg.data)


@domain.handler("start_resource")
async def start_resource(msg):
    """Atomically verify quota and concurrency capacity, then persist a start intent for a reusable resource."""
    return await provider.start_resource(msg.data)


@domain.handler("stop_resource")
async def stop_resource(msg):
    """Persist and accept an idempotent stop intent for a reusable compute resource."""
    return await provider.stop_resource(msg.data)


@domain.handler("release_resource")
async def release_resource(msg):
    """Persist and accept an idempotent compute resource release and quota settlement intent."""
    return await provider.release_resource(msg.data)


@domain.handler("reconcile")
async def reconcile(msg):
    """Reconcile mock compute resource states and native quota into store_provider_mock."""
    return await provider.reconcile(msg.data)


@domain.on_observation
def _on_observation(payload):
    if isinstance(payload, dict) and payload.get("domain_id") == "web" and str(payload.get("status", "")).lower() == "active":
        provider._spawn(provider.register_settings_with_ui())


async def _on_start():
    await provider.bootstrap()
    # Defer outbound registration & observer subscription until after on_start returns
    async def _post_start():
        try:
            await domain.subscribe_observer()
        except Exception:  # noqa: BLE001
            pass
        await provider.register_settings_with_ui()

    provider._spawn(_post_start())


async def _on_close():
    for task in list(provider._bg_tasks):
        task.cancel()


if __name__ == "__main__":
    asyncio.run(domain.run_async(on_start=_on_start, on_close=_on_close))
