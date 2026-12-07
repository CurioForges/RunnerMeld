"""Shared Provider settings handlers and domain lifecycle."""
from __future__ import annotations

import asyncio
from copy import deepcopy
from typing import Any

from atelier_sdk import DomainExecutionFailed

from .peer_link import create_provider_peer_link
from .store import ProviderStore, StorageReadError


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


class ProviderDomain:
    """Common in-process configuration and domain bootstrap for migrated Providers."""

    def __init__(self, sdk, provider_id, *, default_config, default_specs, settings_schema,
                 validate_config, apply_spec_updates, format_config, project):
        self.sdk = sdk
        self.store = ProviderStore(sdk, provider_id)
        self.peer_link = create_provider_peer_link(sdk, provider_id, settings_schema)
        self.default_config = default_config
        self.default_specs = default_specs
        self.settings_schema = settings_schema
        self.validate_config = validate_config
        self.apply_spec_updates = apply_spec_updates
        self.format_config = format_config
        self.project = project
        self.lock = asyncio.Lock()
        self._bg_tasks: set[asyncio.Task[Any]] = set()

    async def start_domain(self, *background) -> None:
        await self.bootstrap()
        for task in (*background, self.register_settings_with_ui):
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

    async def bootstrap(self) -> None:
        async with self.lock:
            config, has_cfg = await self.store.load_config(self.default_config)
            specs, _ = await self.store.load_specs(self.default_specs)
            resources = await self.store.load_resources()
            meta, quota = self.project(config, specs, resources)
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
                f"{self.store.provider_id} {category} updated",
                title="StateChanged",
                details={"category": category, "record_id": record_id},
            )
        except Exception:  # noqa: BLE001
            pass
        await self.peer_link.notify_peer(
            "cluster",
            "cluster.notify_provider_changed",
            "NotifyProviderChanged",
            {"provider_id": self.store.provider_id, "category": category, "record_id": record_id},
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

            removed_ids = self.apply_spec_updates(config, next_cfg, specs, resources, spec_updates)

            meta, quota = self.project(next_cfg, specs, resources)
            for sid in removed_ids:
                await self.sdk.storage_delete(record_id=f"spec:{sid}")
            await self.store.publish_supply(config=next_cfg, meta=meta, quota=quota, specs=specs)
            result = {
                "updated": True,
                "provider_status": meta["status"],
                "values": self.format_config(next_cfg, specs)["values"],
            }
            await self.store.record_op_dedup(op_id, "set_config", data, result)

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
            if spec_id is not None:
                sid = str(spec_id)
                if sid not in specs:
                    fail("not_found", f"未知算力规格 '{sid}'")
                specs[sid]["enabled"] = enabled
                write_cfg = None
            else:
                config["enabled"] = enabled
                write_cfg = config
            meta, quota = self.project(config, specs, resources)
            await self.store.publish_supply(config=write_cfg, meta=meta, quota=quota, specs=specs)
            result = {
                "provider_id": self.store.provider_id,
                "spec_id": spec_id,
                "enabled": enabled,
                "provider_status": meta["status"],
            }
            await self.store.record_op_dedup(op_id, "set_enabled", data, result)

        await self._notify_changed("spec", f"spec:{spec_id}" if spec_id else "state")
        return result
