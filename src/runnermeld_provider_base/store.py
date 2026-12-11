"""Strict `store_provider_*` SSOT read/write helpers for RunnerMeld provider domains.

Eliminates resident mutable business replicas (`config`, `specs`, `quota`, `resources`,
`op_dedup`, `meta`) across provider domains (R09) and enforces strict authoritative read
boundaries that never mistake malformed or truncated storage responses for empty state (R14).
"""

from __future__ import annotations

import hashlib
import json
from typing import Any, Callable


class StorageReadError(RuntimeError):
    """Raised when an authoritative `storage_query` response is malformed or truncated."""


def fingerprint_payload(action: str, payload: dict[str, Any]) -> str:
    """Stable SHA-256 fingerprint for idempotent `operation_id` conflict detection."""
    clean = {k: v for k, v in payload.items() if k != "operation_id"}
    raw = json.dumps({"action": action, "payload": clean}, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def extract_rows_strict(res: Any, context: str, *, require_complete: bool = False, identity=None) -> list[dict[str, Any]]:
    """Strictly extract JSON object rows from a kernel `storage_query` response.

    Distinguishes a valid empty list `{"records": []}` from missing/non-array payloads,
    non-object rows, and truncated/paginated collections.
    """
    if not isinstance(res, dict):
        raise StorageReadError(f"{context}: 存储查询响应不是 JSON 对象")
    arr = None
    for key in ("records", "rows", "items"):
        if key in res:
            arr = res[key]
            break
    if not isinstance(arr, list):
        raise StorageReadError(f"{context}: 存储查询响应缺少记录数组")

    if require_complete:
        for flag in ("truncated", "has_more"):
            if flag in res and res[flag] is not False:
                raise StorageReadError(f"{context}: incomplete or invalid {flag}")
        for count in ("total", "count"):
            if count in res and (type(res[count]) is not int or res[count] != len(arr)):
                raise StorageReadError(f"{context}: length does not match {count}")

    rows: list[dict[str, Any]] = []
    for idx, item in enumerate(arr):
        if not isinstance(item, dict):
            raise StorageReadError(f"{context}: 第 {idx} 条记录不是 JSON 对象")
        data = item.get("data", item)
        if not isinstance(data, dict):
            raise StorageReadError(f"{context}: invalid record data at row {idx}")
        if identity is not None and "record_id" in item:
            expected = identity(data)
            if item["record_id"] != expected:
                raise StorageReadError(f"{context}: mismatched record_id at row {idx}")
        rows.append(dict(data))
    return rows


FULL_QUERY_LIMIT = (1 << 32) - 1
TERMINAL_RESOURCE_STATES = frozenset(("released", "stopped", "failed"))
RESOURCE_STATES = TERMINAL_RESOURCE_STATES | {
    "creating", "starting", "ready", "stopping", "releasing", "uncertain",
}


def validate_resource_state(row: dict[str, Any]) -> None:
    state = row.get("state")
    if not isinstance(state, str) or state not in RESOURCE_STATES:
        raise StorageReadError("Resource record has an unsupported state")


def indexed_rows(res, context, field, prefix):
    rows = extract_rows_strict(res, context, require_complete=True,
                               identity=lambda row: f"{prefix}:{row.get(field)}")
    result = {}
    for row in rows:
        key = row.get(field)
        if not isinstance(key, str) or not key or key != key.strip() or key in result:
            raise StorageReadError(f"{context}: invalid or duplicate {field}")
        result[key] = row
    return result


class ProviderStore:
    """Direct `store_provider_*` SSOT accessor (zero resident business state)."""

    def __init__(self, sdk_domain: Any, provider_id: str) -> None:
        self.sdk = sdk_domain
        self.provider_id = provider_id

    async def read_one(self, record_id: str) -> dict[str, Any] | None:
        res = await self.sdk.storage_query(record_id=record_id, limit=2)
        context = f"{self.provider_id}.{record_id}"
        rows = extract_rows_strict(res, context, require_complete=True,
                                   identity=lambda _: record_id)
        if len(rows) > 1:
            raise StorageReadError(f"{context}: duplicate singleton")
        return rows[0] if rows else None

    async def load_config(self, default_fn: Callable[[], dict[str, Any]]) -> tuple[dict[str, Any], bool]:
        row = await self.read_one("global")
        return ({**default_fn(), **row}, True) if row is not None else (default_fn(), False)

    async def load_specs(
        self,
        default_fn: Callable[[], dict[str, dict[str, Any]]],
    ) -> tuple[dict[str, dict[str, Any]], bool]:
        res = await self.sdk.storage_query(category="spec", limit=FULL_QUERY_LIMIT)
        specs = indexed_rows(res, f"{self.provider_id}.load_specs", "spec_id", "spec")
        return (specs, True) if specs else (default_fn(), False)

    async def load_quota(
        self,
        default_fn: Callable[[], dict[str, Any]],
    ) -> tuple[dict[str, Any], bool]:
        row = await self.read_one("current")
        return (row, True) if row is not None else (default_fn(), False)

    async def load_resource(self, resource_id: str) -> dict[str, Any] | None:
        row = await self.read_one(f"res:{resource_id}")
        if row is not None and row.get("resource_id") != resource_id:
            raise StorageReadError(f"{self.provider_id}: resource identity mismatch")
        return row

    async def load_resources(self) -> dict[str, dict[str, Any]]:
        res = await self.sdk.storage_query(category="resource", limit=FULL_QUERY_LIMIT)
        rows = indexed_rows(res, f"{self.provider_id}.load_resources", "resource_id", "res")
        for row in rows.values():
            validate_resource_state(row)
        return rows

    async def load_occupied_resources(self) -> dict[str, dict[str, Any]]:
        reply = await self.sdk.storage_query(category="resource", filter={"resource_occupied": True},
                                             limit=FULL_QUERY_LIMIT)
        return indexed_rows(reply, f"{self.provider_id}.load_occupied_resources", "resource_id", "res")

    async def lookup_op_dedup(
        self,
        op_id: str,
        action: str,
        payload: dict[str, Any],
    ) -> tuple[str, dict[str, Any] | None]:
        """Return `(status, cached_result)` where status is `'miss' | 'hit' | 'conflict'`."""
        if not op_id:
            return "miss", None
        row = await self.read_one(f"op:{op_id}")
        if row is None:
            return "miss", None
        if row.get("operation_id", op_id) != op_id:
            raise StorageReadError(f"{self.provider_id}: operation identity mismatch")
        fp = fingerprint_payload(action, payload)
        stored_action = row.get("action")
        stored_fp = row.get("fingerprint")
        if (stored_action and stored_action != action) or (stored_fp and stored_fp != fp):
            return "conflict", None
        result = row.get("result")
        if isinstance(result, dict):
            return "hit", result
        return "conflict", None

    async def record_op_dedup(
        self,
        op_id: str,
        action: str,
        payload: dict[str, Any],
        result: dict[str, Any],
    ) -> None:
        if not op_id:
            return
        await self.sdk.storage_insert(
            f"op:{op_id}",
            "op_dedup",
            {
                "operation_id": op_id,
                "action": action,
                "fingerprint": fingerprint_payload(action, payload),
                "result": result,
            },
            upsert=True,
        )

    async def prepare_occupied_filter(self, resources: dict[str, dict[str, Any]]) -> None:
        # Bootstrap has already audited all identities and states. Backfill
        # only active rows (or repair a stale true flag from an older writer).
        # Closed history with no flag is already excluded.
        for row in resources.values():
            occupied = row["state"] not in TERMINAL_RESOURCE_STATES
            if (row.get("resource_occupied") is True) != occupied:
                await self.save_resource(row)

    async def save_resource(self, resource: dict[str, Any]) -> None:
        validate_resource_state(resource)
        rid = resource.get("resource_id")
        if not isinstance(rid, str) or not rid or rid != rid.strip():
            raise StorageReadError("Resource record has an invalid identity")
        await self.sdk.storage_insert(f"res:{rid}", "resource", {
            **resource, "resource_occupied": resource["state"] not in TERMINAL_RESOURCE_STATES,
        }, upsert=True)

    async def publish_supply(
        self,
        *,
        config: dict[str, Any] | None,
        meta: dict[str, Any],
        quota: dict[str, Any],
        specs: dict[str, dict[str, Any]],
        changed_resources: list[dict[str, Any]] | None = None,
    ) -> None:
        """Persist supply-related records in strict publication order:
        1. Changed resources (if any)
        2. Config (only when mutated or bootstrapped)
        3. Quota snapshot (`current`)
        4. Spec records (`spec:{sid}`)
        5. Provider metadata (`state`) LAST — so a partial write never publishes
           an inconsistent `state` record ahead of its backing specs/resources.
        """
        for resource in changed_resources or ():
            await self.save_resource(resource)
        if config is not None:
            await self.sdk.storage_insert("global", "config", config, upsert=True)
        await self.sdk.storage_insert("current", "quota", quota, upsert=True)
        for sid, spec in specs.items():
            await self.sdk.storage_insert(f"spec:{sid}", "spec", spec, upsert=True)
        await self.sdk.storage_insert("state", "provider_meta", meta, upsert=True)
