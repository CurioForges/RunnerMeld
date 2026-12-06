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


def extract_rows_strict(res: Any, context: str, *, require_complete: bool = False) -> list[dict[str, Any]]:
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
        if res.get("truncated") is True or res.get("has_more") is True:
            raise StorageReadError(f"{context}: 存储查询响应被截断，拒绝按不完整快照决策")
        total = res.get("total")
        if isinstance(total, int) and len(arr) < total:
            raise StorageReadError(
                f"{context}: 存储查询仅返回 {len(arr)}/{total} 条记录，拒绝按不完整快照决策"
            )

    rows: list[dict[str, Any]] = []
    for idx, item in enumerate(arr):
        if not isinstance(item, dict):
            raise StorageReadError(f"{context}: 第 {idx} 条记录不是 JSON 对象")
        if "data" in item:
            data = item["data"]
            if not isinstance(data, dict):
                raise StorageReadError(f"{context}: 第 {idx} 条记录的 data 字段不是 JSON 对象")
            rows.append(dict(data))
        else:
            rows.append(dict(item))
    return rows


class ProviderStore:
    """Direct `store_provider_*` SSOT accessor (zero resident business state)."""

    def __init__(self, sdk_domain: Any, provider_id: str) -> None:
        self.sdk = sdk_domain
        self.provider_id = provider_id

    async def load_config(self, default_fn: Callable[[], dict[str, Any]]) -> tuple[dict[str, Any], bool]:
        res = await self.sdk.storage_query(record_id="global")
        rows = extract_rows_strict(res, f"{self.provider_id}.load_config", require_complete=False)
        if rows:
            return {**default_fn(), **rows[0]}, True
        return default_fn(), False

    async def load_specs(
        self,
        default_fn: Callable[[], dict[str, dict[str, Any]]],
    ) -> tuple[dict[str, dict[str, Any]], bool]:
        res = await self.sdk.storage_query(category="spec")
        rows = extract_rows_strict(res, f"{self.provider_id}.load_specs", require_complete=True)
        if not rows:
            return default_fn(), False
        specs: dict[str, dict[str, Any]] = {}
        for idx, row in enumerate(rows):
            sid = row.get("spec_id")
            if not isinstance(sid, str) or not sid:
                raise StorageReadError(f"{self.provider_id}.load_specs: 第 {idx} 条规格缺少合法 spec_id")
            specs[sid] = row
        return specs, True

    async def load_quota(
        self,
        default_fn: Callable[[], dict[str, Any]],
    ) -> tuple[dict[str, Any], bool]:
        res = await self.sdk.storage_query(record_id="current")
        rows = extract_rows_strict(res, f"{self.provider_id}.load_quota", require_complete=False)
        if rows:
            return rows[0], True
        return default_fn(), False

    async def load_resource(self, resource_id: str) -> dict[str, Any] | None:
        res = await self.sdk.storage_query(record_id=f"res:{resource_id}")
        rows = extract_rows_strict(
            res,
            f"{self.provider_id}.load_resource({resource_id})",
            require_complete=False,
        )
        return rows[0] if rows else None

    async def load_resources(self) -> dict[str, dict[str, Any]]:
        res = await self.sdk.storage_query(category="resource")
        rows = extract_rows_strict(res, f"{self.provider_id}.load_resources", require_complete=True)
        out: dict[str, dict[str, Any]] = {}
        for idx, row in enumerate(rows):
            rid = row.get("resource_id")
            if not isinstance(rid, str) or not rid:
                raise StorageReadError(f"{self.provider_id}.load_resources: 第 {idx} 条资源缺少合法 resource_id")
            out[rid] = row
        return out

    async def lookup_op_dedup(
        self,
        op_id: str,
        action: str,
        payload: dict[str, Any],
    ) -> tuple[str, dict[str, Any] | None]:
        """Return `(status, cached_result)` where status is `'miss' | 'hit' | 'conflict'`."""
        if not op_id:
            return "miss", None
        res = await self.sdk.storage_query(record_id=f"op:{op_id}")
        rows = extract_rows_strict(res, f"{self.provider_id}.lookup_op_dedup({op_id})", require_complete=False)
        if not rows:
            return "miss", None
        row = rows[0]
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

    async def save_resource(self, resource: dict[str, Any]) -> None:
        rid = str(resource["resource_id"])
        await self.sdk.storage_insert(f"res:{rid}", "resource", resource, upsert=True)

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
