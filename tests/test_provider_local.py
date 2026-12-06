"""Unit tests for provider_local (self-hosted/LAN) slot allocation and host auto-detection."""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from atelier_sdk import DomainExecutionFailed  # noqa: E402
from provider_local.domain import LocalComputeProvider  # noqa: E402


class FakeLogger:
    def info(self, *args, **kwargs):
        pass

    def warn(self, *args, **kwargs):
        pass

    def error(self, *args, **kwargs):
        pass


class FakeSdk:
    def __init__(self) -> None:
        self.logger = FakeLogger()
        self.store: dict[str, dict] = {}
        self.notifications: list[dict] = []

    async def storage_insert(self, record_id, category, data, upsert=True):
        self.store[record_id] = {"record_id": record_id, "category": category, "data": data}
        return {"ok": True}

    async def storage_delete(self, record_id=None, category=None):
        if record_id is not None:
            self.store.pop(record_id, None)
        return {"ok": True}

    async def storage_query(self, domain=None, record_id=None, category=None, filter=None, limit=500):
        rows = list(self.store.values())
        if record_id is not None:
            rows = [r for r in rows if r["record_id"] == record_id]
        if category is not None:
            rows = [r for r in rows if r["category"] == category]
        return {"records": rows[:limit]}

    async def notify(self, level, message, title="", details=None):
        self.notifications.append({"level": level, "message": message, "title": title, "details": details or {}})
        return {"ok": True}

    async def request(self, target, message_type, params=None, data=None, timeout=None):
        return {"status": "completed", "data": {"registered": True}}


class ProviderLocalTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.sdk = FakeSdk()
        self.provider = LocalComputeProvider(self.sdk)
        await self.provider.bootstrap()

    async def test_auto_detects_local_host_and_enforces_slot_capacity(self):
        self.assertEqual(self.sdk.store["state"]["data"]["status"], "ready")
        specs = {k.removeprefix("spec:"): v["data"] for k, v in self.sdk.store.items() if k.startswith("spec:")}
        self.assertEqual(len(specs), 1)
        sid = next(iter(specs.keys()))
        self.assertEqual(specs[sid]["capacity"], 2)

        r1 = await self.provider.create_resource({"operation_id": "op-l1", "client_ref": "a1", "spec_id": sid})
        r2 = await self.provider.create_resource({"operation_id": "op-l2", "client_ref": "a2", "spec_id": sid})
        self.assertEqual(r1["state"], "ready")
        self.assertEqual(r2["state"], "ready")

        with self.assertRaises(DomainExecutionFailed) as ctx:
            await self.provider.create_resource({"operation_id": "op-l3", "client_ref": "a3", "spec_id": sid})
        self.assertEqual(ctx.exception.payload["error"]["code"], "capacity_unavailable")

        acc = await self.provider.acquire_access({"resource_id": r1["resource_id"]})
        self.assertEqual(acc["access"]["protocol"], "host")

        rel = await self.provider.release_resource({"operation_id": "op-rl1", "resource_id": r1["resource_id"]})
        self.assertEqual(rel["state"], "released")
        self.assertEqual(self.sdk.store[f"spec:{sid}"]["data"]["active_count"], 1)


if __name__ == "__main__":
    unittest.main()
