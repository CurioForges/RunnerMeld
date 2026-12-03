"""Unit tests for provider_mock atomic admission, resource lifecycle, and settings validation."""

from __future__ import annotations

import asyncio
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from atelier_sdk import DomainExecutionFailed  # noqa: E402
from provider_mock.domain import MockComputeProvider  # noqa: E402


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


class ProviderMockTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.sdk = FakeSdk()
        self.provider = MockComputeProvider(self.sdk)
        await self.provider.bootstrap()
        # Speed up simulated boot for tests
        await self.provider.set_config({"operation_id": "op-fast", "values": {"boot_delay_ms": 50}})

    async def test_capacity_invariant_and_atomic_concurrency_ceiling(self):
        # linux-arm64 has target capacity = 2
        r1 = await self.provider.create_resource(
            {"operation_id": "op-c1", "client_ref": "alloc-1", "spec_id": "linux-arm64"}
        )
        r2 = await self.provider.create_resource(
            {"operation_id": "op-c2", "client_ref": "alloc-2", "spec_id": "linux-arm64"}
        )
        # spec.capacity must remain 2 (target ceiling), while active_count becomes 2
        spec = self.provider.specs["linux-arm64"]
        self.assertEqual(spec["capacity"], 2)
        self.assertEqual(spec["active_count"], 2)

        # Idempotent retry with same operation_id or active client_ref succeeds without consuming extra slot
        r1_dup = await self.provider.create_resource(
            {"operation_id": "op-c1", "client_ref": "alloc-1", "spec_id": "linux-arm64"}
        )
        self.assertEqual(r1["resource_id"], r1_dup["resource_id"])

        # Third distinct allocation must be atomically rejected with capacity_unavailable
        with self.assertRaises(DomainExecutionFailed) as ctx:
            await self.provider.create_resource(
                {"operation_id": "op-c3", "client_ref": "alloc-3", "spec_id": "linux-arm64"}
            )
        self.assertEqual(ctx.exception.payload["error"]["code"], "capacity_unavailable")

        # Wait for boot, acquire access, stop reusable resource, and confirm active_count drops
        await asyncio.sleep(0.1)
        acc = await self.provider.acquire_access({"resource_id": r1["resource_id"]})
        self.assertEqual(acc["state"], "ready")
        self.assertIn("credential_ref", acc["access"])

        await self.provider.stop_resource({"operation_id": "op-s1", "resource_id": r1["resource_id"]})
        await asyncio.sleep(0.2)
        self.assertEqual(self.provider.resources[r1["resource_id"]]["state"], "stopped")
        self.assertEqual(self.provider.specs["linux-arm64"]["active_count"], 1)

        # Cleanup second resource
        await self.provider.release_resource({"operation_id": "op-rel2", "resource_id": r2["resource_id"]})
        await asyncio.sleep(0.2)
        self.assertEqual(self.provider.resources[r2["resource_id"]]["state"], "released")

    async def test_single_spec_quota_isolation_and_secret_redaction(self):
        # Raising windows_soft_remaining above current remaining (240) should block ONLY windows-x64
        await self.provider.set_config(
            {"operation_id": "op-win-soft", "values": {"windows_soft_remaining": 260, "windows_hard_remaining": 10}}
        )
        self.assertFalse(self.provider.specs["windows-x64"]["allocatable"])
        self.assertEqual(self.provider.specs["windows-x64"]["supply_stage"], "soft_limit")
        self.assertTrue(self.provider.specs["linux-x64"]["allocatable"])
        self.assertTrue(self.provider.specs["linux-arm64"]["allocatable"])

        # Direct secret entry stores in owning domain, redacts on read-back, and preserves on empty save
        res = await self.provider.set_config(
            {"operation_id": "op-set-sec", "values": {"api_token": "tok_provider_secret"}}
        )
        self.assertEqual(res["values"]["api_token"], "")
        self.assertTrue(res["values"]["api_token_configured"])
        self.assertEqual(res["values"]["api_token_hint"], "••••cret")
        self.assertEqual(self.provider.config["api_token"], "tok_provider_secret")

        await self.provider.set_config({"operation_id": "op-keep-sec", "values": {"api_token": ""}})
        self.assertEqual(self.provider.config["api_token"], "tok_provider_secret")

    async def test_ephemeral_spec_rejects_stop_resource(self):
        r = await self.provider.create_resource(
            {"operation_id": "op-eph-1", "client_ref": "alloc-e1", "spec_id": "linux-x64"}
        )
        with self.assertRaises(DomainExecutionFailed) as ctx:
            await self.provider.stop_resource({"operation_id": "op-stop-eph", "resource_id": r["resource_id"]})
        self.assertEqual(ctx.exception.payload["error"]["code"], "invalid_request")
        await self.provider.release_resource({"operation_id": "op-rel-eph", "resource_id": r["resource_id"]})
        await asyncio.sleep(0.2)


if __name__ == "__main__":
    unittest.main()
