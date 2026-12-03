"""Unit tests for provider_getmac (Apple M4) Usage API quota and VM lifecycle."""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from provider_getmac.domain import GetMacComputeProvider  # noqa: E402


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


class FakeGetMacClient:
    def __init__(self, **kwargs) -> None:
        self.calls: list[tuple] = []

    async def get_usage(self):
        self.calls.append(("get_usage",))
        return {
            "project_id": "gm-proj-123",
            "instance_minutes_used": 12.5,
            "instance_minutes_limit": 100,
            "instance_count_used": 0,
            "instance_count_limit": 1,
            "period_end": "2027-01-01T00:00:00Z",
        }

    async def create_instance(self, project_id, *, image="macos-15", name=""):
        self.calls.append(("create_instance", project_id, image, name))
        return {"id": "gm-vm-777", "status": "running", "ssh_host": "m4.getmac.io", "ssh_port": 22, "ssh_user": "runner"}

    async def get_instance(self, instance_id, *, project_id=""):
        return {"id": instance_id, "status": "running"}

    async def delete_instance(self, instance_id, *, project_id=""):
        self.calls.append(("delete_instance", instance_id, project_id))
        return {}


class ProviderGetMacTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.sdk = FakeSdk()
        self.clients: list[FakeGetMacClient] = []

        def factory(**kwargs):
            c = FakeGetMacClient(**kwargs)
            self.clients.append(c)
            return c

        self.provider = GetMacComputeProvider(self.sdk, client_factory=factory)
        await self.provider.bootstrap()

    async def test_usage_api_quota_and_vm_lifecycle(self):
        res = await self.provider.set_config(
            {
                "operation_id": "op-gm-1",
                "values": {"usage_api_token": "gm_usage_1234", "cloud_api_key": "gm_cloud_5678"},
            }
        )
        self.assertEqual(res["values"]["usage_api_token"], "")
        self.assertTrue(res["values"]["usage_api_token_configured"])
        self.assertEqual(self.provider.config["project_id"], "gm-proj-123")

        dim = self.provider.quota["dimensions"][0]
        self.assertEqual(dim["name"], "getmac_m4_minutes")
        self.assertEqual(dim["limit"], 100.0)
        self.assertEqual(dim["used"], 12.5)
        self.assertEqual(dim["remaining"], 87.5)
        self.assertTrue(self.provider.specs["macos-arm64"]["allocatable"])

        created = await self.provider.create_resource(
            {"operation_id": "op-gm-cr1", "client_ref": "alloc-gm-1", "spec_id": "macos-arm64"}
        )
        res_id = created["resource_id"]
        self.assertEqual(created["state"], "ready")
        acc = await self.provider.acquire_access({"resource_id": res_id})
        self.assertEqual(acc["access"]["host"], "m4.getmac.io")

        rel = await self.provider.release_resource({"operation_id": "op-gm-rel1", "resource_id": res_id})
        self.assertEqual(rel["state"], "released")
        self.assertTrue(any(c[0] == "delete_instance" for client in self.clients for c in client.calls))


if __name__ == "__main__":
    unittest.main()
