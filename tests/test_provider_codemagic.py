"""Unit tests for provider_codemagic (Apple Silicon macOS M2) monthly quota and build lifecycle."""

from __future__ import annotations

import sys
import unittest
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from provider_codemagic.domain import CodemagicComputeProvider  # noqa: E402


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


class FakeCodemagicClient:
    def __init__(self, api_base: str, api_token: str) -> None:
        self.calls: list[tuple] = []

    async def list_apps(self):
        return [{"_id": "cm-app-001", "appName": "runner"}]

    async def list_builds(self, *, app_id=None):
        now = datetime.now(timezone.utc)
        start = datetime(now.year, now.month, 1, 1, 0, 0, tzinfo=timezone.utc).isoformat().replace("+00:00", "Z")
        end = datetime(now.year, now.month, 1, 1, 12, 0, tzinfo=timezone.utc).isoformat().replace("+00:00", "Z")
        return [{"_id": "b1", "startedAt": start, "finishedAt": end}]

    async def start_build(self, app_id, workflow_id, *, branch="main", environment=None):
        self.calls.append(("start_build", app_id, workflow_id, branch))
        return {"buildId": "cm-build-999"}

    async def get_build(self, build_id):
        return {"_id": build_id, "status": "building"}

    async def cancel_build(self, build_id):
        self.calls.append(("cancel_build", build_id))
        return {"status": "canceled"}


class ProviderCodemagicTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.sdk = FakeSdk()
        self.clients: list[FakeCodemagicClient] = []

        def factory(api_base, api_token):
            c = FakeCodemagicClient(api_base, api_token)
            self.clients.append(c)
            return c

        self.provider = CodemagicComputeProvider(self.sdk, client_factory=factory)
        await self.provider.bootstrap()

    async def test_m2_quota_and_build_lifecycle(self):
        await self.provider.set_config({"operation_id": "op-cm-1", "values": {"api_token": "cm_tok_5566"}})
        self.assertEqual(self.provider.config["app_id"], "cm-app-001")
        dim = self.provider.quota["dimensions"][0]
        self.assertEqual(dim["name"], "codemagic_m2_minutes")
        self.assertEqual(dim["used"], 12.0)
        self.assertEqual(dim["remaining"], 488.0)
        self.assertTrue(self.provider.specs["macos-arm64"]["allocatable"])

        created = await self.provider.create_resource(
            {"operation_id": "op-cm-cr1", "client_ref": "alloc-cm-1", "spec_id": "macos-arm64"}
        )
        res_id = created["resource_id"]
        self.provider.resources[res_id]["state"] = "ready"
        acc = await self.provider.acquire_access({"resource_id": res_id})
        self.assertEqual(acc["access"]["build_id"], "cm-build-999")

        rel = await self.provider.release_resource({"operation_id": "op-cm-rel1", "resource_id": res_id})
        self.assertEqual(rel["state"], "released")
        self.assertTrue(any(c[0] == "cancel_build" for client in self.clients for c in client.calls))


if __name__ == "__main__":
    unittest.main()
