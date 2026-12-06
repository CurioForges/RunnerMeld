"""Unit tests for provider_circleci (Linux x64 / ARM64 / Windows x64) credits and pipeline lifecycle."""

from __future__ import annotations

import sys
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from atelier_sdk import DomainExecutionFailed  # noqa: E402
from provider_circleci.client import CircleCiApiError  # noqa: E402
from provider_circleci.domain import CircleCiComputeProvider  # noqa: E402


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


class FakeCircleCiClient:
    def __init__(self, api_base: str, api_token: str) -> None:
        self.api_base = api_base
        self.api_token = api_token
        self.calls: list[tuple] = []

    async def list_collaborations(self):
        self.calls.append(("list_collaborations",))
        return [{"slug": "gh/CurioForges", "name": "CurioForges", "vcs_type": "github"}]

    async def get_org_summary(self, org_slug: str, *, window: str = "last-30-days"):
        self.calls.append(("get_org_summary", org_slug))
        return {"org_data": {"metrics": {"total_credits_used": 1250}}}

    async def trigger_pipeline(self, project_slug: str, *, branch: str = "main", parameters=None):
        self.calls.append(("trigger_pipeline", project_slug, branch, parameters))
        return {"id": "pipe-uuid-001", "state": "pending"}

    async def list_pipeline_workflows(self, pipeline_id: str):
        return [{"id": "wf-uuid-001", "status": "running"}]

    async def cancel_workflow(self, workflow_id: str):
        self.calls.append(("cancel_workflow", workflow_id))
        return {"message": "Accepted."}


class ProviderCircleCiTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.sdk = FakeSdk()
        self.clients: list[FakeCircleCiClient] = []

        def factory(api_base: str, api_token: str) -> FakeCircleCiClient:
            c = FakeCircleCiClient(api_base, api_token)
            self.clients.append(c)
            return c

        self.provider = CircleCiComputeProvider(self.sdk, client_factory=factory)
        await self.provider.bootstrap()

    async def test_auto_discovers_org_and_reconciles_credits(self):
        await self.provider.set_config(
            {
                "operation_id": "op-cci-cfg-1",
                "values": {
                    "project_slug": "gh/CurioForges/runner",
                    "api_token": "CCIPAT_secret5678",
                },
            }
        )
        self.assertEqual(self.sdk.store["global"]["data"]["org_slug"], "gh/CurioForges")
        dim = self.sdk.store["current"]["data"]["dimensions"][0]
        self.assertEqual(dim["name"], "circleci_credits")
        self.assertEqual(dim["limit"], 30000.0)
        self.assertEqual(dim["used"], 1250.0)
        self.assertEqual(dim["remaining"], 28750.0)
        self.assertEqual(dim["spec_ids"], ["linux-arm64", "linux-x64", "windows-x64"])
        self.assertTrue(self.sdk.store["spec:linux-arm64"]["data"]["allocatable"])
        self.assertTrue(self.sdk.store["spec:windows-x64"]["data"]["allocatable"])

    async def test_trigger_and_cancel_workflow(self):
        await self.provider.set_config(
            {
                "operation_id": "op-cci-init",
                "values": {
                    "project_slug": "gh/CurioForges/runner",
                    "api_token": "CCIPAT_live1234",
                },
            }
        )
        created = await self.provider.create_resource(
            {
                "operation_id": "op-cci-cr1", "client_ref": "alloc-cci-1", "spec_id": "linux-arm64",
                "startup_script": "#!/usr/bin/env bash\n" + "printf '%s\\n' 验证\n" * 400,
            }
        )
        import base64

        parameters = next(c[-1] for client in self.clients for c in client.calls if c[0] == "trigger_pipeline")
        parts = [parameters[key] for key in sorted(parameters) if key.startswith("rm_bootstrap_")]
        self.assertGreater(len(parts), 1)
        self.assertTrue(all(len(part) <= 500 for part in parts))
        self.assertEqual(
            base64.b64decode("".join(parts)).decode("utf-8"),
            "#!/usr/bin/env bash\n" + "printf '%s\\n' 验证\n" * 400,
        )
        res_id = created["resource_id"]
        self.assertEqual(created["provider_instance_ref"], "pipe-uuid-001")
        self.sdk.store[f"res:{res_id}"]["data"]["workflow_id"] = "wf-uuid-001"
        self.sdk.store[f"res:{res_id}"]["data"]["state"] = "ready"

        acc = await self.provider.acquire_access({"resource_id": res_id})
        self.assertEqual(acc["access"]["workflow_id"], "wf-uuid-001")

        release = {"operation_id": "op-cci-rel1", "resource_id": res_id}
        with patch.object(FakeCircleCiClient, "cancel_workflow", side_effect=CircleCiApiError("HTTP 503", retryable=True)):
            with self.assertRaises(DomainExecutionFailed):
                await self.provider.release_resource(release)
        self.assertEqual(self.sdk.store[f"res:{res_id}"]["data"]["state"], "releasing")
        self.assertNotIn("op:op-cci-rel1", self.sdk.store)

        del self.sdk.store[f"res:{res_id}"]["data"]["workflow_id"]
        rel = await self.provider.release_resource(release)
        self.assertEqual(rel["state"], "released")
        self.assertTrue(any(c[0] == "cancel_workflow" for client in self.clients for c in client.calls))

        with self.assertRaises(DomainExecutionFailed) as ctx:
            await self.provider.stop_resource({"operation_id": "op-s", "resource_id": res_id})
        self.assertEqual(ctx.exception.payload["error"]["code"], "invalid_request")


if __name__ == "__main__":
    unittest.main()
