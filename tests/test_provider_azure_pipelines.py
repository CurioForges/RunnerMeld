"""Unit tests for provider_azure_pipelines (Windows / macOS / Linux) quota and run lifecycle."""

from __future__ import annotations

import sys
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import AsyncMock, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from provider_azure_pipelines.domain import AzurePipelinesComputeProvider  # noqa: E402
from provider_azure_pipelines.client import AzurePipelinesApiError  # noqa: E402
from atelier_sdk import DomainExecutionFailed  # noqa: E402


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


class FakeAzureClient:
    def __init__(self, api_base: str, organization: str, api_token: str) -> None:
        self.calls: list[tuple] = []

    async def list_pipelines(self, project: str):
        return [{"id": 7, "name": "runner-bridge"}]

    async def list_builds(self, project: str, *, min_time=None):
        now = datetime.now(timezone.utc)
        start = datetime(now.year, now.month, 1, 2, 0, 0, tzinfo=timezone.utc).isoformat().replace("+00:00", "Z")
        end = datetime(now.year, now.month, 1, 2, 30, 0, tzinfo=timezone.utc).isoformat().replace("+00:00", "Z")
        return [{"id": 101, "startTime": start, "finishTime": end}]

    async def run_pipeline(self, project, pipeline_id, *, branch="main", template_parameters=None, variables=None):
        self.calls.append(("run_pipeline", project, pipeline_id, template_parameters, variables))
        return {"id": 202, "state": "inProgress", "_links": {"web": {"href": "https://dev.azure.com/curio/runner/_build/results?buildId=202"}}}

    async def get_run(self, project, pipeline_id, run_id):
        return {"id": run_id, "state": "inProgress"}

    async def cancel_build(self, project, build_id):
        self.calls.append(("cancel_build", project, build_id))
        return {"id": build_id, "status": "cancelling"}


class ProviderAzurePipelinesTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.sdk = FakeSdk()
        self.clients: list[FakeAzureClient] = []

        def factory(api_base, org, api_token):
            c = FakeAzureClient(api_base, org, api_token)
            self.clients.append(c)
            return c

        self.provider = AzurePipelinesComputeProvider(self.sdk, client_factory=factory)
        await self.provider.bootstrap()

    async def test_quota_recovers_without_external_refresh_after_network_failure(self):
        await self.provider.set_config({
            "values": {"organization": "curioforge", "project": "runner", "api_token": "test-token"},
        })
        network_error = AzurePipelinesApiError("TLS EOF", retryable=True)
        reads = AsyncMock(side_effect=[network_error, network_error, []])
        with patch.object(FakeAzureClient, "list_builds", reads), patch(
            "provider_azure_pipelines.domain.asyncio.sleep", new_callable=AsyncMock
        ) as sleep:
            with self.assertRaises(DomainExecutionFailed):
                await self.provider.reconcile({"quota_only": True})
            recovery = self.provider._quota_recovery
            self.assertEqual(self.sdk.store["current"]["data"]["status"], "unknown")
            self.assertFalse(self.sdk.store["spec:linux-x64"]["data"]["allocatable"])
            await recovery
        self.assertEqual(reads.await_count, 3)
        self.assertEqual([call.args[0] for call in sleep.await_args_list], [5, 10])
        self.assertEqual(self.sdk.store["current"]["data"]["status"], "authoritative")
        self.assertTrue(self.sdk.store["spec:linux-x64"]["data"]["allocatable"])

    async def test_multi_os_quota_and_run_lifecycle(self):
        await self.provider.set_config(
            {
                "operation_id": "op-azp-1",
                "values": {"organization": "curioforge", "project": "runner", "api_token": "azp_pat_7788"},
            }
        )
        self.assertEqual(self.sdk.store["global"]["data"]["pipeline_id"], "7")
        dim = self.sdk.store["current"]["data"]["dimensions"][0]
        self.assertEqual(dim["name"], "azure_hosted_minutes")
        self.assertEqual(dim["used"], 30.0)
        self.assertEqual(dim["remaining"], 1770.0)
        self.assertTrue(self.sdk.store["spec:windows-x64"]["data"]["allocatable"])
        self.assertTrue(self.sdk.store["spec:macos-arm64"]["data"]["allocatable"])

        created = await self.provider.create_resource(
            {"operation_id": "op-azp-cr1", "client_ref": "alloc-azp-1", "spec_id": "windows-x64"}
        )
        res_id = created["resource_id"]
        self.assertEqual(created["state"], "ready")
        acc = await self.provider.acquire_access({"resource_id": res_id})
        self.assertEqual(acc["access"]["run_id"], "202")

        rel = await self.provider.release_resource({"operation_id": "op-azp-rel1", "resource_id": res_id})
        self.assertEqual(rel["state"], "released")
        self.assertTrue(any(c[0] == "cancel_build" for client in self.clients for c in client.calls))


    async def test_shared_concurrency_pool_and_uncertain_release_holds_capacity(self):
        from provider_azure_pipelines.client import AzurePipelinesApiError
        from provider_azure_pipelines.domain import DomainExecutionFailed

        await self.provider.set_config(
            {
                "operation_id": "op-azp-pool-cfg",
                "values": {"organization": "curioforge", "project": "runner", "api_token": "azp_pat_7788"},
            }
        )
        # 1. Allocate linux-x64 -> occupies shared pool 1/1
        first = await self.provider.create_resource(
            {"operation_id": "op-azp-p1", "client_ref": "alloc-p1", "spec_id": "linux-x64"}
        )
        res_id = first["resource_id"]
        pools = self.sdk.store["state"]["data"].get("shared_pools") or []
        self.assertEqual(len(pools), 1)
        self.assertEqual(pools[0]["limit"], 1)
        self.assertEqual(pools[0]["active"], 1)

        # 2. Concurrent windows-x64 must be rejected by shared pool atomically
        with self.assertRaises(DomainExecutionFailed) as ctx:
            await self.provider.create_resource(
                {"operation_id": "op-azp-p2", "client_ref": "alloc-p2", "spec_id": "windows-x64"}
            )
        self.assertEqual(ctx.exception.payload["error"]["code"], "capacity_unavailable")
        self.assertEqual(ctx.exception.payload["error"]["details"]["pool_id"], "azure-hosted-free")

        # 3. Retryable release failure -> resource becomes `uncertain` and STILL holds shared capacity
        orig_factory = self.provider._client_factory

        def failing_factory(api_base, org, api_token):
            c = orig_factory(api_base, org, api_token)

            async def fail_cancel(project, build_id):
                raise AzurePipelinesApiError("503 service unavailable", status_code=503, retryable=True)

            c.cancel_build = fail_cancel
            return c

        self.provider._client_factory = failing_factory
        rel_unc = await self.provider.release_resource({"operation_id": "op-azp-rel-fail", "resource_id": res_id})
        self.assertEqual(rel_unc["state"], "uncertain")
        with self.assertRaises(DomainExecutionFailed) as ctx2:
            await self.provider.create_resource(
                {"operation_id": "op-azp-p3", "client_ref": "alloc-p3", "spec_id": "macos-arm64"}
            )
        self.assertEqual(ctx2.exception.payload["error"]["code"], "capacity_unavailable")

        # 4. Once cancel succeeds, capacity is returned and macos-arm64 allocates cleanly
        self.provider._client_factory = orig_factory
        rel_ok = await self.provider.release_resource({"operation_id": "op-azp-rel-fail", "resource_id": res_id})
        self.assertEqual(rel_ok["state"], "released")
        self.assertIsNone(self.sdk.store[f"res:{res_id}"]["data"]["last_error"])
        second = await self.provider.create_resource(
            {"operation_id": "op-azp-p4", "client_ref": "alloc-p4", "spec_id": "macos-arm64"}
        )
        self.assertEqual(second["state"], "ready")


if __name__ == "__main__":
    unittest.main()
