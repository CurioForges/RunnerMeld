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
from provider_azure_pipelines.client import AzurePipelinesApiError, AzurePipelinesClient  # noqa: E402
from provider_azure_pipelines.state import build_quota_from_builds, default_config  # noqa: E402
from atelier_sdk import DomainExecutionFailed  # noqa: E402
from runnermeld_provider_base.domain import ProviderDomain  # noqa: E402
from runnermeld_provider_base.publication import SupplyFacts  # noqa: E402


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

        self.build_status = "inProgress"
        self.build_result = None
        self.observed_build_id = 202
        self.build_definition = 7

        def factory(api_base, org, api_token):
            c = FakeAzureClient(api_base, org, api_token)
            self.clients.append(c)

            async def read_build(project, build_id):
                c.calls.append(("get_build", project, build_id))
                return {"id": self.observed_build_id, "definition": {"id": self.build_definition},
                        "status": self.build_status, "result": self.build_result}

            c.get_build = read_build
            return c

        self.provider = AzurePipelinesComputeProvider(self.sdk, client_factory=factory)
        await self.provider.bootstrap()


    async def configure(self):
        await self.provider.set_config({"values": {
            "organization": "curioforge", "project": "runner", "pipeline_id": "7", "api_token": "test-token",
        }})

    def seed_legacy(self):
        self.sdk.store["res:legacy"] = {"record_id": "res:legacy", "category": "resource", "data": {
            "provider_id": "provider_azure_pipelines", "resource_id": "legacy", "spec_id": "linux-x64",
            "provider_instance_ref": "202", "state": "ready", "client_ref": "prior",
            "azure_build_scope": ["https://dev.azure.com", "curioforge", "runner", "7"],
        }}

    async def test_shared_domain_replaces_legacy_create_and_blocks_managed(self):
        self.assertIsInstance(self.provider, ProviderDomain)
        self.assertIs(type(self.provider).create_resource, ProviderDomain.create_resource)
        cfg = {"operation_id": "create", "client_ref": "lab", "spec_id": "linux-x64"}
        await self.configure()
        for version in ({}, {"runner_contract": 1}):
            with self.assertRaises(DomainExecutionFailed) as err:
                await self.provider.create_resource({**cfg, **version})
            self.assertEqual(err.exception.payload["error"]["code"], "not_supported")
        await self.provider.set_config({"values": {"quota_policy": "estimated_allowed"}})
        spec = self.sdk.store["spec:linux-x64"]["data"]
        self.assertFalse(spec["allocatable"])
        self.assertNotIn("runner_lifecycle_version", spec["capabilities"])
        self.assertFalse(any(k.startswith("res:") for k in self.sdk.store))
        self.assertFalse(any(call[0] == "run_pipeline" for c in self.clients for call in c.calls))

    async def test_shared_reservation_and_release_do_not_provision_when_not_started(self):
        await self.configure()
        base_request = {"client_ref": "lab", "spec_id": "linux-x64", "runner_contract": 1}
        # Inject hypothetical verified supply only into this test. The actual
        # Azure adapter keeps it disabled until its host control has evidence.
        def fixture_projection(config, specs, resources):
            specs["linux-x64"]["capabilities"]["runner_lifecycle_version"] = 1
            return SupplyFacts({"status": "authoritative", "dimensions": [], "observed_at": "fixture"},
                               stages={"linux-x64": ("healthy", None)}).project(
                config, specs, resources, "provider_azure_pipelines")
        with patch.object(self.provider, "project", side_effect=fixture_projection):
            req = {**base_request, "operation_id": "create"}
            created = await self.provider.create_resource(req)
            retry = await self.provider.create_resource(req)
            self.assertEqual(retry["resource_id"], created["resource_id"])
            self.assertEqual(created["runner_runtime"]["phase"], "reserved")
            result = await self.provider.release_resource({
                **base_request, "operation_id": "release", "resource_id": created["resource_id"],
            })
        self.assertEqual(result["state"], "released")
        self.assertEqual(result["runner_runtime"]["phase"], "never_started")
        self.assertFalse(any(call[0] in {"run_pipeline", "cancel_build"}
                             for c in self.clients for call in c.calls))

    async def test_managed_handlers_drive_one_azure_host_and_confirm_release(self):
        from provider_azure_pipelines.control import read, sign

        await self.configure()
        revision = "a" * 40
        adapter = self.provider.managed.adapter
        adapter.revision = revision
        client = self.provider._client_factory("https://dev.azure.com", "curioforge", "test-token")
        self.provider._client_factory = lambda *_: client
        build_state = {"status": "notStarted", "result": None}
        fields = {}

        async def queue(project, pipeline, *, branch, revision, template_parameters, variables):
            fields.update(run_id=202, resource_id=template_parameters["rmResourceId"],
                          operation_id=template_parameters["rmOperationId"])
            self.assertEqual(set(template_parameters), {"rmResourceId", "rmOperationId", "rmTarget"})
            self.assertTrue(all(row["isSecret"] is True for row in variables.values()))
            self.assertEqual(variables["RM_REGISTER_TOKEN"]["value"], "fixture-registration")
            self.assertEqual(branch, "refs/heads/main")
            self.assertEqual(revision, "a" * 40)
            fields["key"] = bytes.fromhex(variables["RM_CONTROL_KEY"]["value"])
            return {"id": 202}

        async def write(project, run, wire):
            self.assertEqual((project, run), ("runner", 202))
            bound = {k: fields[k] for k in ("run_id", "resource_id", "operation_id")}
            key = fields["key"]
            sequence, action, _ = read(wire, key, **bound, lane="command")
            fields["command"] = wire
            state, identity = {"register": ("registered", 17), "prepare": ("prepared", None),
                               "launch": ("running", None), "graceful": ("exited", None)}[action]
            fields["fact"] = sign(key, **bound, lane="fact", sequence=sequence,
                                  action=state, registration_id=identity)

        client.run_pipeline = AsyncMock(side_effect=queue)
        client.put_host_command = AsyncMock(side_effect=write)
        client.get_control_property = AsyncMock(side_effect=lambda _p, _r, lane: fields.get(lane))
        client.get_build = AsyncMock(side_effect=lambda _p, _r: {
            "id": 202, "definition": {"id": 7}, "sourceBranch": "refs/heads/main",
            "sourceVersion": revision, **build_state,
        })
        adapter.lookup_runner = AsyncMock(return_value={"busy": False, "status": "offline"})
        adapter.delete_runner = AsyncMock()

        def fixture_projection(config, specs, resources):
            specs["linux-x64"]["capabilities"]["runner_lifecycle_version"] = 1
            return SupplyFacts({"status": "authoritative", "dimensions": [], "observed_at": "fixture"},
                               stages={"linux-x64": ("healthy", None)}).project(
                config, specs, resources, "provider_azure_pipelines")
        request = {"client_ref": "lab", "spec_id": "linux-x64", "runner_contract": 1}
        with patch.object(self.provider, "project", side_effect=fixture_projection):
            reservation = await self.provider.create_resource({**request, "operation_id": "reserve"})
            client.run_pipeline.assert_not_called()
            request.update(resource_id=reservation["resource_id"])
            start = {**request, "operation_id": "start-1",
                     "runner": {"url": "https://git.example.test", "labels": ["linux-x64"],
                                "name": "fixture", "mode": "ephemeral"},
                     "registration_token": "fixture-registration", "admin_api_token": "fixture-admin"}
            await self.provider.start_resource(start)
            # Reconcile advances the original start, not a new Azure Run.
            build_state["status"] = "inProgress"
            await self.provider.reconcile({})
            await self.provider.reconcile({})
            ready = await self.provider.start_resource(start)
            self.assertEqual(ready["runner_runtime"]["phase"], "running")
            await self.provider.stop_resource({**request, "operation_id": "stop-1", "mode": "graceful"})
            release = {**request, "operation_id": "release-1", "admin_api_token": "fixture-admin"}
            first = await self.provider.release_resource(release)
            self.assertEqual(first["runner_runtime"]["phase"], "exited")
            self.assertNotEqual(first["state"], "released")
            adapter.delete_runner.assert_not_called()
            build_state.update(status="completed", result="canceled")
            final = await self.provider.release_resource(release)
            self.assertEqual(final["state"], "released")
            self.assertEqual(final["runner_runtime"]["cleanup"], "complete")
        client.run_pipeline.assert_awaited_once()
        adapter.delete_runner.assert_awaited_once()
        self.assertNotIn("fixture-registration", repr(self.sdk.store))
        self.assertNotIn("fixture-admin", repr(self.sdk.store))
        self.assertIn(("cancel_build", "runner", 202), client.calls)

    async def test_common_refresh_replaces_old_quota_and_recovers_read_errors(self):
        await self.configure()
        self.sdk.store["current"]["data"]["status"] = "authoritative"
        error = AzurePipelinesApiError("transport error", retryable=True)
        with patch.object(FakeAzureClient, "list_builds", AsyncMock(side_effect=[error, []])):
            await self.provider.reconcile({})
            self.assertEqual(self.sdk.store["current"]["data"]["status"], "unknown")
            await self.provider.reconcile({})
        quota = self.sdk.store["current"]["data"]
        self.assertEqual(quota["status"], "estimated")
        self.assertEqual(quota["organization_quota_status"], "unknown")
        self.assertIsNone(quota["sample_complete"])
        self.assertFalse(self.sdk.store["spec:linux-x64"]["data"]["allocatable"])
        self.assertEqual(self.sdk.store["state"]["data"]["shared_pools"], [])

    async def test_legacy_release_holds_capacity_until_exact_terminal_observation(self):
        await self.configure()
        self.seed_legacy()
        request = {"operation_id": "release-old", "resource_id": "legacy"}
        first = await self.provider.release_resource(request)
        self.assertEqual(first["state"], "releasing")
        self.assertEqual(self.sdk.store["spec:linux-x64"]["data"]["active_count"], 1)
        restarted = AzurePipelinesComputeProvider(self.sdk, client_factory=self.provider._client_factory)
        # A still-running read after lost response does not duplicate PATCH.
        self.assertEqual((await restarted.release_resource(request))["state"], "uncertain")
        self.assertEqual(sum(call[0] == "cancel_build" for c in self.clients for call in c.calls), 1)
        self.build_status, self.build_result, self.build_definition = "completed", "canceled", 8
        self.assertEqual((await restarted.release_resource(request))["state"], "uncertain")
        self.build_definition = 7
        self.assertEqual((await restarted.release_resource(request))["state"], "released")
        self.assertEqual(self.sdk.store["spec:linux-x64"]["data"]["active_count"], 0)
        self.assertEqual(sum(call[0] == "cancel_build" for c in self.clients for call in c.calls), 1)

    async def test_legacy_row_without_original_scope_does_not_cancel(self):
        await self.configure()
        self.seed_legacy()
        self.sdk.store["res:legacy"]["data"].pop("azure_build_scope")
        with self.assertRaises(DomainExecutionFailed) as err:
            await self.provider.release_resource({"operation_id": "legacy", "resource_id": "legacy"})
        self.assertEqual(err.exception.payload["error"]["code"], "conflict")
        self.assertEqual(self.sdk.store["res:legacy"]["data"]["state"], "ready")
        self.assertFalse(any(call[0] in {"get_build", "cancel_build"} for c in self.clients for call in c.calls))

    async def test_occupied_legacy_row_prevents_repointing(self):
        await self.configure()
        self.seed_legacy()
        with self.assertRaises(DomainExecutionFailed):
            await self.provider.set_config({"values": {"project": "different"}})
        self.assertEqual(self.sdk.store["global"]["data"]["project"], "runner")
        self.assertEqual(self.sdk.store["res:legacy"]["data"]["state"], "ready")

    async def test_build_list_rejects_malformed_envelope(self):
        client = AzurePipelinesClient("https://dev.azure.com", "org", "fixture-only")
        for value in ({}, {"value": [None]}):
            with patch.object(client, "_request", new_callable=AsyncMock, return_value=value):
                with self.assertRaises(AzurePipelinesApiError):
                    await client.list_builds("project")

    def test_project_minutes_exclude_queue_and_clip_billing_window(self):
        now = datetime(2026, 12, 8, 8, tzinfo=timezone.utc)
        quota = build_quota_from_builds([
            {"startTime": "2026-11-30T23:45:00Z", "finishTime": "2026-12-01T00:10:00Z"},
            {"queueTime": "2026-12-02T00:00:00Z"},
            {"startTime": "2026-12-03T00:00:00Z"},
            {"startTime": "2026-12-04T00:00:00", "finishTime": "2026-12-04T01:00:00Z"},
            {"queueTime": "2026-12-05T00:00:00Z", "startTime": "2026-12-05T00:30:00Z",
             "finishTime": "2026-12-05T00:35:00Z"},
        ], default_config(), now=now)
        self.assertEqual(quota["project_build_minutes"], 15.0)
        self.assertEqual(quota["dimensions"][0]["remaining"], 1785.0)
        self.assertEqual(quota["status"], "estimated")


if __name__ == "__main__":
    unittest.main()
