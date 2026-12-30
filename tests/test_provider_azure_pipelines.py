"""Unit tests for provider_azure_pipelines (Windows / macOS / Linux) quota and run lifecycle."""

from __future__ import annotations

import sys
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from provider_azure_pipelines.domain import AzurePipelinesComputeProvider  # noqa: E402
from provider_azure_pipelines.client import AzurePipelinesApiError  # noqa: E402
from provider_azure_pipelines.state import build_organization_quota, default_config  # noqa: E402
from runnermeld_provider_base.abi import DomainExecutionFailed  # noqa: E402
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

    async def pipeline_source(self, project, pipeline_id):
        return "refs/heads/main", "a" * 40, 1

    async def preview_standard_host(self, project, pipeline_id, **kwargs):
        return None

    async def run_pipeline(self, project, pipeline_id, **kwargs):
        template_parameters, variables = kwargs.get("template_parameters"), kwargs.get("variables")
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

    async def test_shared_domain_requires_lifecycle_contract_and_authoritative_supply(self):
        self.assertIsInstance(self.provider, ProviderDomain)
        self.assertIs(type(self.provider).create_resource, ProviderDomain.create_resource)
        cfg = {"operation_id": "create", "client_ref": "lab", "spec_id": "linux-x64"}
        await self.configure()
        for version in ({}, {"runner_contract": 1}):
            with self.assertRaises(DomainExecutionFailed) as err:
                await self.provider.create_resource({**cfg, **version})
            self.assertEqual(err.exception.payload["error"]["code"], "capacity_unavailable" if version else "not_supported")
        await self.provider.set_config({"values": {"quota_policy": "estimated_allowed"}})
        spec = self.sdk.store["spec:linux-x64"]["data"]
        self.assertFalse(spec["allocatable"])
        self.assertEqual(spec["capabilities"]["runner_lifecycle_version"], 1)
        self.assertFalse(any(k.startswith("res:") for k in self.sdk.store))
        self.assertFalse(any(call[0] == "run_pipeline" for c in self.clients for call in c.calls))

    async def test_shared_reservation_and_release_do_not_provision_when_not_started(self):
        await self.configure()
        base_request = {"client_ref": "lab", "spec_id": "linux-x64", "runner_contract": 1}
        # Isolate allocation/cleanup from the vendor quota and occupancy APIs.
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
        await self._exercise_hosted_release(force_ended=False)

    async def test_terminal_build_reclaims_host_without_exit_receipt(self):
        await self._exercise_hosted_release(force_ended=True)

    async def _exercise_hosted_release(self, *, force_ended):
        from provider_azure_pipelines.control import read, sign

        await self.configure()
        revision = "a" * 40
        adapter = self.provider.managed.adapter
        client = self.provider._client_factory("https://dev.azure.com", "curioforge", "test-token")
        self.provider._client_factory = lambda *_: client
        build_state = {"status": "notStarted", "result": None}
        fields = {}

        async def queue(project, pipeline, *, branch, revision, pipeline_version, template_parameters, variables):
            fields.update(run_id=202, resource_id=template_parameters["rmResourceId"],
                          operation_id=template_parameters["rmOperationId"])
            self.assertEqual(set(template_parameters), {"rmResourceId", "rmOperationId", "rmTarget", "rmHost", "rmHostPlatform"})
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
        async def mailbox(project, run):
            return {"build": await client.get_build(project, run),
                    **{lane: fields.get(lane) for lane in ("command", "fact")}}

        client.read_host_mailbox = AsyncMock(side_effect=mailbox)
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
            if force_ended:
                build_state.update(status="completed", result=None)
                self.assertEqual(await self.provider._observe_managed_once(), [])
                self.assertEqual((await self.provider.store.load_resource(
                    request["resource_id"]))["runner_runtime"]["phase"], "running")
                build_state.update(result="failed")
                client.read_host_mailbox.side_effect = AzurePipelinesApiError("properties unavailable")
                self.assertEqual(await self.provider._observe_managed_once(), [request["resource_id"]])
                self.assertEqual((await self.provider.store.load_resource(
                    request["resource_id"]))["runner_runtime"]["phase"], "exited")
                final = await self.provider.release_resource(
                    {**request, "operation_id": "release-1", "admin_api_token": "fixture-admin"})
                self.assertEqual(final["state"], "released")
                self.assertEqual(final["runner_runtime"]["cleanup"], "complete")
                self.assertEqual(final["runner_runtime"]["gitea_runner_id"], 17)
                client.run_pipeline.assert_awaited_once()
                adapter.delete_runner.assert_awaited_once()
                self.assertFalse(any(call[0] == "cancel_build" for call in client.calls))
                return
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

    async def test_lost_azure_acceptance_receipt_survives_restart_without_resubmission(self):
        await self.configure()
        client = self.provider._client_factory("https://dev.azure.com", "curioforge", "test-token")
        client.run_pipeline = AsyncMock(side_effect=AzurePipelinesApiError(
            "submission response lost", outcome_unknown=True))
        client.cancel_build = AsyncMock()
        client.get_build = AsyncMock()
        client.find_accepted_build = AsyncMock(return_value=None)
        self.provider._client_factory = lambda *_: client

        def healthy(config, specs, resources):
            specs["linux-x64"]["capabilities"]["runner_lifecycle_version"] = 1
            return SupplyFacts({"status": "authoritative", "dimensions": [], "observed_at": "fixture"},
                               stages={"linux-x64": ("healthy", None)}).project(
                config, specs, resources, "provider_azure_pipelines")

        base = {"client_ref": "lost-acceptance", "spec_id": "linux-x64", "runner_contract": 1}
        with patch.object(self.provider, "project", side_effect=healthy):
            reservation = await self.provider.create_resource({**base, "operation_id": "reserve"})
            base["resource_id"] = reservation["resource_id"]
            start = {**base, "operation_id": "same-original-start",
                     "runner": {"url": "https://git.example.test", "labels": ["linux-x64"],
                                "name": "fixture", "mode": "ephemeral"},
                     "registration_token": "fixture-registration", "admin_api_token": "fixture-admin"}
            first = await self.provider.start_resource(start)
            first_phase = first["runner_runtime"]["phase"]

        restarted = AzurePipelinesComputeProvider(self.sdk, client_factory=lambda *_: client)
        with patch.object(restarted, "project", side_effect=healthy):
            await restarted.bootstrap()
            retried = await restarted.start_resource(start)
            retried_phase = retried["runner_runtime"]["phase"]
            stop = {**base, "operation_id": "withdraw", "mode": "graceful"}
            await restarted.stop_resource(stop)
            release = {**base, "operation_id": "release", "admin_api_token": "fixture-admin"}
            held = await restarted.release_resource(release)

        self.assertEqual(first_phase, "registration_unknown")
        self.assertEqual(retried_phase, "registration_unknown")
        self.assertNotEqual(held["state"], "released")
        persisted = self.sdk.store["res:" + base["resource_id"]]["data"]
        self.assertEqual(persisted["azure_run"]["start"], start["operation_id"])
        self.assertEqual(persisted["azure_run"]["submit"], "pending")
        self.assertNotIn("id", persisted["azure_run"])
        client.run_pipeline.assert_awaited_once()
        client.cancel_build.assert_not_called()
        client.get_build.assert_not_called()


        # A later complete observation can bind the real Build without a new
        # start. The binding is durable before the first write (cancel).
        client.find_accepted_build.return_value = 202
        status = {"status": "InProgress", "result": None}
        client.get_build.side_effect = lambda *_: {
            "id": 202, "definition": {"id": 7}, "sourceBranch": "refs/heads/main",
            "sourceVersion": "a" * 40, **status,
        }
        async def mailbox(project, run):
            return {"build": await client.get_build(project, run), "command": None, "fact": None}

        client.read_host_mailbox = AsyncMock(side_effect=mailbox)
        client.put_host_command = AsyncMock()

        async def cancel(_project, build):
            self.assertEqual(build, 202)
            self.assertEqual(self.sdk.store["res:" + base["resource_id"]]["data"]["azure_run"]["id"], 202)

        client.cancel_build.side_effect = cancel
        with patch.object(restarted, "project", side_effect=healthy):
            waiting = await restarted.release_resource(release)
            self.assertNotEqual(waiting["state"], "released")
            status.update(status="Completed", result="Canceled")
            done = await restarted.release_resource(release)
        self.assertEqual(done["state"], "released")
        self.assertEqual(done["runner_runtime"]["cleanup"], "none")
        self.assertEqual(client.find_accepted_build.await_count, 2)
        self.assertEqual(client.find_accepted_build.await_args.kwargs["operation_id"], start["operation_id"])
        self.assertEqual(client.find_accepted_build.await_args.kwargs["resource_id"], base["resource_id"])
        client.run_pipeline.assert_awaited_once()
        client.cancel_build.assert_awaited_once()
        client.put_host_command.assert_not_called()


    async def test_common_refresh_replaces_old_quota_and_recovers_read_errors(self):
        await self.configure()
        self.sdk.store["current"]["data"]["status"] = "authoritative"
        error = AzurePipelinesApiError("transport error", retryable=True)
        details = {
            "hostedAgentMinutesFreeCount": 1800, "hostedAgentMinutesUsedCount": 225,
            "freeHostedLicenseCount": 1, "purchasedHostedLicenseCount": 0,
            "hostedLicensesArePremium": False, "failedToReachAllProviders": False,
        }
        with patch("provider_azure_pipelines.domain.read_organization_hosted_license",
                   AsyncMock(side_effect=[error, details])) as read:
            await self.provider.reconcile({})
            self.assertEqual(self.sdk.store["current"]["data"]["status"], "unknown")
            await self.provider.reconcile({})
            read.assert_awaited_with("curioforge", "test-token")
        quota = self.sdk.store["current"]["data"]
        self.assertEqual(quota["status"], "authoritative")
        self.assertEqual(quota["dimensions"][0]["remaining"], 1575)
        self.assertEqual(quota["free_hosted_license_count"], 1)
        self.assertEqual(quota["purchased_hosted_license_count"], 0)
        self.assertNotIn("test-token", repr(quota))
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

    async def test_azure_single_free_slot_counts_only_external_unfinished_jobs(self):
        from provider_azure_pipelines.state import default_specs
        await self.configure()
        cfg = dict(default_config(), organization="curioforge", project="runner", pipeline_id="7",
                   api_token="test-token", default_branch="dot/azure-host-probe")
        specs = default_specs()
        specs["linux-x64"]["vm_image"] = "ubuntu-24.04"
        quota = {"hostedAgentMinutesFreeCount": 1800, "hostedAgentMinutesUsedCount": 225,
                 "freeHostedLicenseCount": 1, "purchasedHostedLicenseCount": 0,
                 "hostedLicensesArePremium": False, "failedToReachAllProviders": False}
        owned = {"id": 101, "poolId": 9, "projectId": "project-id",
                 "planType": "Build", "pipelineId": 7, "buildId": 81}
        foreign = {**owned, "id": 102, "projectId": "other-project"}
        self.sdk.store["res:managed"] = {"record_id": "res:managed", "category": "resource", "data": {
            "resource_id": "managed", "spec_id": "linux-x64", "state": "starting",
            "azure_run": {"id": 81, "scope": ["https://dev.azure.com", "curioforge", "runner", "7"],
                          "submit": "accepted"},
        }}
        class Occupancy:
            jobs = [owned, foreign]
            async def hosted_pool_occupancy(self, project):
                return {"projectId": "project-id", "requests": self.jobs}
        adapter = Occupancy()
        with patch.object(self.provider, "_client_factory", return_value=adapter), patch(
                "provider_azure_pipelines.domain.read_organization_hosted_license",
                new_callable=AsyncMock, return_value=quota):
            facts = await self.provider.fetch_azure_supply(cfg, specs)
            self.assertEqual(facts.pools[0]["externally_active"], 1)
            self.assertEqual(facts.stages["linux-x64"], ("blocked", "azure_hosted_pool_busy"))
            adapter.jobs = [owned]
            facts = await self.provider.fetch_azure_supply(cfg, specs)
            self.assertEqual(facts.pools[0]["externally_active"], 0)
            self.assertEqual(facts.stages["linux-x64"], ("healthy", None))
            self.assertEqual(facts.stages["windows-x64"], ("healthy", None))
            self.assertEqual(facts.stages["macos-x64"], ("healthy", None))
            specs["linux-x64"]["vm_image"] = "ubuntu-26.04"
            # Supported targets are platform/image facts, not public spec IDs.
            specs["linux-second"] = dict(specs["linux-x64"], spec_id="linux-second")
            facts = await self.provider.fetch_azure_supply(cfg, specs)
            self.assertEqual(facts.pools[0]["limit"], 1)
            self.assertEqual(facts.pools[0]["spec_ids"], ["linux-second", "linux-x64", "macos-x64", "windows-x64"])
            self.assertEqual(facts.stages["linux-second"], ("healthy", None))
            self.sdk.store["res:held-ineligible"] = {"record_id":"res:held-ineligible", "category":"resource", "data":{
                "resource_id":"held-ineligible", "spec_id":"windows-x64", "state":"creating", "runner_contract":1,
            }}
            facts = await self.provider.fetch_azure_supply(cfg, specs)
            self.assertEqual(facts.pools[0]["spec_ids"], ["linux-second", "linux-x64", "macos-x64", "windows-x64"])
            self.assertEqual(facts.stages["windows-x64"], ("healthy", None))
            quota["purchasedHostedLicenseCount"] = 1
            facts = await self.provider.fetch_azure_supply(cfg, specs)
            self.assertEqual(facts.stages["linux-x64"], ("blocked", "azure_free_only_unconfirmed"))

    async def test_submit_three_platforms_with_real_default_ref_and_configured_image(self):
        from provider_azure_pipelines.hosted_resource import AzureHostedResource
        from provider_azure_pipelines.state import default_specs

        cfg = dict(default_config(), organization="curioforge", project="runner", pipeline_id="7",
                   api_token="test-token", default_branch="ignored-old-setting")
        for spec_id, image, branch in (
            ("linux-x64", "ubuntu-26.04", "refs/heads/main"),
            ("windows-x64", "windows-2022", "refs/heads/develop/stable"),
            ("macos-x64", "macOS-26", "refs/heads/custom"),
        ):
            with self.subTest(spec=spec_id):
                spec = dict(default_specs()[spec_id], spec_id="custom-spec", vm_image=image)
                store = AsyncMock()
                store.load_specs.return_value = ({"custom-spec": spec}, True)
                client = AsyncMock()
                client.pipeline_source.return_value = (branch, "b" * 40, 3)
                client.run_pipeline.return_value = {"id": 42}
                runtime = {"operations":{"start":{"id":"op-start"}}}
                resource = {"resource_id":"azp-"+"a"*32,"spec_id":"custom-spec","runner_runtime":runtime}
                hosted = AzureHostedResource(client, store, cfg, resource)
                await hosted.register({"url":"https://gitea.test"}, "fixture-secret", "op-start")
                sent = client.run_pipeline.call_args.kwargs
                preview = client.preview_standard_host.call_args.kwargs
                self.assertEqual(sent["branch"], branch)
                self.assertEqual(sent["pipeline_version"], 3)
                self.assertEqual(sent["template_parameters"]["rmHost"], image)
                self.assertEqual(sent["template_parameters"]["rmHostPlatform"], spec_id)
                self.assertEqual({k:v for k,v in sent.items() if k != "variables"}, preview)
                self.assertNotIn("fixture-secret", str(preview))
                self.assertEqual(resource["azure_run"]["id"], 42)
                self.assertEqual(resource["azure_run"]["revision"], "b" * 40)

    async def test_vendor_preview_rejection_is_recorded_without_dispatch(self):
        from runnermeld_provider_base.lifecycle import IdentityConflict
        from provider_azure_pipelines.client import AzurePipelinesApiError
        from provider_azure_pipelines.hosted_resource import AzureHostedResource
        from provider_azure_pipelines.state import default_specs

        cfg = dict(default_config(), organization="curioforge", project="runner", pipeline_id="7",
                   api_token="test-token")
        client, store = AsyncMock(), AsyncMock()
        store.load_specs.return_value = (default_specs(), True)
        client.pipeline_source.return_value = ("refs/heads/stable", "b" * 40, 3)
        client.preview_standard_host.side_effect = AzurePipelinesApiError("Vendor preview rejected", status_code=400)
        row = {"resource_id":"azp-"+"a"*32,"spec_id":"macos-x64",
               "runner_runtime":{"operations":{"start":{"id":"op-start"}}}}
        with self.assertRaises(IdentityConflict):
            await AzureHostedResource(client, store, cfg, row).register(
                {"url":"https://gitea.test"}, "fixture-secret", "op-start")
        self.assertEqual(row["azure_run"]["http_status"], 400)
        self.assertEqual(row["azure_run"]["submit"], "rejected")
        client.run_pipeline.assert_not_awaited()

    async def test_bootstrap_migrates_only_incorrect_macos_default(self):
        from provider_azure_pipelines.state import default_specs
        legacy = dict(default_specs()["macos-x64"], spec_id="macos-arm64",
                      arch="arm64", vm_image="macOS-latest", enabled=False, capacity=2)
        del self.sdk.store["spec:macos-x64"]
        self.sdk.store["spec:macos-arm64"] = {
            "record_id": "spec:macos-arm64", "category": "spec", "data": legacy,
        }
        await self.provider.bootstrap()
        self.assertNotIn("spec:macos-arm64", self.sdk.store)
        new = self.sdk.store["spec:macos-x64"]["data"]
        self.assertEqual((new["os"], new["arch"], new["enabled"], new["capacity"]), ("macos", "x64", False, 2))

    async def test_quota_read_rejects_non_microsoft_origin(self):
        config = dict(default_config(), api_base="https://example.com", organization="curioforge",
                      project="runner", api_token="test-token")
        with patch("provider_azure_pipelines.domain.read_organization_hosted_license",
                   new_callable=AsyncMock) as read:
            supply = await self.provider.fetch_azure_supply(config, {})
        self.assertEqual(supply.quota["status"], "unknown")
        read.assert_not_awaited()

    def test_incomplete_hosted_license_is_not_authoritative(self):
        with self.assertRaises(ValueError):
            build_organization_quota({"hostedAgentMinutesUsedCount": 225}, default_config(), {})


if __name__ == "__main__":
    unittest.main()


def test_organization_quota_publishes_a_date_not_a_scheduling_timestamp():
    from datetime import datetime

    document = dict(hostedAgentMinutesFreeCount=1800, hostedAgentMinutesUsedCount=353,
                    freeHostedLicenseCount=1, purchasedHostedLicenseCount=0,
                    hostedLicensesArePremium=False, failedToReachAllProviders=False)
    for observed, expected in (
        ("2026-12-31T23:59:59+00:00", "2027-01-01"),
        ("2027-01-01T00:00:00+00:00", "2027-02-01"),
        ("2028-02-29T23:59:59+00:00", "2028-03-01"),
    ):
        quota = build_organization_quota(document, default_config(), {}, now=datetime.fromisoformat(observed))
        (dimension,) = quota["dimensions"]
        assert dimension["reset_date"] == expected
        assert dimension.get("reset_at") is None
        assert dimension["remaining"] == 1447
