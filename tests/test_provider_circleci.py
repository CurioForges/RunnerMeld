"""CircleCI's shared-domain publication and asynchronous acceptance boundary."""
from unittest import IsolatedAsyncioTestCase
from types import SimpleNamespace
from unittest.mock import AsyncMock

from runnermeld_provider_base.abi import DomainExecutionFailed
from provider_circleci.client import CircleCiApiError
from provider_circleci.domain import CircleCiComputeProvider
from provider_circleci.managed import CircleCiAdapter, WORKFLOW
from runnermeld_provider_base.lifecycle import AdapterUnavailable, IdentityConflict



CONFIG = {
    "display_name": "CircleCI", "api_token": "a" * 40,
    "project_slug": "circleci/org/repo", "org_slug": "circleci/org",
    "host_repository": "example/runner", "host_branch": "circleci/managed",
    "definition_id": "6a190aa9-d42b-47b6-bdb4-672e9364d064",
    "host_revision": "c" * 40, "enabled": True,
    "free_plan_confirmed": True,
}
PROJECT = "a7d0bd7c-810e-48a2-96a0-b065c351e5e8"
PIPELINE = "dc357641-c2da-4ffa-82d4-7ac2eaa70098"
WF = "8f220cd6-3974-436b-936c-352f0c4fcd53"
TARGET = {"url": "https://git.example.test", "mode": "ephemeral", "name": "demo", "labels": ["macos-arm64"]}


def record():
    return {"resource_id": "cci-" + "e" * 32, "spec_id": "macos-arm64", "runner_runtime": {
        "target": TARGET, "phase": "registering", "cleanup": "pending",
        "operations": {"start": {"id": "start-test"}},
    }}


class ProviderTests(IsolatedAsyncioTestCase):
    async def test_catalog_does_not_enable_dispatch_or_publish_fake_quota(self):
        client = AsyncMock()
        client.get_resource_classes.return_value = {"macos": {
            "m4pro.medium": {"cpu": 6, "ram_mb": 28672, "credits_per_min": 200},
        }}
        sdk = SimpleNamespace()
        provider = CircleCiComputeProvider(sdk, lambda *_: client)
        report = await provider.fetch_circleci_supply(CONFIG, {})
        specs = {}
        meta, quota = report.project(CONFIG, specs, {}, "provider_circleci")
        self.assertEqual(meta["status"], "degraded")
        self.assertEqual(quota["status"], "unknown")
        self.assertEqual(specs["macos-arm64"]["hardware"]["cpu_cores"], 6)
        self.assertFalse(specs["macos-arm64"]["allocatable"])
        self.assertIn("linux-arm64", specs)
        self.assertEqual(provider.format_config(CONFIG, specs)["values"]["api_token"], "")
        client.get_project.return_value = {"organization_id": PROJECT}
        provider.store.read_one = AsyncMock(return_value=None)
        provider.store.load_resources = AsyncMock(return_value={})
        with self.assertRaises(IdentityConflict):
            await provider.admit(CONFIG, "macos-arm64")
        client.trigger_bound_pipeline.assert_not_awaited()

    def set_up_resource(self):
        binding = SimpleNamespace(project_id=PROJECT, project_slug=CONFIG["project_slug"],
                                  definition_id=CONFIG["definition_id"], branch=CONFIG["host_branch"], repository=CONFIG["host_repository"])
        store = SimpleNamespace(save_resource=AsyncMock())
        client = AsyncMock()
        client.trigger_bound_pipeline.return_value = {"id": PIPELINE}
        client.get_run.return_value = {"id": PIPELINE, "attributes": {"phase": "running"}, "references": {
            "project": {"id": PROJECT}, "pipeline": {"id": CONFIG["definition_id"]},
        }}
        client.get_pipeline_values.return_value = {"pipeline.definition.id": CONFIG["definition_id"],
            "pipeline.project.slug": CONFIG["project_slug"], "pipeline.git.branch": CONFIG["host_branch"],
            "pipeline.git.revision": CONFIG["host_revision"], "pipeline.config.sha": CONFIG["host_revision"],
            "pipeline.config.file_path": ".circleci/config.yml"}
        client.list_pipeline_workflows.return_value = [{"id": WF, "status": "running", "name": WORKFLOW}]
        client.list_workflow_jobs.return_value = []
        client.find_host_context.return_value = None
        adapter = CircleCiAdapter(SimpleNamespace(store=store), lambda _: client, AsyncMock(return_value=(binding, 200, PROJECT)))
        return adapter.open_resource(CONFIG, record()), client

    async def test_no_secret_in_submission_and_cancel_is_not_terminal(self):
        resource, client = self.set_up_resource()
        await resource.register(TARGET, "native-registration-secret", "start-test")
        params = client.trigger_bound_pipeline.await_args.kwargs["parameters"]
        self.assertEqual(set(params), {"rm_operation_id", "rm_source_revision", "rm_resource_id", "rm_host_context", "rm_spec"})
        self.assertNotIn("native-registration-secret", repr(resource.row))
        from provider_circleci.managed import GATE
        client.list_pipeline_workflows.return_value[0]["status"] = "on_hold"
        client.list_workflow_jobs.return_value = [{"name": GATE, "type": "approval", "id": PROJECT, "status": "on_hold"}]
        self.assertFalse(await resource.release())
        client.cancel_workflow.assert_awaited_once_with(WF)
        client.get_run.return_value["attributes"]["phase"] = "ended"
        client.list_pipeline_workflows.return_value[0]["status"] = "canceled"
        self.assertTrue(await resource.release())
        self.assertEqual(resource.runtime["cleanup"], "none")

    async def test_lost_submit_recovers_through_actual_client_validation(self):
        from provider_circleci.client import CircleCiClient, SUBMISSION_FIELDS
        resource, _ = self.set_up_resource()
        client = CircleCiClient("https://circleci.com/api/v2", "dummy")
        resource.client = client
        posts, searches = [], []
        async def request(method, path, **kwargs):
            self.assertEqual(method, "POST")
            if path.endswith("/pipeline/run"):
                posts.append(kwargs["body"]["parameters"])
                raise CircleCiApiError("timeout", outcome_unknown=True)
            self.assertEqual(path, "/runs/search")
            queries = kwargs["body"]
            searches.append(queries)
            self.assertEqual(queries["scope"], {"project_ids": [PROJECT]})
            self.assertEqual(queries["filter"], " and ".join(
                f'pipeline.parameters.{key} == "{posts[0][key]}"' for key in SUBMISSION_FIELDS))
            if len(searches) == 1:
                return {"data": [{"id": PIPELINE}, {"id": WF}]}
            return {"data": [{"id": PIPELINE}]}
        client._request = AsyncMock(side_effect=request)
        with self.assertRaises(AdapterUnavailable):
            await resource.register(TARGET, "native-registration-secret", "start-test")
        receipt = resource.receipt()
        self.assertEqual(receipt["parameters"], {key: posts[0][key] for key in SUBMISSION_FIELDS})
        self.assertFalse(await resource.recover_submission(receipt))
        self.assertEqual(receipt["submission"], "pending")
        self.assertTrue(await resource.recover_submission(receipt))
        self.assertEqual(receipt["pipeline"], PIPELINE)
        self.assertEqual(len(posts), 1)

    async def test_newly_accepted_pipeline_not_yet_visible_is_not_released_or_resubmitted(self):
        resource, client = self.set_up_resource()
        await resource.register(TARGET, "native-registration-secret", "start-test")
        client.list_pipeline_workflows.side_effect = CircleCiApiError("not indexed", status_code=404)
        fact = await resource.observe_registration(TARGET, "start-test")
        self.assertTrue(fact.accepted)
        self.assertIsNone(fact.runner_id)
        with self.assertRaises(AdapterUnavailable):
            await resource.release()
        client.trigger_bound_pipeline.assert_awaited_once()
        client.cancel_workflow.assert_not_awaited()


    async def test_ended_config_error_with_no_workflow_is_released_without_charge(self):
        resource, client = self.set_up_resource()
        await resource.register(TARGET, "native-registration-secret", "start-test")
        client.list_pipeline_workflows.return_value = []
        client.get_run.return_value["attributes"].update(phase="ended", current_outcome="not_run")
        self.assertTrue(await resource.release())
        self.assertEqual(resource.receipt()["estimated_credits"], 0)
        client.cancel_workflow.assert_not_awaited()

    async def test_each_shape_uses_its_own_rate_and_one_shared_pool(self):
        from datetime import datetime, timezone
        from unittest.mock import patch
        from provider_circleci.domain import CircleCiSupply
        from provider_circleci.quota import calendar_month
        from provider_circleci.shapes import SHAPES
        now = datetime(2026, 12, 9, tzinfo=timezone.utc)
        cycle, _ = calendar_month(now)
        snapshot = {"org_id": PROJECT, "cycle": cycle.isoformat(), "through": now.isoformat(),
                    "used": 29950, "billed_jobs": []}
        rates = {"macos-arm64": 200, "linux-x64": 10, "linux-arm64": 10, "windows-x64": 40}
        supply = CircleCiSupply({}, baseline=snapshot, org_id=PROJECT, host_ready=True,
                                catalog={sid: {"credits_per_min": rate} for sid, rate in rates.items()})
        specs = {}
        with patch("provider_circleci.domain.datetime") as clock:
            clock.now.return_value = now
            meta, _ = supply.project(CONFIG, specs, {}, "provider_circleci")
        self.assertFalse(specs["macos-arm64"]["allocatable"])
        self.assertEqual({sid for sid, spec in specs.items() if spec["allocatable"]}, set(SHAPES) - {"macos-arm64"})
        self.assertEqual(meta["shared_pools"][0]["limit"], 3)
        self.assertEqual({sid: spec["capacity"] for sid, spec in specs.items()},
                         {"macos-arm64": 1, "linux-x64": 3, "linux-arm64": 3, "windows-x64": 3})
        resources = {"a": {"spec_id": "linux-x64", "state": "ready"},
                     "b": {"spec_id": "windows-x64", "state": "creating"}}
        with patch("provider_circleci.domain.datetime") as clock:
            clock.now.return_value = now
            meta, _ = supply.project({**CONFIG, "max_concurrent_jobs": 5}, specs, resources, "provider_circleci")
        self.assertEqual((meta["shared_pools"][0]["limit"], meta["shared_pools"][0]["active"],
                          meta["shared_pools"][0]["reserved"]), (5, 1, 1))
        self.assertEqual((specs["linux-x64"]["capacity"], specs["macos-arm64"]["capacity"]), (5, 1))
        self.assertEqual(set(meta["shared_pools"][0]["spec_ids"]), set(SHAPES))

    async def test_each_resource_submits_only_its_requested_shape(self):
        from provider_circleci.shapes import SHAPES, job_name
        for sid in SHAPES:
            resource, client = self.set_up_resource()
            resource.row["spec_id"] = sid
            await resource.register(TARGET, "native-registration-secret", "start-test")
            self.assertEqual(client.trigger_bound_pipeline.await_args.kwargs["parameters"]["rm_spec"], sid)
            client.list_workflow_jobs.return_value = [
                {"name": job_name(sid), "type": "build", "id": PROJECT, "status": "running"}]
            _, _, host, _ = await resource.held_or_host(resource.receipt())
            self.assertEqual(host["id"], PROJECT)
            client.list_workflow_jobs.return_value[0]["name"] += "-wrong-spec"
            with self.assertRaises(IdentityConflict):
                await resource.held_or_host(resource.receipt())

    async def test_terminal_vendor_job_publishes_actual_compute_occupation(self):
        from provider_circleci.shapes import job_name
        resource, client = self.set_up_resource()
        resource.row["spec_id"] = "windows-x64"
        await resource.register(TARGET, "native-registration-secret", "start-test")
        client.get_run.return_value["attributes"]["phase"] = "ended"
        client.list_pipeline_workflows.return_value[0]["status"] = "success"
        client.list_workflow_jobs.return_value = [
            {"name": job_name("windows-x64"), "type": "build", "id": PROJECT, "status": "success",
             "started_at": "2026-12-09T13:00:00Z", "stopped_at": "2026-12-09T13:00:42.123Z"}]
        self.assertTrue(await resource.release())
        self.assertEqual(resource.row["compute_usage"], {"source": "circleci_job_execution_timestamps", "duration_ms": 42123})

    async def test_released_row_gets_late_native_usage_from_the_same_settlement(self):
        from datetime import datetime, timedelta, timezone
        from provider_circleci.shapes import job_name
        resource, client = self.set_up_resource()
        await resource.register(TARGET, "native-registration-secret", "start-test")
        client.get_run.return_value["attributes"]["phase"] = "ended"
        client.list_pipeline_workflows.return_value[0]["status"] = "success"
        host = {"name": job_name("macos-arm64"), "type": "build", "id": PROJECT, "status": "success"}
        client.list_workflow_jobs.return_value = [host]
        self.assertTrue(await resource.release())
        self.assertNotIn("estimated_credits", resource.receipt())
        resource.row["state"] = "released"
        now = datetime.now(timezone.utc)
        host.update(started_at=(now - timedelta(seconds=12)).isoformat(), stopped_at=now.isoformat())
        provider = CircleCiComputeProvider(SimpleNamespace(storage_query=True), lambda *_: client)
        provider.store.load_resources = AsyncMock(return_value={resource.resource: resource.row})
        provider.store.load_resource = AsyncMock(return_value=resource.row)
        provider.store.save_resource = AsyncMock()
        await provider.settle_late_usage(CONFIG)
        self.assertEqual(resource.receipt()["estimated_credits"], 40)
        self.assertEqual(resource.row["compute_usage"]["duration_ms"], 12000)
        provider.store.save_resource.assert_awaited_once()
        client.cancel_workflow.assert_not_awaited()

    async def test_shared_release_finishes_native_identity_cleanup(self):
        from runnermeld_provider_base.lifecycle import ManagedRunner
        resource, client = self.set_up_resource()
        await resource.register(TARGET, "native-registration-secret", "start-test")
        resource.row.update(state="released", client_ref="owner", runner_contract=1)
        resource.runtime.update(phase="exited", gitea_runner_id=91)
        resource.adapter.lookup_runner = AsyncMock(return_value=None)
        await ManagedRunner(resource.store, resource.adapter).release(
            {"operation_id": "release-test", "admin_api_token": "admin-test", "client_ref": "owner", "runner_contract": 1}, resource.row, CONFIG)
        self.assertEqual(resource.runtime["cleanup"], "complete")
        resource.adapter.lookup_runner.assert_awaited_once_with(TARGET, "admin-test", 91)

    async def test_log_terminal_controls_do_not_hide_exact_registration(self):
        from provider_circleci.native_host import FACT_PREFIX
        from provider_circleci.session import derive_key
        from runnermeld_provider_base.host_control import sign
        resource, client = self.set_up_resource()
        await resource.register(TARGET, "native-registration-secret", "start-test")
        receipt = resource.receipt()
        identity = resource.binding(receipt, WF)
        key = derive_key(CONFIG["api_token"], identity, b"control")
        wire = sign(key, **identity.scope(), lane="fact", sequence=1, action="registered", registration_id=432)
        client.get_host_log.return_value = "^@^@\x1b[0m" + FACT_PREFIX + wire
        await resource.observe_facts(receipt, {"id": WF}, {"id": PROJECT})
        self.assertEqual(resource.runtime["gitea_runner_id"], 432)

    async def test_credit_approval_and_persistence_are_serialized_between_allocations(self):
        import asyncio
        from copy import deepcopy
        from datetime import datetime, timezone
        from provider_circleci.quota import calendar_month, projection
        now = datetime.now(timezone.utc)
        baseline = {"org_id": PROJECT, "cycle": calendar_month(now)[0].isoformat(),
                    "through": now.isoformat(), "used": 29990}
        resource, client = self.set_up_resource()
        resource.row["spec_id"] = "linux-x64"
        second = record()
        second.update(resource_id="cci-" + "f"*32, spec_id="linux-x64")
        peer = resource.adapter.open_resource(CONFIG, second)
        saved = {}
        async def admit(_, sid):
            await asyncio.sleep(0)
            self.assertEqual(sid, "linux-x64")
            if not projection(baseline, saved, now, PROJECT, 10, free_plan=True)["can_start"]:
                raise IdentityConflict("circleci_free_budget_insufficient")
            return SimpleNamespace(project_id=PROJECT, project_slug=CONFIG["project_slug"],
                                   definition_id=CONFIG["definition_id"], branch=CONFIG["host_branch"]), 10, PROJECT
        async def save(row):
            await asyncio.sleep(0)
            saved[row["resource_id"]] = deepcopy(row)
        resource.adapter.admit = admit
        resource.store.save_resource.side_effect = save
        operations = await asyncio.gather(resource.register(TARGET, "test-registration", "start-test"),
                                         peer.register(TARGET, "test-registration", "start-test"),
                                         return_exceptions=True)
        self.assertIsNone(operations[0])
        self.assertIsInstance(operations[1], IdentityConflict)
        client.trigger_bound_pipeline.assert_awaited_once()

    def test_user_concurrency_override_is_bounded_by_the_free_ceiling(self):
        from provider_circleci.state import default_config, free_job_limit, validate_config_update
        config = default_config()
        self.assertEqual(free_job_limit(config), 3)
        self.assertEqual(free_job_limit(validate_config_update(config, {"max_concurrent_jobs": 5})[0]), 5)
        for invalid in (-1, 31, True, "5"):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                validate_config_update(config, {"max_concurrent_jobs": invalid})
