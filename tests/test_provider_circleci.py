"""CircleCI's shared-domain publication and asynchronous acceptance boundary."""
import asyncio
from datetime import datetime, timezone
from unittest import IsolatedAsyncioTestCase
from types import SimpleNamespace
from unittest.mock import AsyncMock

from atelier_sdk import DomainExecutionFailed
from provider_circleci.client import CircleCiApiError
from provider_circleci.domain import CircleCiComputeProvider
from provider_circleci.managed import CircleCiAdapter, WORKFLOW
from provider_circleci.quota import calendar_month
from provider_circleci.shapes import SHAPES
from runnermeld_provider_base.handlers import register_handlers
from runnermeld_provider_base.lifecycle import AdapterUnavailable, IdentityConflict
from test_provider_base_domain import Wire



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
    return {"resource_id": "cci-" + "e" * 32, "spec_id": "macos-arm64",
            "circleci_reservation": {"credits_rate": 200, "credits_reserved": 2000, "org": PROJECT},
            "runner_runtime": {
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
        client.trigger_bound_pipeline.assert_not_awaited()

    def set_up_resource(self):
        binding = SimpleNamespace(project_id=PROJECT, project_slug=CONFIG["project_slug"],
                                  definition_id=CONFIG["definition_id"], branch=CONFIG["host_branch"], repository=CONFIG["host_repository"])
        store = SimpleNamespace(save_resource=AsyncMock())
        client = AsyncMock()
        client.resolve_host_binding.return_value = binding
        client.get_project.return_value = {"organization_id": PROJECT, "slug": CONFIG["project_slug"]}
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
        adapter = CircleCiAdapter(SimpleNamespace(store=store), lambda _: client, AsyncMock(return_value=binding))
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
                    "used": 29218, "billed_jobs": []}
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

    def test_user_concurrency_override_is_bounded_by_the_free_ceiling(self):
        from provider_circleci.state import default_config, free_job_limit, validate_config_update
        config = default_config()
        self.assertEqual(free_job_limit(config), 3)
        self.assertEqual(free_job_limit(validate_config_update(config, {"max_concurrent_jobs": 5})[0]), 5)
        for invalid in (-1, 31, True, "5"):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                validate_config_update(config, {"max_concurrent_jobs": invalid})


class AdmissionTests(IsolatedAsyncioTestCase):
    async def fixture(self, remaining):
        self.wire = Wire()
        _, self.client = ProviderTests().set_up_resource()
        rates = {"macos-arm64": 200, "linux-x64": 10, "linux-arm64": 10, "windows-x64": 40}
        catalog = {}
        for sid, (os, _, resource_class) in SHAPES.items():
            catalog.setdefault(os, {})[resource_class] = {"credits_per_min": rates[sid]}
        self.client.get_resource_classes.return_value = catalog
        now = datetime.now(timezone.utc)
        cycle = calendar_month(now)[0].isoformat()
        await self.wire.storage_insert("global", "config", {**CONFIG, "max_concurrent_jobs": 10})
        await self.wire.storage_insert("circleci-billing", "billing_baseline", {
            "org": PROJECT, "cycle": cycle, "request": {"day": now.date().isoformat()},
            "snapshot": {"org_id": PROJECT, "cycle": cycle, "through": now.isoformat(),
                         "used": 30_000 - remaining, "billed_jobs": []},
        })
        insert = self.wire.storage_insert

        async def interleaved_insert(record_id, category, data, upsert=True):
            if category == "resource":
                await asyncio.sleep(0)
            return await insert(record_id, category, data, upsert=upsert)

        self.wire.storage_insert = interleaved_insert
        await self.restart()

    async def restart(self):
        self.provider = CircleCiComputeProvider(self.wire, lambda *_: self.client)
        from provider_circleci.domain import BOOL, COUNT, FIELDS, PROVIDER_ID, STRING
        register_handlers(self.wire, self.provider, PROVIDER_ID, {
            **dict.fromkeys(FIELDS, STRING),
            "enabled": BOOL, "free_plan_confirmed": BOOL, "max_concurrent_jobs": COUNT,
        })
        await self.provider.bootstrap()

    @staticmethod
    def create(owner, sid="windows-x64"):
        return {"client_ref": owner, "runner_contract": 1, "operation_id": "create-" + owner, "spec_id": sid}

    @staticmethod
    def op(row, action):
        return {"client_ref": row["client_ref"], "runner_contract": 1, "resource_id": row["resource_id"],
                "operation_id": action + "-" + row["client_ref"]}

    async def start(self, row):
        return await self.wire.call("start_resource", {**self.op(row, "start"), "runner": TARGET,
            "registration_token": "test-token", "admin_api_token": "test-admin"})

    async def remaining(self):
        supply = await self.wire.call("get_cluster_supply")
        return supply["quota"]["dimensions"][0]["remaining"]

    async def test_competing_exact_balance_aborts_and_off_by_one_denies(self):
        await self.fixture(400)
        requests = [self.create("one"), self.create("two")]
        outcomes = await asyncio.gather(*(self.wire.call("create_resource", r) for r in requests),
                                        return_exceptions=True)
        [granted] = [r for r in outcomes if isinstance(r, dict)]
        [denied] = [r for r in outcomes if isinstance(r, DomainExecutionFailed)]
        self.assertEqual(denied.payload["error"]["code"], "capacity_unavailable")
        self.assertEqual(await self.remaining(), 0)
        self.client.trigger_bound_pipeline.assert_not_awaited()
        released = await self.wire.call("release_resource", self.op(granted, "release"))
        self.assertEqual(released["state"], "released")
        self.assertEqual(await self.remaining(), 400)
        await self.wire.call("create_resource", self.create("linux", "linux-x64"))
        with self.assertRaises(DomainExecutionFailed):
            await self.wire.call("create_resource", self.create("three"))
        await self.fixture(399)
        with self.assertRaises(DomainExecutionFailed):
            await self.wire.call("create_resource", self.create("off-by-one"))
        self.client.trigger_bound_pipeline.assert_not_awaited()

    async def test_recovered_create_refusal_survives_release_and_provider_restart(self):
        await self.fixture(400)
        holder = await self.wire.call("create_resource", self.create("holder"))
        delayed = self.create("delayed")
        with self.assertRaises(DomainExecutionFailed) as denied:
            await self.wire.call("create_resource", delayed)
        self.assertEqual(denied.exception.payload["error"]["details"]["create_refused"], {
            name: delayed[name] for name in ("operation_id", "client_ref", "spec_id")
        })
        await self.wire.call("release_resource", self.op(holder, "release"))
        await self.restart()
        self.assertEqual(await self.remaining(), 400)
        with self.assertRaises(DomainExecutionFailed) as replay:
            await self.wire.call("create_resource", delayed)
        self.assertEqual(replay.exception.payload, denied.exception.payload)
        self.assertEqual(await self.remaining(), 400)
        new = await self.wire.call("create_resource", self.create("fresh"))
        self.assertEqual(new["client_ref"], "fresh")
        self.assertEqual(await self.remaining(), 0)
        self.client.trigger_bound_pipeline.assert_not_awaited()

    async def test_mixed_batch_restart_and_ambiguous_submit_charge_once(self):
        await self.fixture(782)
        requests = [self.create("win"), self.create("second-win"), self.create("mac", "macos-arm64")]
        requests += [self.create(f"linux-{i}", "linux-x64") for i in range(4)]
        outcomes = await asyncio.gather(*(self.wire.call("create_resource", r) for r in requests),
                                        return_exceptions=True)
        grants = {r["client_ref"]: r for r in outcomes if isinstance(r, dict)}
        self.assertEqual(set(grants), {"win", "linux-0", "linux-1", "linux-2"})
        self.assertEqual(sum(isinstance(r, DomainExecutionFailed) for r in outcomes), 3)
        self.assertEqual(await self.remaining(), 82)
        self.client.trigger_bound_pipeline.assert_not_awaited()

        await self.restart()
        replay = await self.wire.call("create_resource", requests[0])
        self.assertEqual(replay["resource_id"], grants["win"]["resource_id"])
        self.client.trigger_bound_pipeline.side_effect = CircleCiApiError("lost response", outcome_unknown=True)
        self.client.search_submitted_pipeline.return_value = None
        await self.start(replay)
        row = await self.provider.store.load_resource(replay["resource_id"])
        self.assertNotIn("circleci_reservation", row)
        self.assertEqual(row["circleci_run"]["credits_reserved"], 400)
        self.assertEqual(await self.remaining(), 82)
        await self.restart()
        await self.start(replay)
        self.client.trigger_bound_pipeline.assert_awaited_once()
        await self.wire.call("stop_resource", {**self.op(replay, "stop"), "mode": "graceful"})
        pending = await self.wire.call("release_resource", self.op(replay, "release"))
        self.assertEqual(pending["state"], "creating")
        self.assertEqual(await self.remaining(), 82)

        self.client.search_submitted_pipeline.return_value = PIPELINE
        self.client.get_run.return_value["attributes"]["phase"] = "ended"
        self.client.list_pipeline_workflows.return_value = []
        released = await self.wire.call("release_resource", self.op(replay, "release"))
        self.assertEqual(released["state"], "released")
        self.assertEqual(await self.remaining(), 482)
        self.client.trigger_bound_pipeline.assert_awaited_once()

    async def test_exact_start_retry_after_crash_before_submission_intent(self):
        await self.fixture(400)
        reserved = await self.wire.call("create_resource", self.create("retry"))
        insert = self.wire.storage_insert

        async def interrupted(record_id, category, data, upsert=True):
            if category == "resource" and data.get("circleci_run", {}).get("submission") == "pending":
                self.wire.storage_insert = insert
                raise RuntimeError("submission intent never reached storage")
            return await insert(record_id, category, data, upsert=upsert)

        self.wire.storage_insert = interrupted
        with self.assertRaisesRegex(RuntimeError, "submission intent never reached storage"):
            await self.start(reserved)
        self.client.trigger_bound_pipeline.assert_not_awaited()
        self.assertEqual(await self.remaining(), 0)
        await self.restart()
        await self.start(reserved)
        await self.start(reserved)
        self.client.trigger_bound_pipeline.assert_awaited_once()
        self.assertEqual(await self.remaining(), 0)

    async def test_partial_publication_replay_and_terminal_debit_in_cluster_snapshot(self):
        await self.fixture(400)
        insert = self.wire.storage_insert

        async def interrupted(record_id, category, data, upsert=True):
            if record_id == "current":
                self.wire.storage_insert = insert
                raise RuntimeError("lost quota publication after resource write")
            return await insert(record_id, category, data, upsert=upsert)

        self.wire.storage_insert = interrupted
        request = self.create("partial")
        with self.assertRaisesRegex(RuntimeError, "lost quota publication"):
            await self.wire.call("create_resource", request)
        self.assertEqual(await self.remaining(), 0)
        with self.assertRaises(DomainExecutionFailed):
            await self.wire.call("create_resource", self.create("competitor"))
        await self.restart()
        row = await self.wire.call("create_resource", request)
        self.assertEqual(len(await self.provider.store.load_resources()), 1)
        await self.wire.call("release_resource", self.op(row, "release"))
        await self.wire.storage_insert("res:terminal", "resource", {"resource_id": "terminal",
            "spec_id": "windows-x64", "state": "released", "circleci_run": {"org": PROJECT,
                "submission": "accepted", "credits_rate": 40, "credits_reserved": 400,
                "billing_ended_at": datetime.now(timezone.utc).isoformat(), "estimated_credits": 1}})
        self.assertEqual(await self.remaining(), 399)
        with self.assertRaises(DomainExecutionFailed):
            await self.wire.call("create_resource", self.create("terminal-debit"))
        self.client.trigger_bound_pipeline.assert_not_awaited()
