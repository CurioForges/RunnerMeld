"""CircleCI's shared-domain publication and asynchronous acceptance boundary."""
import asyncio
from unittest import IsolatedAsyncioTestCase
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

from atelier_sdk import DomainExecutionFailed
from provider_circleci.client import CircleCiApiError
from provider_circleci.domain import CircleCiComputeProvider
from provider_circleci.host_job import serve
from provider_circleci.session import derive_key, open_bootstrap
from provider_circleci.managed import CircleCiAdapter, WORKFLOW, JOB
from runnermeld_provider_base.lifecycle import AdapterUnavailable, IdentityConflict



CONFIG = {
    "display_name": "CircleCI", "api_token": "a" * 40,
    "project_slug": "circleci/org/repo", "org_slug": "circleci/org",
    "host_repository": "example/runner", "host_branch": "circleci/managed",
    "definition_id": "6a190aa9-d42b-47b6-bdb4-672e9364d064",
    "host_revision": "c" * 40, "enabled": True,
    "host_callback_url": "https://host.example.test/runnermeld/circleci/host",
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
        client.list_pipeline_workflows.return_value = [{"id": WF, "status": "running"}]
        adapter = CircleCiAdapter(SimpleNamespace(store=store), lambda _: client, AsyncMock(return_value=(binding, 200, PROJECT)),
                                  channel=lambda *_: None)
        return adapter.open_resource(CONFIG, record()), client

    async def test_no_secret_in_submission_and_cancel_is_not_terminal(self):
        resource, client = self.set_up_resource()
        await resource.register(TARGET, "native-registration-secret", "start-test")
        params = client.trigger_bound_pipeline.await_args.kwargs["parameters"]
        self.assertEqual(set(params), {"rm_operation_id", "rm_source_revision", "rm_resource_id", "rm_control_url"})
        self.assertNotIn("native-registration-secret", repr(resource.row))
        self.assertFalse(await resource.release())
        client.cancel_workflow.assert_awaited_once_with(WF)
        client.get_run.return_value["attributes"]["phase"] = "ended"
        client.list_pipeline_workflows.return_value[0]["status"] = "canceled"
        self.assertTrue(await resource.release())
        self.assertEqual(resource.runtime["cleanup"], "none")

    async def test_lost_submit_uses_exact_search_not_second_submission(self):
        resource, client = self.set_up_resource()
        client.trigger_bound_pipeline.side_effect = CircleCiApiError("timeout", outcome_unknown=True)
        with self.assertRaises(AdapterUnavailable):
            await resource.register(TARGET, "native-registration-secret", "start-test")
        client.search_submitted_pipeline.return_value = None
        self.assertFalse(await resource.release())
        client.cancel_workflow.assert_not_awaited()
        client.search_submitted_pipeline.return_value = PIPELINE
        self.assertFalse(await resource.release())
        client.trigger_bound_pipeline.assert_awaited_once()
        client.cancel_workflow.assert_awaited_once_with(WF)


    async def test_vendor_adapter_drives_the_shared_host_and_clears_host_frames(self):
        resource, client = self.set_up_resource()
        client.list_pipeline_workflows.return_value[0]["name"] = WORKFLOW
        client.list_workflow_jobs.return_value = [{"name": JOB, "type": "build", "status": "running", "job_number": 84, "id": PROJECT}]
        lanes = {}

        class TestMailbox:
            def __init__(self, *args):
                self.identity = args[-1]

            async def preflight(self):
                return None

            async def read(self, lane):
                return lanes.get(lane)

            async def load(self, lane):
                return lanes.get(lane), "sha" if lane in lanes else None

            async def write(self, lane, wire, previous):
                assert (lane in lanes) == (previous == "sha")
                lanes[lane] = wire

            async def bootstrap(self):
                secret = CONFIG["api_token"]
                target, token = open_bootstrap(secret, self.identity, lanes["bootstrap"])
                return target, token, derive_key(secret, self.identity, b"control")

            async def read_command(self):
                return lanes.get("command")

            async def write_fact(self, wire):
                lanes["fact"] = wire

            async def delete(self, lane):
                lanes.pop(lane, None)

        resource.adapter.channel = TestMailbox
        host = Mock()
        host.identity.return_value = 91
        native = "never_started"

        def control(action):
            nonlocal native
            if action == "graceful":
                native = "exited"
            return native

        def spawn(*_):
            nonlocal native
            native = "running"

        host.control.side_effect = control
        host.spawn.side_effect = spawn
        await resource.register(TARGET, "native-registration-secret", "start-test")
        self.assertTrue((await resource.observe_registration(TARGET, "start-test")).accepted)
        receipt = resource.receipt()
        channel = await resource.channel_for(receipt, client.list_pipeline_workflows.return_value)
        async with asyncio.timeout(4), asyncio.TaskGroup() as tasks:
            tasks.create_task(serve(channel, host, interval=.001))
            while (await resource.observe_registration(TARGET, "start-test")).runner_id is None:
                await asyncio.sleep(.002)
            resource.runtime["verified_registration_id"] = 91
            while True:
                try:
                    await resource.prepare_launch()
                    break
                except AdapterUnavailable:
                    await asyncio.sleep(.002)
            await resource.launch({}, "start-test")
            while (await resource.inspect()).phase != "running":
                await asyncio.sleep(.002)
            await resource.request_stop("graceful", "stop-test")
        self.assertEqual((await resource.inspect()).phase, "exited")
        host.register.assert_called_once()
        host.spawn.assert_called_once()
        client.get_run.return_value["attributes"]["phase"] = "ended"
        client.list_pipeline_workflows.return_value[0]["status"] = "success"
        self.assertTrue(await resource.release())
        self.assertEqual(await resource.identity(TARGET), 91)
        self.assertEqual(lanes, {})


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
