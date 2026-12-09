"""CircleCI's shared-domain publication and asynchronous acceptance boundary."""
from unittest import IsolatedAsyncioTestCase
from types import SimpleNamespace
from unittest.mock import AsyncMock

from atelier_sdk import DomainExecutionFailed
from provider_circleci.client import CircleCiApiError
from provider_circleci.domain import CircleCiComputeProvider
from provider_circleci.managed import CircleCiAdapter
from runnermeld_provider_base.lifecycle import AdapterUnavailable, IdentityConflict



CONFIG = {
    "display_name": "CircleCI", "api_token": "test-personal-token", "mailbox_token": "a" * 40,
    "project_slug": "circleci/org/repo", "org_slug": "circleci/org",
    "host_repository": "example/runner", "host_branch": "circleci/managed",
    "definition_id": "6a190aa9-d42b-47b6-bdb4-672e9364d064",
    "host_revision": "c" * 40, "mailbox_origin": "https://git.example.test",
    "mailbox_repo": "owner/test", "mailbox_branch": "main", "enabled": True,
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
        self.assertEqual(provider.format_config(CONFIG, specs)["values"]["mailbox_token"], "")
        with self.assertRaises(IdentityConflict):
            await provider.admit(CONFIG, "macos-arm64")
        client.trigger_bound_pipeline.assert_not_awaited()

    def set_up_resource(self):
        binding = SimpleNamespace(project_id=PROJECT, project_slug=CONFIG["project_slug"],
                                  definition_id=CONFIG["definition_id"], branch=CONFIG["host_branch"])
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
        adapter = CircleCiAdapter(SimpleNamespace(store=store), lambda _: client, AsyncMock(return_value=binding))
        return adapter.open_resource(CONFIG, record()), client

    async def test_no_secret_in_submission_and_cancel_is_not_terminal(self):
        resource, client = self.set_up_resource()
        await resource.register(TARGET, "native-registration-secret", "start-test")
        params = client.trigger_bound_pipeline.await_args.kwargs["parameters"]
        self.assertEqual(set(params), {"rm_operation_id", "rm_source_revision", "rm_resource_id"})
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
