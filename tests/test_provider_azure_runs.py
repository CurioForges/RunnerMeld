import copy
from pathlib import Path
import sys
import unittest
from unittest.mock import AsyncMock

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from provider_azure_pipelines.client import AzurePipelinesApiError
from provider_azure_pipelines.runs import RunProvisioner, RunTarget
from runnermeld_provider_base.lifecycle import IdentityConflict


class AzureRunTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.scope = RunTarget("org", "project", 17, "refs/heads/main", "a" * 40, "ubuntu-24.04")
        self.saved = []

        async def save(row):
            self.saved.append(copy.deepcopy(row))

        self.store = type("Store", (), {})()
        self.store.save_resource = AsyncMock(side_effect=save)
        self.client = type("Azure", (), {"api_base": "https://dev.azure.com", "organization": "org"})()
        self.client.run_pipeline = AsyncMock()
        self.client.list_runs = AsyncMock(return_value=[])
        self.client.get_run = AsyncMock()
        self.client.get_build = AsyncMock()
        self.client.get_build_timeline = AsyncMock()
        self.provisioner = RunProvisioner(self.store, self.client, self.scope)
        self.row = {"resource_id": "allocation45", "runner_contract": 1, "runner_runtime": {
            "phase": "registering", "operations": {"start": {"id": "start-op-45"}},
        }}
        self.op = "start-op-45"

    def row_for(self, attempt_row, run_id=301, *, include_source=True):
        marker = attempt_row["azure_run"]["marker"]
        run = {"id": run_id, "state": "inProgress", "pipeline": {"id": 17},
               "templateParameters": {"rmInstanceName": marker, "vmImage": self.scope.vm_image}}
        if include_source:
            run["resources"] = {"repositories": {"self": {
                "refName": self.scope.branch, "version": self.scope.revision,
            }}}
        return run

    async def test_pins_intent_before_post_and_exact_receipt_after(self):
        async def submit_api(project, pipeline, **kwargs):
            self.assertEqual(len(self.saved), 1)
            first = self.saved[0]["azure_run"]
            self.assertEqual(first["operation_id"], self.op)
            self.assertNotIn("candidate_id", first)
            self.assertEqual((project, pipeline), ("project", 17))
            self.assertEqual(kwargs, {
                "branch": self.scope.branch, "revision": self.scope.revision,
                "template_parameters": {"vmImage": self.scope.vm_image, "rmInstanceName": first["marker"]},
            })
            self.client.get_run.return_value = self.row_for(self.saved[0])
            return {"id": 301}
        self.client.run_pipeline.side_effect = submit_api
        result = await self.provisioner.submit(self.row, self.op)
        self.assertEqual(result.run_id, 301)
        self.assertEqual(self.saved[-1]["azure_run"]["candidate_id"], 301)
        again = await self.provisioner.submit(copy.deepcopy(self.saved[-1]), self.op)
        self.assertEqual(again, result)
        self.client.run_pipeline.assert_awaited_once()
        self.client.list_runs.assert_not_awaited()

    async def test_lost_response_recovers_exact_list_then_get_without_post(self):
        self.client.run_pipeline.side_effect = AzurePipelinesApiError("lost", outcome_unknown=True)
        self.assertIsNone(await self.provisioner.submit(self.row, self.op))
        row = copy.deepcopy(self.saved[0])
        candidate = self.row_for(row, include_source=False)
        self.client.list_runs.return_value = [candidate, {**candidate, "id": 302}]
        self.assertIsNone(await self.provisioner.observe(row, self.op))
        self.client.get_run.assert_not_awaited()
        self.client.list_runs.return_value = [candidate]
        verified = self.row_for(row)
        verified["resources"]["repositories"]["self"]["version"] = "b" * 40
        self.client.get_run.return_value = verified
        self.assertIsNone(await self.provisioner.observe(row, self.op))
        self.assertNotIn("candidate_id", row["azure_run"])
        self.client.get_run.return_value = self.row_for(row)
        recovered = await self.provisioner.submit(row, self.op)
        self.assertEqual(recovered.run_id, 301)
        self.assertEqual(self.saved[-1]["azure_run"]["candidate_id"], 301)
        self.client.run_pipeline.assert_awaited_once()
        with self.assertRaises(IdentityConflict):
            await self.provisioner.submit(row, "replacement-op")

    async def test_explicit_rejection_is_not_lost_receipt(self):
        self.client.run_pipeline.side_effect = AzurePipelinesApiError("rejected", status_code=403)
        self.assertIsNone(await self.provisioner.submit(self.row, self.op))
        self.assertTrue(self.provisioner.submission_rejected(self.saved[-1], self.op))
        self.assertIsNone(await self.provisioner.observe(self.saved[-1], self.op))
        self.client.list_runs.assert_not_awaited()
        self.client.run_pipeline.assert_awaited_once()

    async def test_pinned_id_that_disagrees_cannot_be_replaced(self):
        self.client.run_pipeline.return_value = {"id": 301}
        self.client.get_run.return_value = {"id": 302}
        self.assertIsNone(await self.provisioner.submit(self.row, self.op))
        self.client.get_run.return_value = self.row_for(self.row, run_id=302)
        self.assertIsNone(await self.provisioner.observe(self.row, self.op))
        self.client.list_runs.assert_not_awaited()
        self.client.run_pipeline.assert_awaited_once()

    async def test_failed_intent_write_or_withdrawal_has_no_remote_side_effect(self):
        self.store.save_resource.side_effect = RuntimeError("storage failure")
        with self.assertRaises(RuntimeError):
            await self.provisioner.submit(self.row, self.op)
        self.client.run_pipeline.assert_not_awaited()
        self.row["runner_runtime"]["operations"]["release"] = {"id": "withdraw"}
        with self.assertRaises(IdentityConflict):
            await self.provisioner.submit(self.row, self.op)
        self.client.run_pipeline.assert_not_awaited()

    async def test_terminal_build_is_not_enough_without_matching_hosted_job(self):
        self.client.run_pipeline.return_value = {"id": 301}
        async def read(*_):
            return {**self.row_for(self.saved[0]), "state": "completed"}
        self.client.get_run.side_effect = read
        evidence = await self.provisioner.submit(self.row, self.op)
        self.client.get_build.return_value = {
            "id": 301, "definition": {"id": 17}, "status": "completed", "result": "canceled",
        }
        self.client.get_build_timeline.return_value = []
        self.assertTrue(await self.provisioner.compute_ended(evidence))
        self.client.get_build.return_value["result"] = "succeeded"
        self.assertFalse(await self.provisioner.compute_ended(evidence))
        self.client.get_build.return_value["result"] = "canceled"
        self.client.get_build_timeline.return_value = [{"type": "Job", "state": "completed"}]
        self.assertFalse(await self.provisioner.compute_ended(evidence))
        self.client.get_build_timeline.return_value = [{"type": "Job", "state": "completed", "result": "canceled"}]
        self.assertTrue(await self.provisioner.compute_ended(evidence))
        self.client.get_build.return_value["definition"]["id"] = 18
        self.assertFalse(await self.provisioner.compute_ended(evidence))
