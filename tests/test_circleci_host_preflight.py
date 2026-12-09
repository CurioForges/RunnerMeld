"""Official CircleCI client contract for managed host preflight."""
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, call

from provider_circleci.client import CircleCiApiError, CircleCiClient

ORG = "circleci/example"
PROJECT = ORG + "/host"
PROJECT_ID = "a7d0bd7c-810e-48a2-96a0-b065c351e5e8"
DEFINITION_ID = "6a190aa9-d42b-47b6-bdb4-672e9364d064"
REPO = "example/runner"
BRANCH = "circleci/managed-host"


def definition():
    source = {"provider": "github_app", "repo": {"full_name": REPO}}
    return {
        "id": DEFINITION_ID,
        "config_source": {**source, "file_path": ".circleci/config.yml"},
        "checkout_source": source,
    }


class HostPreflightTests(IsolatedAsyncioTestCase):
    def setUp(self):
        self.client = CircleCiClient("https://circleci.com/api/v2", "unused-test-token")
        self.client.get_project = AsyncMock(return_value={"slug": PROJECT, "id": PROJECT_ID})
        self.client.list_pipeline_definitions = AsyncMock(return_value=[{"id": PROJECT_ID}, definition()])
        self.client._request = AsyncMock()

    async def binding(self, **kwargs):
        fields = {"org_slug": ORG, "repository": REPO, "branch": BRANCH, "definition_id": DEFINITION_ID}
        return await self.client.resolve_host_binding(PROJECT, **(fields | kwargs))

    async def test_exact_definition_and_branch(self):
        binding = await self.binding()
        self.client.list_pipeline_definitions.assert_awaited_once_with(PROJECT_ID)
        self.assertEqual(binding.repository, REPO)
        params = {"rm_operation_id": "test-op"}
        await self.client.trigger_bound_pipeline(binding, parameters=params)
        self.client._request.assert_awaited_once_with(
            "POST", f"/project/{PROJECT}/pipeline/run",
            body={"definition_id": DEFINITION_ID, "config": {"branch": BRANCH},
                  "checkout": {"branch": BRANCH}, "parameters": params},
        )

    async def test_no_submission_when_binding_wrong_or_ambiguous(self):
        for wrong in ({"org_slug": "circleci/unrelated"}, {"branch": "refs/../main"},
                      {"branch": ""}, {"definition_id": PROJECT_ID}, {"repository": "other/runner"}):
            with self.subTest(wrong=wrong), self.assertRaises(CircleCiApiError):
                await self.binding(**wrong)
        for item in (
            [definition(), definition()],
            [{**definition(), "checkout_source": {"provider": "github_app", "repo": {"full_name": "wrong/repo"}}}],
            [{**definition(), "config_source": {**definition()["config_source"], "file_path": "wrong.yml"}}],
        ):
            self.client.list_pipeline_definitions.return_value = item
            with self.assertRaises(CircleCiApiError):
                await self.binding()
        self.client._request.assert_not_awaited()

    async def test_trigger_never_replays_with_parameters_removed(self):
        binding = await self.binding()
        for error in (CircleCiApiError("Unexpected argument", status_code=400),
                      CircleCiApiError("Request timed out", retryable=True)):
            self.client._request.reset_mock()
            self.client._request.side_effect = error
            with self.assertRaises(CircleCiApiError):
                await self.client.trigger_bound_pipeline(binding, parameters={"rm_operation_id": "op"})
            self.assertEqual(self.client._request.await_count, 1)

    async def test_catalog_separates_machine_from_docker_and_preserves_unknown_price(self):
        self.client._request.return_value = {"data": [
            {"attributes": {"executor": "linux", "resource_classes": {"arm.medium": {"credits_per_min": 10}}}},
            {"attributes": {"executor": "docker", "resource_classes": {"arm.medium": {"credits_per_min": 13}}}},
            {"attributes": {"executor": "macos", "resource_classes": {"m4pro.medium": {"credits_per_min": None}}}},
        ]}
        entries = await self.client.get_resource_classes()
        self.assertEqual(entries["linux"]["arm.medium"]["credits_per_min"], 10)
        self.assertEqual(entries["docker"]["arm.medium"]["credits_per_min"], 13)
        self.assertIsNone(entries["macos"]["m4pro.medium"]["credits_per_min"])
        self.assertEqual(self.client._request.await_args, call("GET", "/catalog/resource-classes",
                                                               api_base="https://circleci.com/api/v3"))
        self.client._request.return_value["data"].append(self.client._request.return_value["data"][0])
        with self.assertRaises(CircleCiApiError):
            await self.client.get_resource_classes()

    async def test_workflow_inventory_requires_all_pages_and_matching_pipeline(self):
        path = f"/pipeline/{PROJECT_ID}/workflow"
        row = {"id": DEFINITION_ID, "pipeline_id": PROJECT_ID, "status": "running"}
        self.client._request.side_effect = [
            {"items": [], "next_page_token": "next"},
            {"items": [row]},
        ]
        self.assertEqual(await self.client.list_pipeline_workflows(PROJECT_ID), [row])
        self.assertEqual(self.client._request.await_args_list, [
            call("GET", path, params={"page-token": None}),
            call("GET", path, params={"page-token": "next"}),
        ])
        for pages in (
            [{"next_page_token": None}],
            [{"items": [{**row, "pipeline_id": "another"}], "next_page_token": None}],
            [{"items": [row, row], "next_page_token": None}],
            [{"items": [], "next_page_token": "next"}, {"items": [], "next_page_token": "next"}],
        ):
            self.client._request.side_effect = pages
            with self.assertRaises(CircleCiApiError):
                await self.client.list_pipeline_workflows(PROJECT_ID)
