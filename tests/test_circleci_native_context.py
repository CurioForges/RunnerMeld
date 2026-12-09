import unittest
from unittest.mock import AsyncMock
from provider_circleci.client import CircleCiApiError, CircleCiClient

ORG = "01cf8f09-1819-4a78-a10d-61d8c0fd4152"
CTX = "81d9b031-41a8-47d3-b6d6-5f1922457791"
PROJECT = "384dc54e-a3d0-4740-ad91-1e5c41f85db9"
RUN = "8bdb88e1-eb80-4538-aa07-7b021c90b39b"
NAME = "runnermeld-ci-" + "a" * 32
BRANCH = "dot/host"


class ContextTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.client = CircleCiClient("https://circleci.com/api/v2", "not-a-real-token")
        self.client._request = AsyncMock()

    async def test_binds_one_run_not_just_branch_and_disallows_ssh(self):
        self.client._request.side_effect = [{"items": []}, {}, {}, {"items": [
            {"restriction_type": "project", "restriction_value": PROJECT},
            {"restriction_type": "expression", "restriction_value":
             f'pipeline.id == "{RUN}" and pipeline.git.branch == "{BRANCH}" and not job.ssh.enabled'},
        ]}]
        await self.client.bind_host_context(CTX, PROJECT, RUN, BRANCH)
        calls = self.client._request.await_args_list
        self.assertEqual([call.args[0] for call in calls], ["GET", "POST", "POST", "GET"])
        self.assertTrue(all(call.args[1] == f"/context/{CTX}/restrictions" for call in calls))

    async def test_native_default_group_does_not_replace_exact_restrictions(self):
        group = {"restriction_type": "group", "restriction_value": ORG}
        expression = {"restriction_type": "expression", "restriction_value":
                      f'pipeline.id == "{RUN}" and pipeline.git.branch == "{BRANCH}" and not job.ssh.enabled'}
        self.client._request.side_effect = [{"items": [group]}, {}, {}, {"items": [
            group, expression, {"restriction_type": "project", "restriction_value": PROJECT}
        ]}]
        await self.client.bind_host_context(CTX, PROJECT, RUN, BRANCH, org_id=ORG)

    async def test_unexpected_policy_fails_closed_without_write(self):
        self.client._request.return_value = {"items": [
            {"restriction_type": "expression", "restriction_value": "true"}]}
        with self.assertRaises(CircleCiApiError):
            await self.client.bind_host_context(CTX, PROJECT, RUN, BRANCH)
        self.client._request.assert_awaited_once_with("GET", f"/context/{CTX}/restrictions")

    async def test_secret_write_failure_never_echoes_vendor_body(self):
        self.client._request.side_effect = CircleCiApiError("example bootstrap credential", status_code=400)
        with self.assertRaises(CircleCiApiError) as failure:
            await self.client.set_host_context_secret(CTX, "example bootstrap credential")
        self.assertEqual(failure.exception.status_code, 400)
        self.assertNotIn("example bootstrap credential", str(failure.exception))

    async def test_delete_verifies_absence_via_exact_org_listing(self):
        self.client._request.side_effect = [
            {"data": [{"id": CTX, "attributes": {"name": NAME}}]},
            {"message": "Context deleted"},
            {"data": []},
        ]
        await self.client.remove_host_context(ORG, NAME, CTX)
        self.assertEqual([call.args for call in self.client._request.await_args_list],
                         [("GET", "/contexts"), ("DELETE", f"/context/{CTX}"), ("GET", "/contexts")])

    async def test_never_delete_different_context(self):
        self.client._request.return_value = {"data": [{"id": RUN, "attributes": {"name": NAME}}]}
        with self.assertRaises(CircleCiApiError):
            await self.client.remove_host_context(ORG, NAME, CTX)
        self.client._request.assert_awaited_once()
