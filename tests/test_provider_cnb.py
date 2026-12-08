"""Unit tests for provider_cnb (CNB Cloud) OpenAPI integration, quota parsing, and lifecycle."""

from __future__ import annotations

import asyncio
import sys
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from atelier_sdk import DomainExecutionFailed  # noqa: E402
from provider_cnb.client import CnbApiError, parse_ssh_command  # noqa: E402
from provider_cnb.domain import CnbComputeProvider  # noqa: E402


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

    async def storage_query(self, domain=None, record_id=None, category=None, filter=None, limit=500):
        rows = list(self.store.values())
        if record_id is not None:
            rows = [r for r in rows if r["record_id"] == record_id]
        if category is not None:
            rows = [r for r in rows if r["category"] == category]
        return {"records": rows[:limit]}

    async def storage_delete(self, record_id=None, category=None):
        if record_id is not None:
            self.store.pop(record_id, None)
        return {"ok": True}

    async def notify(self, level, message, title="", details=None):
        self.notifications.append({"level": level, "message": message, "title": title, "details": details or {}})
        return {"ok": True}

    async def request(self, target, message_type, params=None, data=None, timeout=None):
        return {"status": "completed", "data": {"registered": True}}


class FakeCnbClient:
    def __init__(self, api_base: str, api_token: str) -> None:
        self.api_base = api_base
        self.api_token = api_token
        self.calls: list[tuple] = []
        self.quota_resp = {
            "dev_in_sec": {"free": 1600 * 3600, "total": 1600 * 3600},
            "dev_gpu_in_sec": {"free": 1600 * 3600, "total": 1600 * 3600},
        }
        self.volume_resp = {
            "dev_in_sec": 200 * 3600,
            "freeze_dev_in_sec": 10 * 3600,
            "dev_gpu_in_sec": 1580 * 3600,
            "freeze_dev_gpu_in_sec": 0,
        }
        self.started_sn = "cnb-sn-9988"

    async def get_charge_quota(self, org_slug: str):
        self.calls.append(("get_charge_quota", org_slug))
        return self.quota_resp

    async def get_charge_volume(self, org_slug: str, month: str | None = None):
        self.calls.append(("get_charge_volume", org_slug))
        return self.volume_resp

    async def list_workspaces(self, *, slug=None, status=None, page_size=100):
        self.calls.append(("list_workspaces", slug))
        return [{"sn": self.started_sn, "status": "running", "slug": slug}]

    async def workspace_inventory(self, repo_slug: str, branch: str):
        return []

    async def get_branch(self, repo_slug: str, branch: str):
        self.calls.append(("get_branch", repo_slug, branch))
        return {"name": f"refs/heads/{branch}", "commit": {"sha": "a" * 40}}

    async def start_workspace(self, repo_slug: str, branch: str = "main"):
        self.calls.append(("start_workspace", repo_slug, branch))
        return {"sn": self.started_sn, "buildLogUrl": "https://cnb.cool/logs/9988"}

    async def get_workspace_detail(self, repo_slug: str, sn: str):
        self.calls.append(("get_workspace_detail", repo_slug, sn))
        return {
            "ssh": "ssh cnb.9988@ssh.cnb.cool -p 2222",
            "remoteSsh": "ssh://cnb.9988@ssh.cnb.cool:2222/workspace",
        }

    async def stop_workspace(self, sn: str):
        self.calls.append(("stop_workspace", sn))
        return {"sn": sn, "message": "stopped"}

    async def release_workspace(self, repo_slug, branch, sn):
        await self.delete_workspace(sn)
        return True

    async def delete_workspace(self, sn: str):
        self.calls.append(("delete_workspace", sn))
        return {"code": 0, "message": "deleted"}


class ProviderCnbTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.sdk = FakeSdk()
        self.clients: list[FakeCnbClient] = []

        def factory(api_base: str, api_token: str) -> FakeCnbClient:
            c = FakeCnbClient(api_base, api_token)
            self.clients.append(c)
            return c

        self.provider = CnbComputeProvider(self.sdk, client_factory=factory)
        await self.provider.bootstrap()

    def test_parse_ssh_command(self):
        acc = parse_ssh_command("ssh cnb.abc123@ssh.cnb.cool -p 2222")
        self.assertEqual(acc["protocol"], "ssh")
        self.assertEqual(acc["user"], "cnb.abc123")
        self.assertEqual(acc["host"], "ssh.cnb.cool")
        self.assertEqual(acc["port"], 2222)

    async def test_unconfigured_blocks_allocation_then_config_reconciles_authoritative_quota(self):
        # Unconfigured provider starts degraded with no specs until real free quotas are discovered
        specs_before = {k: v for k, v in self.sdk.store.items() if k.startswith("spec:")}
        self.assertEqual(specs_before, {})
        self.assertEqual(self.sdk.store["state"]["data"]["status"], "degraded")

        res = await self.provider.set_config(
            {
                "operation_id": "op-cnb-cfg-1",
                "values": {
                    "org_slug": "curioforge",
                    "workspace_repo": "curioforge/runner-env",
                    "api_token": "cnb_tok_secret9876",
                },
            }
        )
        # Token redacted on read-back
        self.assertEqual(res["values"]["api_token"], "")
        self.assertTrue(res["values"]["api_token_configured"])
        self.assertEqual(res["values"]["api_token_hint"], "••••9876")

        # Authoritative quota reconciled from CNB (1600 - 210 = 1390 core_hour remaining)
        quota = self.sdk.store["current"]["data"]
        self.assertEqual(quota["status"], "authoritative")
        cpu_dim = next(d for d in quota["dimensions"] if d["name"] == "dev_cpu_core_hours")
        self.assertEqual(cpu_dim["limit"], 1600.0)
        self.assertEqual(cpu_dim["used"], 210.0)
        self.assertEqual(cpu_dim["remaining"], 1390.0)
        self.assertEqual(cpu_dim["spec_ids"], ["linux-arm64", "linux-x64"])
        self.assertTrue(self.sdk.store["spec:linux-x64"]["data"]["allocatable"])
        self.assertTrue(self.sdk.store["spec:linux-arm64"]["data"]["allocatable"])
        self.assertEqual(self.sdk.store["state"]["data"]["status"], "ready")

        # Leaving api_token blank preserves existing secret
        await self.provider.set_config({"operation_id": "op-cnb-cfg-2", "values": {"api_token": ""}})
        self.assertEqual(self.sdk.store["global"]["data"]["api_token"], "cnb_tok_secret9876")

    async def test_workspace_create_ready_access_and_release(self):
        await self.provider.set_config(
            {
                "operation_id": "op-cnb-init",
                "values": {
                    "org_slug": "curioforge",
                    "workspace_repo": "curioforge/runner-env",
                    "api_token": "cnb_tok_live1234",
                },
            }
        )
        created = await self.provider.create_resource(
            {"operation_id": "op-cr-1", "client_ref": "alloc-cnb-1", "spec_id": "linux-x64"}
        )
        res_id = created["resource_id"]
        self.assertEqual(created["provider_instance_ref"], "cnb-sn-9988")
        self.assertEqual(self.sdk.store["spec:linux-x64"]["data"]["active_count"], 1)

        # Reconcile promotes creating -> ready based on CNB workspace list
        await self.provider.reconcile({"quota_only": False})
        self.assertEqual(self.sdk.store[f"res:{res_id}"]["data"]["state"], "ready")

        acc = await self.provider.acquire_access({"resource_id": res_id})
        self.assertEqual(acc["access"]["host"], "ssh.cnb.cool")
        self.assertEqual(acc["access"]["port"], 2222)

        release = {"operation_id": "op-rel-1", "resource_id": res_id}
        with patch.object(FakeCnbClient, "delete_workspace", side_effect=CnbApiError("HTTP 503", retryable=True)):
            with self.assertRaises(DomainExecutionFailed):
                await self.provider.release_resource(release)
        self.assertEqual(self.sdk.store[f"res:{res_id}"]["data"]["state"], "releasing")
        self.assertEqual(self.sdk.store["spec:linux-x64"]["data"]["active_count"], 1)
        self.assertNotIn("op:op-rel-1", self.sdk.store)

        rel = await self.provider.release_resource(release)
        self.assertEqual(rel["state"], "released")
        self.assertEqual(self.sdk.store["spec:linux-x64"]["data"]["active_count"], 0)
        self.assertTrue(any(c[0] == "delete_workspace" for client in self.clients for c in client.calls))

        # Ephemeral spec rejects start_resource
        with self.assertRaises(DomainExecutionFailed) as ctx:
            await self.provider.start_resource({"resource_id": res_id})
        self.assertEqual(ctx.exception.payload["error"]["code"], "invalid_request")


    async def test_build_requires_its_own_free_allowance_and_keeps_its_branch(self):
        await self.provider.set_config({
            "operation_id": "op-config-buckets",
            "values": {"org_slug": "org", "workspace_repo": "org/runner", "api_token": "fixture_token"},
        })
        req = {"operation_id": "op-build-bucket", "client_ref": "alloc-build-bucket",
               "spec_id": "linux-arm64", "startup_script": "true"}

        with patch.object(FakeCnbClient, "start_build", new=AsyncMock(), create=True) as start:
            with self.assertRaises(DomainExecutionFailed):
                await self.provider.create_resource(req)
            start.assert_not_awaited()

        quota = {**self.clients[-1].quota_resp, "ci_in_sec": {"free": 576000, "total": 576000}}
        usage = {**self.clients[-1].volume_resp, "ci_in_sec": 0}
        req = {**req, "operation_id": "op-build-valid", "client_ref": "alloc-build-valid"}
        with patch.object(FakeCnbClient, "get_charge_quota", new=AsyncMock(return_value=quota)), \
             patch.object(FakeCnbClient, "get_charge_volume", new=AsyncMock(return_value=usage)), \
             patch.object(FakeCnbClient, "start_build", new=AsyncMock(return_value={"sn": "build-1"}), create=True) as start:
            created = await self.provider.create_resource(req)
            self.assertEqual(start.await_args.kwargs["branch"], "main")
            self.assertEqual(start.await_args.kwargs["sha"], "a" * 40)
            self.assertEqual(created["state"], "creating")
            self.assertIn("cnb:arch:arm64:v8", start.await_args.kwargs["config_yaml"])
            self.assertIn("cpus: 3", start.await_args.kwargs["config_yaml"])
        self.assertEqual(self.sdk.store[f"res:{created['resource_id']}"]["data"]["mode"], "build")

    async def test_missing_workspace_branch_never_calls_start(self):
        await self.provider.set_config({
            "operation_id": "op-config-branch",
            "values": {"org_slug": "org", "workspace_repo": "org/runner", "api_token": "fixture_token"},
        })
        request = {"operation_id": "op-missing-branch", "client_ref": "alloc-missing-branch", "spec_id": "linux-arm64"}
        with patch.object(FakeCnbClient, "get_branch", new=AsyncMock(side_effect=CnbApiError("CNB branch not found", status_code=404))) as branch, \
             patch.object(FakeCnbClient, "start_workspace", new=AsyncMock()) as start:
            with self.assertRaises(DomainExecutionFailed) as err:
                await self.provider.create_resource(request)
            self.assertFalse(err.exception.payload["error"]["details"]["outcome_unknown"])
            branch.assert_awaited_once_with("org/runner", "arm64")
            start.assert_not_awaited()

    async def test_existing_workspace_is_not_reopened(self):
        await self.provider.set_config({
            "operation_id": "op-config-existing",
            "values": {"org_slug": "org", "workspace_repo": "org/runner", "api_token": "fixture_token"},
        })
        request = {"operation_id": "op-existing", "client_ref": "alloc-existing", "spec_id": "linux-x64"}
        with patch.object(FakeCnbClient, "workspace_inventory", new=AsyncMock(return_value=[{"branch": "main", "status": "closed"}])), \
             patch.object(FakeCnbClient, "start_workspace", new=AsyncMock()) as start:
            with self.assertRaises(DomainExecutionFailed):
                await self.provider.create_resource(request)
            start.assert_not_awaited()

    async def test_workspace_without_new_sn_is_not_adopted_or_confirmed_released(self):
        await self.provider.set_config({
            "operation_id": "op-config-workspace",
            "values": {"org_slug": "org", "workspace_repo": "org/runner", "api_token": "fixture_token"},
        })
        req = {"operation_id": "op-no-sn", "client_ref": "alloc-no-sn", "spec_id": "linux-x64"}
        with patch.object(FakeCnbClient, "start_workspace", new=AsyncMock(return_value={"url": "https://example.invalid"})) as start:
            with self.assertRaises(DomainExecutionFailed) as err:
                await self.provider.create_resource(req)
            self.assertTrue(err.exception.payload["error"]["details"]["outcome_unknown"])
            result = await self.provider.create_resource(req)
            self.assertEqual(result["state"], "uncertain")
            start.assert_awaited_once()
        with patch.object(FakeCnbClient, "delete_workspace", new=AsyncMock()) as delete:
            with self.assertRaises(DomainExecutionFailed):
                await self.provider.release_resource({"operation_id": "op-no-sn-release", "resource_id": result["resource_id"]})
            delete.assert_not_awaited()

    async def test_release_build_already_ended_checks_authoritative_status(self):
        await self.provider.set_config({
            "operation_id": "op-cnb-build-config",
            "values": {"org_slug": "curioforge", "workspace_repo": "curioforge/runner-env",
                       "api_token": "fixture_token"},
        })
        await self.sdk.storage_insert(
            "res:build",
            "resource",
            {
                "resource_id": "build", "spec_id": "linux-x64", "state": "ready",
                "mode": "build", "provider_instance_ref": "fixture-sn",
            },
            upsert=True,
        )
        request = {"operation_id": "op-cnb-build-release", "resource_id": "build"}
        wrong_status = CnbApiError("STOP_FAIL_WRONG_STATUS", status_code=422)
        with patch.object(FakeCnbClient, "stop_build", create=True, side_effect=wrong_status):
            with patch.object(FakeCnbClient, "get_build_status", new=AsyncMock(return_value={"status": "running"}), create=True):
                with self.assertRaises(DomainExecutionFailed):
                    await self.provider.release_resource(request)
            self.assertEqual(self.sdk.store["res:build"]["data"]["state"], "releasing")
            with patch.object(FakeCnbClient, "get_build_status", new=AsyncMock(return_value={"status": "success", "pipelinesStatus": {"p": {"status": "success"}}}), create=True):
                result = await self.provider.release_resource(request)
        self.assertEqual(result["state"], "released")


if __name__ == "__main__":
    unittest.main()
