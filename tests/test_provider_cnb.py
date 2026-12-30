"""Unit tests for provider_cnb (CNB Cloud) OpenAPI integration, quota parsing, and lifecycle."""

from __future__ import annotations

import sys
from copy import deepcopy
import unittest
from pathlib import Path
from unittest.mock import AsyncMock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from runnermeld_provider_base.abi import DomainExecutionFailed  # noqa: E402
from provider_cnb.client import CnbApiError  # noqa: E402
from provider_cnb.domain import CnbComputeProvider  # noqa: E402
from runnermeld_provider_base.domain import ProviderDomain  # noqa: E402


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
        self.store[record_id] = {"record_id": record_id, "category": category, "data": deepcopy(data)}
        return {"ok": True}

    async def storage_query(self, domain=None, record_id=None, category=None, filter=None, limit=500):
        rows = list(self.store.values())
        if record_id is not None:
            rows = [r for r in rows if r["record_id"] == record_id]
        if category is not None:
            rows = [r for r in rows if r["category"] == category]
        return {"records": deepcopy(rows[:limit])}

    async def storage_delete(self, record_id=None, category=None):
        if record_id is not None:
            self.store.pop(record_id, None)
        return {"ok": True}

    async def notify(self, level, message, title="", details=None):
        self.notifications.append({"level": level, "message": message, "title": title, "details": details or {}})
        return {"ok": True}

    async def request(self, target, message_type, params=None, data=None, timeout=None):
        return {"status": "completed", "data": {"registered": True}}



class ProviderCnbTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.sdk = FakeSdk()
        self.client = unittest.mock.Mock(
            get_charge_quota=AsyncMock(return_value={
                "ci_in_sec": {"free": 576000, "total": 999999},
                "dev_in_sec": {"free": 5760000},
                "dev_gpu_in_sec": {"free": 5760000},
            }),
            get_charge_volume=AsyncMock(return_value={"ci_in_sec": 100, "freeze_ci_in_sec": 100}),
            start_build=AsyncMock(),
        )
        self.make_client = unittest.mock.Mock(return_value=self.client)
        self.provider = CnbComputeProvider(self.sdk, client_factory=self.make_client)
        await self.provider.bootstrap()

    async def configure(self):
        return await self.provider.set_config({
            "operation_id": "setup",
            "values": {"org_slug": "org", "build_repo": "org/runner", "api_token": "test-secret"},
        })

    async def test_public_domain_owns_settings_and_ci_quota(self):
        self.assertIsInstance(self.provider, ProviderDomain)
        for action in ("set_config", "set_enabled", "create_resource", "start_resource",
                       "stop_resource", "acquire_access", "release_resource"):
            self.assertIs(getattr(type(self.provider), action), getattr(ProviderDomain, action))
        self.make_client.assert_not_called()
        result = await self.configure()
        self.assertEqual(result["values"]["api_token"], "")
        self.assertTrue(result["values"]["api_token_configured"])
        await self.provider.reconcile({"quota_only": True})
        self.make_client.assert_called_once_with("https://api.cnb.cool", "test-secret")
        quota, = self.sdk.store["current"]["data"]["dimensions"]
        self.assertEqual(quota["name"], "ci_cpu_core_hours")
        self.assertEqual(quota["runtime_reference"]["remaining_minutes"], 3198)
        self.assertEqual({key for key in self.sdk.store if key.startswith("spec:")},
                         {"spec:linux-x64", "spec:linux-arm64"})
        self.assertTrue(all(not self.sdk.store["spec:linux-" + arch]["data"]["allocatable"]
                            for arch in ("x64", "arm64")))

    async def test_published_shape_uses_fixed_cnb_hardware_and_retains_enablement(self):
        row = self.sdk.store["spec:linux-x64"]["data"]
        row.update(hardware={"cpu_cores": 8, "memory_mb": 16384}, capacity=2, enabled=False)
        await self.provider.reconcile({})
        saved = self.sdk.store["spec:linux-x64"]["data"]
        self.assertEqual(saved["hardware"], {"cpu_cores": 3, "memory_mb": 6144})
        self.assertEqual(saved["capacity"], 1)
        self.assertFalse(saved["enabled"])

    async def test_no_legacy_open_release_or_ssh(self):
        await self.configure()
        for verb in ("create_resource", "release_resource"):
            with self.subTest(verb=verb), self.assertRaises(DomainExecutionFailed) as error:
                await getattr(self.provider, verb)({
                    "operation_id": "legacy", "resource_id": "old", "spec_id": "linux-x64",
                    "client_ref": "legacy", "startup_script": "fixture",
                })
            self.assertEqual(error.exception.payload["error"]["code"], "not_supported")
        self.client.start_build.assert_not_awaited()
        self.assertFalse(any(key.startswith("res:") for key in self.sdk.store))

    async def test_managed_allocation_is_blocked_until_runtime_is_verified(self):
        await self.configure()
        await self.provider.reconcile({})
        with self.assertRaises(DomainExecutionFailed) as error:
            await self.provider.create_resource({
                "runner_contract": 1, "operation_id": "new", "client_ref": "alloc", "spec_id": "linux-x64",
            })
        self.assertEqual(error.exception.payload["error"]["code"], "not_supported")
        self.client.start_build.assert_not_awaited()

    async def test_untrusted_api_base_and_old_settings_are_not_supported(self):
        for values in ({"api_base": "https://example.invalid"}, {"workspace_repo": "org/old"},
                       {"build_repo": "other/project", "org_slug": "org"},
                       {"gpu_hard_remaining_hours": 12}):
            with self.subTest(values=values), self.assertRaises(DomainExecutionFailed):
                await self.provider.set_config({"operation_id": "reject", "values": values})
        self.make_client.assert_not_called()

    async def test_missing_ci_and_provider_error_do_not_use_dev_quota(self):
        await self.configure()
        self.client.get_charge_quota.return_value = {"dev_in_sec": {"free": 5760000}}
        await self.provider.reconcile({})
        self.assertEqual(self.sdk.store["current"]["data"]["status"], "unknown")
        self.client.get_charge_quota.side_effect = CnbApiError("unavailable")
        await self.provider.reconcile({})
        self.assertEqual(self.sdk.store["current"]["data"]["status"], "unknown")
        self.client.start_build.assert_not_awaited()
