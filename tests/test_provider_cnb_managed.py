"""CNB transport and the shared managed Runner contract."""
import asyncio
import json
from dataclasses import replace
from unittest import IsolatedAsyncioTestCase, TestCase
from unittest.mock import AsyncMock, Mock

from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.hazmat.primitives import serialization

from provider_cnb.bootstrap import Binding, controller_key, seal, session_key, unseal
from provider_cnb.client import CnbApiError
from provider_cnb.deployment import HostArtifact
from provider_cnb.domain import CnbComputeProvider
from provider_cnb.managed import free_build_allowed, free_build_window
from runnermeld_provider_base.host_control import read, sign
from runnermeld_provider_base.hosted_runtime import HostedRunner, serve_hosted_runner
from test_provider_cnb import FakeSdk

RESOURCE = "cnb-" + "1" * 32
TARGET = {"url": "https://example.invalid", "name": "rm-test", "labels": ["linux-x64"], "mode": "ephemeral"}
FIXTURE = Binding("org/runner", "a"*40, "build", "pipe", RESOURCE, "start")
PAT = "fixture-controller"
TOKEN = "fixture-registration"


class SealedBootstrapTest(TestCase):
    def test_only_exact_host_binding_and_controller_can_open_envelope(self):
        private = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        public = private.public_key().public_bytes(serialization.Encoding.DER,
                                                   serialization.PublicFormat.SubjectPublicKeyInfo)
        encoded = private.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
                                        serialization.NoEncryption())
        signer = controller_key(PAT, RESOURCE, "start")
        key = session_key(PAT, FIXTURE, TARGET)
        verifier = signer.public_key().public_bytes_raw()
        value = seal(public, signer, binding=FIXTURE, target=TARGET, token=TOKEN, control_key=key)
        self.assertEqual(unseal(value, encoded, verifier, binding=FIXTURE, target=TARGET), (TOKEN, key))
        self.assertNotIn(TOKEN, value)
        cases = [
            (value, verifier, replace(FIXTURE, build="other"), TARGET),
            (value, verifier, replace(FIXTURE, pipeline="other"), TARGET),
            (value, verifier, replace(FIXTURE, revision="b"*40), TARGET),
            (value, verifier, FIXTURE, {**TARGET, "name": "other"}),
            (value, b"x"*32, FIXTURE, TARGET),
            ("A"+value[1:] if value.startswith("B") else "B"+value[1:], verifier, FIXTURE, TARGET),
        ]
        for wire, check, binding, target in cases:
            with self.assertRaises(ValueError):
                unseal(wire, encoded, check, binding=binding, target=target)

    def test_paid_unknown_or_short_quota_does_not_admit_new_host(self):
        volume = {"ci_in_sec": 100, "freeze_ci_in_sec": 100}
        free = 3 * 20 * 60 + 200
        quota = {"ci_in_sec": {"free": free, "total": free}}
        self.assertEqual(free_build_window(quota, volume), 780)
        self.assertEqual(free_build_window(quota, {**volume, "freeze_ci_in_sec": 101}), 480)
        self.assertFalse(free_build_allowed(quota, {"ci_in_sec": free}))
        self.assertFalse(free_build_allowed(quota, {"ci_in_sec": 100, "freeze_ci_in_sec": None}))
        self.assertFalse(free_build_allowed({"ci_in_sec": {"free": free, "total": free+1}}, volume))
        self.assertFalse(free_build_allowed({"ci_in_sec": {"free": free}}, volume))
        self.assertFalse(free_build_allowed({"dev_in_sec": {"free": free, "total": free}}, volume))
        self.assertEqual(free_build_window({"ci_in_sec": {"free": 999999, "total": 999999}}, volume), 43200)

    def test_vendor_timeout_uses_observed_short_and_long_windows(self):
        from provider_cnb.build import render_managed

        def window(minutes):
            quota = {"ci_in_sec": {"free": minutes*180, "total": minutes*180}}
            return free_build_window(quota, {"ci_in_sec": 0})

        for arch in ("x64", "arm64"):
            self.assertIn("timeout: 780s", render_managed("main", arch, host_seconds=window(20)))
            self.assertIn("timeout: 3180s", render_managed("main", arch, host_seconds=window(60)))
            with self.assertRaises(ValueError):
                render_managed("main", arch, host_seconds=43201)


class ManagedCnbFlowTest(IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.sdk = FakeSdk()
        self.keys = {}
        self.cloud = Mock(
            get_charge_quota=AsyncMock(return_value={"ci_in_sec": {"free": 600000, "total": 600000}}),
            get_charge_volume=AsyncMock(return_value={"ci_in_sec": 100}),
            get_branch=AsyncMock(return_value={"commit": {"sha": "a"*40}}),
            start_build=AsyncMock(return_value={"sn": "build", "success": True}),
            get_build_status=AsyncMock(return_value={"status": "running", "pipelinesStatus": {"pipe": {
                "status": "running", "stages": [{"name": "publish-key", "id": "key", "status": "success"}]}}}),
            stop_build=AsyncMock(),
            find_build_receipt=AsyncMock(),
            read_mailbox=AsyncMock(side_effect=lambda r,s,k: self.keys.get(k)),
            write_mailbox=AsyncMock(side_effect=lambda r,s,k,v: self.keys.__setitem__(k, v)),
            delete_mailbox=AsyncMock(side_effect=lambda r,s,k: self.keys.pop(k)),
        )
        self.provider = CnbComputeProvider(self.sdk, lambda *_: self.cloud,
             artifacts={"x64": HostArtifact("x64", "https://example.invalid/x64.zip", "b"*64)})
        self.tasks = []
        self.provider._spawn = lambda coro: self.tasks.append(asyncio.create_task(coro))
        await self.provider.bootstrap()
        await self.provider.set_config({"operation_id": "config",
            "values": {"org_slug": "org", "build_repo": "org/runner", "api_token": PAT}})
        await self.provider.reconcile({})
        created = await self.provider.create_resource({"runner_contract": 1, "spec_id": "linux-x64",
            "client_ref": "allocation", "operation_id": "create"})
        self.rid = created["resource_id"]
        self.claim = {"runner_contract": 1, "resource_id": self.rid, "client_ref": "allocation"}
        self.cloud.start_build.assert_not_awaited()

    async def asyncTearDown(self):
        for task in self.tasks:
            task.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)

    async def test_start_uses_sealed_bootstrap_and_shared_lifecycle_then_releases(self):
        from provider_cnb.host_job import Mailbox
        private = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        self.cloud.get_build_public_key = AsyncMock(return_value=private.public_key().public_bytes(
            serialization.Encoding.DER, serialization.PublicFormat.SubjectPublicKeyInfo))
        request = {**self.claim, "operation_id": "start", "registration_token": TOKEN,
                   "admin_api_token": "fixture-admin", "runner": TARGET}
        await self.provider.start_resource(request)
        await asyncio.wait_for(self.tasks[0], 2)
        self.cloud.start_build.assert_awaited_once()
        env = self.cloud.start_build.call_args.kwargs["env"]
        self.assertNotIn(TOKEN, json.dumps(env))
        self.assertNotIn(TOKEN, json.dumps(self.sdk.store))
        self.assertNotIn("fixture-admin", json.dumps(self.sdk.store))
        binding = replace(FIXTURE, resource=self.rid)
        scope = {"run_id": "build", "resource_id": self.rid, "operation_id": "start"}
        box = Mailbox(self.cloud, binding)
        encoded = private.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
                                        serialization.NoEncryption())
        token, key = unseal(await box.read("bootstrap"), encoded, bytes.fromhex(env["RM_CONTROLLER_PUBLIC"]),
                            binding=binding, target=TARGET)
        runner = Mock()
        runner.identity.return_value = 51
        runner.control.return_value = "running"
        hosted = HostedRunner(runner, TARGET, token)
        native_loop = asyncio.create_task(serve_hosted_runner(
            box, hosted, decode=lambda wire: read(wire, key, **scope, lane="command"),
            encode=lambda seq, phase, rid: sign(key, **scope, lane="fact", sequence=seq, action=phase,
                                                registration_id=rid),
            api_error=CnbApiError, interval=0.001,
            finish=lambda action, phase: action == "launch" and phase == "exited"))
        self.tasks.append(native_loop)
        for _ in range(30):
            await self.provider._observe_managed_once()
            if runner.spawn.call_count:
                break
            await asyncio.sleep(0.005)
        runner.register.assert_called_once_with(TARGET, TOKEN)
        runner.spawn.assert_called_once()
        runner.control.return_value = "exited"
        await asyncio.wait_for(native_loop, 2)
        self.cloud.get_build_status.return_value = {
            "status": "success", "pipelinesStatus": {"pipe": {"status": "success",
                                                               "duration": 160378, "metricDuration": 128936}}}
        self.provider.managed.adapter.lookup_runner = AsyncMock(return_value=None)
        result = await self.provider.release_resource({**self.claim, "operation_id": "release",
                                                       "admin_api_token": "fixture-admin"})
        self.assertEqual(result["state"], "released")
        self.assertEqual(result["runner_runtime"]["cleanup"], "complete")
        record = await self.provider.store.load_resource(self.rid)
        self.assertEqual(record["compute_usage"], {"source": "cnb_pipeline_metric_duration", "duration_ms": 128936})
        # Simulate a previously released row missing usage and exercise the same provider reconcile route.
        record.pop("compute_usage")
        await self.provider.store.save_resource(record)
        self.assertEqual((await self.provider.reconcile({"backfill_compute_usage": True}))["compute_usage_backfilled"], 1)
        self.assertEqual((await self.provider.reconcile({"backfill_compute_usage": True}))["compute_usage_backfilled"], 0)
        self.assertEqual((await self.provider.store.load_resource(self.rid))["compute_usage"]["duration_ms"], 128936)
        self.assertEqual(self.keys, {})
        self.cloud.stop_build.assert_not_awaited()

    async def test_unknown_submit_is_not_replayed_and_prestart_release_claims_exact_receipt(self):
        self.cloud.start_build.side_effect = CnbApiError("timeout", outcome_unknown=True, retryable=True)
        request = {**self.claim, "operation_id": "start", "registration_token": TOKEN,
                   "admin_api_token": "fixture-admin", "runner": TARGET}
        await self.provider.start_resource(request)
        await self.provider.start_resource(request)
        self.cloud.start_build.assert_awaited_once()
        await self.provider.stop_resource({**self.claim, "mode": "graceful", "operation_id": "stop"})
        release = {**self.claim, "operation_id": "release", "admin_api_token": "fixture-admin"}
        self.cloud.find_build_receipt.return_value = None
        unknown = await self.provider.release_resource(release)
        self.assertNotEqual(unknown["state"], "released")
        self.cloud.stop_build.assert_not_awaited()
        self.cloud.find_build_receipt.return_value = "build"
        first = await self.provider.release_resource(release)
        self.assertNotEqual(first["state"], "released")
        self.cloud.stop_build.assert_awaited_once_with("org/runner", "build")
        self.cloud.get_build_status.return_value = {
            "status": "cancelled", "pipelinesStatus": {"pipe": {"status": "cancelled"}}}
        final = await self.provider.release_resource(release)
        self.assertEqual(final["state"], "released")
        self.assertEqual(final["runner_runtime"]["cleanup"], "none")
        self.assertEqual(self.cloud.find_build_receipt.await_count, 2)
        self.cloud.write_mailbox.assert_not_awaited()

    async def test_crash_before_dispatch_fence_reclaims_without_search_or_submit(self):
        from copy import deepcopy
        from unittest.mock import patch

        store = self.provider.store
        save = store.save_resource

        async def crash_at_fence(row):
            if row.get("cnb_run", {}).get("submission") == "pending":
                raise RuntimeError("controller stopped before dispatch fence")
            return await save(deepcopy(row))

        with patch.object(store, "save_resource", side_effect=crash_at_fence):
            with self.assertRaisesRegex(RuntimeError, "before dispatch fence"):
                await self.provider.start_resource({**self.claim, "operation_id": "start",
                    "registration_token": TOKEN, "admin_api_token": "fixture-admin", "runner": TARGET})
        await self.provider.stop_resource({**self.claim, "operation_id": "stop", "mode": "graceful"})
        result = await self.provider.release_resource({**self.claim, "operation_id": "release"})
        self.assertEqual(result["state"], "released")
        self.assertEqual(result["runner_runtime"]["cleanup"], "none")
        self.cloud.start_build.assert_not_awaited()
        self.cloud.find_build_receipt.assert_not_awaited()

    async def test_confirmed_absence_completes_cleanup_without_deleting_any_runner(self):
        from unittest.mock import patch

        self.cloud.get_build_public_key = AsyncMock(return_value=rsa.generate_private_key(
            public_exponent=65537, key_size=2048).public_key().public_bytes(
                serialization.Encoding.DER, serialization.PublicFormat.SubjectPublicKeyInfo))
        await self.provider.start_resource({**self.claim, "operation_id": "start",
                    "registration_token": TOKEN, "admin_api_token": "fixture-admin", "runner": TARGET})
        await asyncio.wait_for(self.tasks[0], 2)
        self.assertTrue(self.keys)
        await self.provider.stop_resource({**self.claim, "operation_id": "stop", "mode": "graceful"})
        self.cloud.get_build_status.return_value = {
            "status": "cancelled", "pipelinesStatus": {"pipe": {"status": "cancelled"}}}
        release = {**self.claim, "operation_id": "release", "admin_api_token": "fixture-admin"}
        adapter = self.provider.managed.adapter
        adapter.lookup_runner = AsyncMock()
        adapter.delete_runner = AsyncMock()
        with patch("provider_cnb.managed.recover_owned_instance", return_value=None):
            done = await self.provider.release_resource(release)
        self.assertEqual(done["state"], "released")
        self.assertEqual(done["runner_runtime"]["cleanup"], "complete")
        self.assertNotIn("gitea_runner_id", done["runner_runtime"])
        self.assertFalse(self.keys)
        adapter.lookup_runner.assert_not_awaited()
        adapter.delete_runner.assert_not_awaited()

    async def test_registration_fact_lost_recovers_exact_runner_after_compute_end(self):
        from unittest.mock import patch
        from provider_cnb.build import ownership_label

        adapter = self.provider.managed.adapter
        self.cloud.get_build_public_key = AsyncMock(return_value=rsa.generate_private_key(
            public_exponent=65537, key_size=2048).public_key().public_bytes(
                serialization.Encoding.DER, serialization.PublicFormat.SubjectPublicKeyInfo))
        await self.provider.start_resource({**self.claim, "operation_id": "start",
                    "registration_token": TOKEN, "admin_api_token": "fixture-admin", "runner": TARGET})
        await asyncio.wait_for(self.tasks[0], 2)
        self.assertTrue(self.keys)
        await self.provider.stop_resource({**self.claim, "operation_id": "stop", "mode": "graceful"})
        self.cloud.get_build_status.return_value = {
            "status": "cancelled", "pipelinesStatus": {"pipe": {"status": "cancelled"}}}
        release = {**self.claim, "operation_id": "release", "admin_api_token": "fixture-admin"}
        adapter.lookup_runner = AsyncMock(return_value={"busy": False, "status": "offline"})
        adapter.delete_runner = AsyncMock()
        with patch("provider_cnb.managed.recover_owned_instance", side_effect=[OSError("inventory incomplete"), 51]) as recover:
            pending = await self.provider.release_resource(release)
            self.assertEqual(pending["state"], "released")
            self.assertEqual(pending["runner_runtime"]["cleanup"], "pending")
            self.assertTrue(self.keys)
            adapter.delete_runner.assert_not_awaited()
            done = await self.provider.release_resource(release)
            self.assertEqual(done["runner_runtime"]["cleanup"], "complete")
            recover.assert_called_with(TARGET, "fixture-admin", ownership_label(self.rid))
        adapter.delete_runner.assert_awaited_once_with(TARGET, "fixture-admin", 51)
        self.assertFalse(self.keys)
