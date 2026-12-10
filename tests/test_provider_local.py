"""Unit tests for provider_local (self-hosted/LAN) slot allocation and host auto-detection."""

from __future__ import annotations

import asyncio
import json
import sys
import threading
import time
import unittest
from copy import deepcopy
from tempfile import TemporaryDirectory
from unittest.mock import AsyncMock, Mock, patch
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from atelier_sdk import DomainExecutionFailed  # noqa: E402
from provider_local.domain import LocalComputeProvider  # noqa: E402
from provider_local.ssh_docker import SshDockerRuntime  # noqa: E402


class SshDockerRuntimeTests(unittest.TestCase):
    def test_register_sends_secrets_only_over_authenticated_ssh_stdin(self):
        host = SshDockerRuntime("debian", "/opt/host", "loc-01234567", "test:bookworm", "0" * 64)
        target = {"name": "once", "url": "https://gitea.invalid", "labels": ["local"], "mode": "ephemeral"}
        with patch("provider_local.ssh_docker.subprocess.run", return_value=Mock(stdout="")) as call:
            host.register(target, "test-registration-secret")
        args, kwargs = call.call_args
        self.assertIn("StrictHostKeyChecking=yes", args[0])
        self.assertEqual(args[0][-2], "debian")
        self.assertNotIn("test-registration-secret", str(args))
        self.assertEqual(json.loads(kwargs["input"]), {"target": target, "registration_token": "test-registration-secret"})
        self.assertNotIn("docker ", args[0][-1])  # Docker jobs are native Runner responsibility.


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

    async def storage_delete(self, record_id=None, category=None):
        if record_id is not None:
            self.store.pop(record_id, None)
        return {"ok": True}

    async def storage_query(self, domain=None, record_id=None, category=None, filter=None, limit=500):
        rows = list(self.store.values())
        if record_id is not None:
            rows = [r for r in rows if r["record_id"] == record_id]
        if category is not None:
            rows = [r for r in rows if r["category"] == category]
        return {"records": deepcopy(rows[:limit])}

    async def notify(self, level, message, title="", details=None):
        self.notifications.append({"level": level, "message": message, "title": title, "details": details or {}})
        return {"ok": True}

    async def request(self, target, message_type, params=None, data=None, timeout=None):
        return {"status": "completed", "data": {"registered": True}}


class ProviderLocalTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.sdk = FakeSdk()
        self.provider = LocalComputeProvider(self.sdk)
        await self.provider.bootstrap()

    async def test_managed_release_uses_exact_exit_and_keeps_cleanup_independent(self):
        with TemporaryDirectory() as tmp:
            fake = Path(tmp) / "test-binary"
            fake.touch()
            await self.provider.set_config({"values": {"runner_binary": str(fake), "runner_supervisor": str(fake)}})
            sid = (await self.provider.get_redacted_config())["values"]["spec_capacities"][0]["spec_id"]
            create = {"runner_contract": 1, "operation_id": "c1", "client_ref": "alloc-1", "spec_id": sid}
            reserved = await self.provider.create_resource(create)
            rid = reserved["resource_id"]
            base = {"runner_contract": 1, "client_ref": "alloc-1", "resource_id": rid}
            stop = {**base, "operation_id": "s1", "mode": "graceful"}
            release = {**base, "operation_id": "r1"}
            res = await self.provider.store.load_resource(rid)
            res["runner_runtime"].update({"phase": "start_authorized", "cleanup": "pending",
                "target": {"name":"rm-probe", "url":"https://git.example"}, "gitea_runner_id": 41})
            await self.provider.store.save_resource(res)
            host = Mock()
            host.control.side_effect = lambda action: {"inspect": "unverified", "fence": "false", "graceful": ""}[action]
            with patch.object(self.provider.managed.adapter, "host", return_value=host):
                self.assertEqual((await self.provider.release_resource(release))["state"], "ready")
                with self.assertRaises(DomainExecutionFailed):
                    await self.provider.release_resource({**release, "client_ref": "not-owner"})
                with self.assertRaises(DomainExecutionFailed):
                    await self.provider.release_resource({"resource_id": rid, "operation_id": "legacy"})
                await self.provider.stop_resource(stop)
                self.assertEqual((await self.provider.create_resource(create))["resource_id"], rid)
                with self.assertRaises(DomainExecutionFailed):
                    await self.provider.stop_resource({**stop, "mode": "hard_limit"})
                host.control.side_effect = lambda action: {"inspect": "exited"}[action]
                closed = await self.provider.release_resource(release)
                self.assertEqual(closed["state"], "released")
                self.assertEqual(closed["runner_runtime"]["cleanup"], "pending")
                self.assertEqual((await self.provider.create_resource(create))["resource_id"], rid)
                self.assertEqual(self.sdk.store[f"spec:{sid}"]["data"]["active_count"], 0)

    async def test_pending_cleanup_replay_does_not_republish_or_notify(self):
        with TemporaryDirectory() as tmp:
            binary = Path(tmp) / "binary"
            binary.touch()
            await self.provider.set_config({"values":{
                "runner_binary": str(binary), "runner_supervisor": str(binary)}})
            sid = (await self.provider.get_redacted_config())["values"]["spec_capacities"][0]["spec_id"]
            base = {"runner_contract":1, "client_ref":"a", "spec_id":sid}
            row = await self.provider.create_resource({**base, "operation_id":"create"})
            rid = row["resource_id"]
            persisted = await self.provider.store.load_resource(rid)
            persisted["runner_runtime"].update({"phase":"exited", "cleanup":"pending",
                "target":{"url":"http://localhost","name":"fixture"}, "gitea_runner_id":42})
            await self.provider.store.save_resource(persisted)
            host = Mock()
            host.identity.return_value = 42
            host.work = Path(tmp)
            release = {**base, "resource_id":rid, "operation_id":"release", "admin_api_token":"lab"}
            notify = AsyncMock()
            with patch.object(self.provider, "_notify_changed", notify), patch.object(
                    self.provider.store, "publish_supply", wraps=self.provider.store.publish_supply) as publish, patch.object(
                    self.provider.managed.adapter, "host", return_value=host), patch(
                    "provider_local.adapter.gitea_runner", return_value={"status":"online","busy":True}) as gitea:
                closed = await self.provider.release_resource(release)
                self.assertEqual(closed["state"], "released")
                for _ in range(3):
                    self.assertEqual((await self.provider.release_resource(release))["runner_runtime"]["cleanup"], "pending")
                self.assertEqual(notify.await_count, 1)
                self.assertEqual(publish.await_count, 1)
                gitea.return_value = None  # Gitea auto-cleaned the identity.
                self.assertEqual((await self.provider.release_resource(release))["runner_runtime"]["cleanup"], "complete")
                self.assertEqual(notify.await_count, 2)
                self.assertEqual(publish.await_count, 1)

    async def test_slow_start_does_not_block_other_resource_or_config(self):
        with TemporaryDirectory() as tmp:
            executable = Path(tmp) / "binary"
            executable.touch()
            await self.provider.set_config({"values":{
                "runner_binary": str(executable), "runner_supervisor": str(executable)}})
            sid = (await self.provider.get_redacted_config())["values"]["spec_capacities"][0]["spec_id"]
            bases = []
            for name in ("existing", "slow"):
                base = {"runner_contract":1, "client_ref":name, "spec_id":sid}
                row = await self.provider.create_resource({**base, "operation_id":f"create-{name}"})
                bases.append({**base, "resource_id":row["resource_id"]})
            existing, incoming = bases
            row = await self.provider.store.load_resource(existing["resource_id"])
            row["runner_runtime"].update({"phase":"running", "cleanup":"none"})
            await self.provider.store.save_resource(row)
            entered = threading.Event()
            allow = threading.Event()
            controls = []
            host = Mock()
            host.identity.return_value = 42
            host.work = Path(tmp)
            other_host = Mock()
            other_host.control.side_effect = lambda op: controls.append(op) or "exited"
            def slow(*_args):
                entered.set()
                if not allow.wait(5):
                    raise AssertionError("fixture never released preparation")
                return Mock()
            host.spawn.side_effect = slow
            target = {"mode":"ephemeral", "url":"http://localhost", "name":"fixture", "labels":[sid]}
            with patch.object(self.provider.managed.adapter, "host", side_effect=lambda _c, r:
                    host if r["resource_id"] == incoming["resource_id"] else other_host), patch(
                    "provider_local.adapter.gitea_runner", return_value={"busy":False}):
                task = asyncio.create_task(self.provider.start_resource({**incoming, "operation_id":"start-slow",
                    "runner":target, "admin_api_token":"lab", "registration_token":"lab"}))
                try:
                    assert await asyncio.to_thread(entered.wait, 3)
                    started = time.monotonic()
                    config, stopped = await asyncio.wait_for(asyncio.gather(
                        self.provider.get_redacted_config(), self.provider.stop_resource(
                            {**existing, "operation_id":"stop-existing", "mode":"graceful"})), timeout=1)
                    released = await asyncio.wait_for(self.provider.release_resource(
                        {**existing, "operation_id":"release-existing"}), timeout=1)
                    self.assertLess(time.monotonic()-started, 1)
                    self.assertTrue(config["values"]["enabled"])
                    self.assertEqual(stopped["runner_runtime"]["phase"], "exited")
                    self.assertEqual(released["state"], "released")
                    self.assertEqual(controls, ["inspect"])
                    self.assertFalse(task.done())
                finally:
                    allow.set()
                    first = await task
                self.assertEqual(first["runner_runtime"]["gitea_runner_id"], 42)
                again = await self.provider.start_resource({**incoming, "operation_id":"start-slow",
                    "runner":target, "admin_api_token":"lab", "registration_token":"lab"})
                self.assertEqual(again["runner_runtime"]["gitea_runner_id"], 42)
                host.register.assert_called_once()
                host.spawn.assert_called_once()

    async def test_config_does_not_remove_a_spec_when_projection_is_stale(self):
        sid = (await self.provider.get_redacted_config())["values"]["spec_capacities"][0]["spec_id"]
        await self.provider.create_resource({"operation_id": "reserve", "client_ref": "a", "spec_id": sid})
        # A committed resource can be newer than the derived supply snapshot.
        self.sdk.store[f"spec:{sid}"]["data"]["active_count"] = 0
        with self.assertRaises(DomainExecutionFailed) as caught:
            await self.provider.set_config({"values": {"spec_capacities": [{"spec_id": "replacement", "capacity": 1}]}})
        self.assertEqual(caught.exception.payload["error"]["code"], "conflict")
        self.assertIn(f"spec:{sid}", self.sdk.store)

    async def test_invalid_spec_updates_do_not_write_or_restore_default_capacity(self):
        before = deepcopy(self.sdk.store)
        spec = {"spec_id":"one","capacity":1}
        for bad in ([], [spec, spec], [{**spec,"enabled":"false"}],
                    [{**spec,"capacity":float("inf")}], [{**spec,"capacity":float("nan")}]):
            with self.subTest(bad=bad), self.assertRaises(DomainExecutionFailed) as caught:
                await self.provider.set_config({"values":{"spec_capacities":bad}})
            self.assertEqual(caught.exception.payload["error"]["code"], "invalid_request")
            self.assertEqual(self.sdk.store, before)
        await self.provider.set_config({"values":{"spec_capacities":[{**spec,"enabled":False}]}})
        await self.provider.bootstrap()
        values = (await self.provider.get_redacted_config())["values"]["spec_capacities"]
        self.assertEqual([(r["spec_id"],r["enabled"]) for r in values], [("one",False)])

    async def test_reservation_replay_repairs_partial_projection_without_reallocating(self):
        with TemporaryDirectory() as tmp:
            binary = Path(tmp) / "binary"
            binary.touch()
            await self.provider.set_config({"values": {
                "runner_binary": str(binary), "runner_supervisor": str(binary),
            }})
            sid = (await self.provider.get_redacted_config())["values"]["spec_capacities"][0]["spec_id"]
            data = {"runner_contract": 1, "operation_id": "reserve-after-interrupt",
                    "client_ref": "one-owner", "spec_id": sid}
            persist = self.sdk.storage_insert

            async def fail_before_projection(record_id, category, value, upsert=True):
                if record_id == "current":
                    raise RuntimeError("lost projection")
                return await persist(record_id, category, value, upsert)

            with patch.object(self.sdk, "storage_insert", side_effect=fail_before_projection):
                with self.assertRaisesRegex(RuntimeError, "lost projection"):
                    await self.provider.create_resource(data)
            records = await self.provider.store.load_resources()
            self.assertEqual(len(records), 1)
            self.assertEqual(self.sdk.store[f"spec:{sid}"]["data"]["active_count"], 0)

            with patch.object(self.provider, "_notify_changed", AsyncMock()) as notify:
                retried = await self.provider.create_resource(data)
                self.assertEqual(retried["resource_id"], next(iter(records)))
                self.assertEqual(self.sdk.store[f"spec:{sid}"]["data"]["active_count"], 1)
                self.assertEqual(self.sdk.store["state"]["data"]["shared_pools"][0]["active"], 1)
                await self.provider.create_resource(data)
                notify.assert_awaited_once_with("resource", f"res:{retried['resource_id']}")
            self.assertEqual(len(await self.provider.store.load_resources()), 1)

    async def test_auto_detects_local_host_and_enforces_slot_capacity(self):
        self.assertEqual(self.sdk.store["state"]["data"]["status"], "ready")
        specs = {k.removeprefix("spec:"): v["data"] for k, v in self.sdk.store.items() if k.startswith("spec:")}
        self.assertEqual(len(specs), 1)
        sid = next(iter(specs.keys()))
        self.assertEqual(specs[sid]["capacity"], 4)
        runs = [await self.provider.create_resource(
            {"operation_id": f"op-l{i}", "client_ref": f"a{i}", "spec_id": sid}
        ) for i in range(1, 5)]
        r1 = runs[0]
        self.assertEqual([row["state"] for row in runs], ["ready"] * 4)

        with self.assertRaises(DomainExecutionFailed) as ctx:
            await self.provider.create_resource({"operation_id": "op-l5", "client_ref": "a5", "spec_id": sid})
        self.assertEqual(ctx.exception.payload["error"]["code"], "capacity_unavailable")

        acc = await self.provider.acquire_access({"resource_id": r1["resource_id"]})
        self.assertEqual(acc["access"]["protocol"], "host")

        rel = await self.provider.release_resource({"operation_id": "op-rl1", "resource_id": r1["resource_id"]})
        self.assertEqual(rel["state"], "released")
        self.assertEqual(self.sdk.store[f"spec:{sid}"]["data"]["active_count"], 3)

    async def test_docker_capacity_has_four_managed_slots_independent_of_hur(self):
        current = (await self.provider.get_redacted_config())["values"]["spec_capacities"][0]
        with TemporaryDirectory() as tmp:
            binary = Path(tmp) / "binary"
            binary.touch()
            await self.provider.set_config({"values": {
                "runner_binary": str(binary), "runner_supervisor": str(binary),
                "docker_bundle_root": "/opt/runnermeld-local/host-v1", "docker_runner_sha256": "0" * 64,
                "docker_image": "atelier-ci-linux:bookworm", "spec_capacities": [current, {
                    "spec_id": "debian-docker", "host": "debian", "capacity": 4, "docker_arch": "x64",
                }],
            }})
            debian = self.sdk.store["spec:debian-docker"]["data"]
            self.assertEqual(debian["lifecycle_mode"], "ephemeral")
            self.assertEqual(debian["capabilities"]["runner_lifecycle_version"], 1)
            self.assertTrue(debian["allocatable"])
            pools = self.sdk.store["state"]["data"]["shared_pools"]
            self.assertEqual(pools[0]["spec_ids"], [current["spec_id"]])
            self.assertEqual(pools[0]["limit"], 4)
            for sid in ("debian-docker", current["spec_id"]):
                for i in range(4):
                    await self.provider.create_resource({"runner_contract": 1, "operation_id": f"{sid}-{i}",
                                                        "client_ref": f"{sid}-{i}", "spec_id": sid})
                with self.assertRaises(DomainExecutionFailed):
                    await self.provider.create_resource({"runner_contract": 1, "operation_id": f"{sid}-5",
                                                        "client_ref": f"{sid}-5", "spec_id": sid})
            managed = await self.provider.store.load_resources()
            self.assertEqual(sum(row["provider_instance_ref"] == "debian" for row in managed.values()), 4)


if __name__ == "__main__":
    unittest.main()
