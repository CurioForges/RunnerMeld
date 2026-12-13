"""Exercise common lifecycle with an asynchronous remote adapter (no host files)."""
from __future__ import annotations

import asyncio
from copy import deepcopy
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from runnermeld_provider_base.lifecycle import (
    AdapterUnavailable,
    ManagedError,
    ManagedRunner,
    RegistrationFact,
    RunnerFact,
)


class Ledger:
    def __init__(self):
        self.row = {
            "resource_id": "remote-slot-1",
            "client_ref": "allocation",
            "spec_id": "machine",
            "state": "ready",
            "runner_contract": 1,
            "runner_runtime": {"phase": "reserved", "cleanup": "none", "operations": {}},
        }

    async def save_resource(self, resource):
        self.row = deepcopy(resource)

    def load(self):
        return deepcopy(self.row)


class AsyncResource:
    def __init__(self, ledger):
        self.ledger = ledger
        self.fact = RunnerFact("unknown")
        self.identified = False
        self.gitea_present = True
        self.released = False
        self.lose_start_receipt = False
        self.lose_stop_receipt = False
        self.lose_release_receipt = False
        self.release_calls = []
        self.stop_calls = []
        self.register_calls = []
        self.launch_calls = []
        self.deletes = []

    def check_intent(self, action, op_id):
        assert self.ledger.row["runner_runtime"]["operations"][action]["id"] == op_id

    async def register(self, target, token, operation_id):
        self.check_intent("start", operation_id)
        assert self.ledger.row["runner_runtime"]["phase"] == "registering"
        self.register_calls.append(operation_id)
        await asyncio.sleep(0)
        raise AdapterUnavailable("accepted asynchronously")

    async def identity(self, target):
        await asyncio.sleep(0)
        return 73 if self.identified else None

    async def prepare_launch(self):
        pass

    async def launch(self, spec, operation_id):
        self.check_intent("start", operation_id)
        assert self.ledger.row["runner_runtime"]["phase"] == "start_authorized"
        self.launch_calls.append(operation_id)
        await asyncio.sleep(0)
        if self.lose_start_receipt:
            raise AdapterUnavailable("launch reply dropped")

    async def inspect(self):
        await asyncio.sleep(0)
        return self.fact

    async def fence_launch(self):
        # No remote proof that a prior launch cannot still execute.
        return False

    async def request_stop(self, mode, operation_id):
        self.check_intent("stop", operation_id)
        self.stop_calls.append(operation_id)
        await asyncio.sleep(0)
        if self.lose_stop_receipt:
            self.lose_stop_receipt = False
            raise AdapterUnavailable("stop acknowledgement lost")

    async def finish_identity_cleanup(self):
        pass

    def open_resource(self, config, resource):
        assert resource["resource_id"] == "remote-slot-1"
        return self

    async def release_compute(self, config, resource, operation_id):
        self.check_intent("release", operation_id)
        assert self.ledger.row["runner_runtime"]["phase"] in {"never_started", "exited"}
        self.release_calls.append(operation_id)
        await asyncio.sleep(0)
        if self.lose_release_receipt:
            self.lose_release_receipt = False
            self.released = True
            raise AdapterUnavailable("external release committed but reply lost")
        return self.released

    async def lookup_runner(self, target, admin, runner_id):
        assert runner_id == 73
        return {"busy": False, "status": "offline"} if self.gitea_present else None

    async def delete_runner(self, target, admin, runner_id):
        self.deletes.append(runner_id)
        self.gitea_present = False


class AsyncLifecycleTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.ledger = Ledger()
        self.adapter = AsyncResource(self.ledger)
        self.runner = ManagedRunner(self.ledger, self.adapter)
        self.req = {"runner_contract": 1, "client_ref": "allocation", "operation_id": "start-1",
                    "runner": {"url": "https://git.example", "name": "probe", "labels": ["test"],
                               "mode": "ephemeral"}, "registration_token": "test",
                    "admin_api_token": "test"}

    def restart(self):
        self.runner = ManagedRunner(self.ledger, self.adapter)

    async def start(self):
        return await self.runner.start(self.req, self.ledger.load(), {}, {})

    async def test_restart_recovers_late_registration_without_resubmitting_start(self):
        first = await self.start()
        self.assertEqual(first["runner_runtime"]["phase"], "registration_unknown")
        self.restart()
        self.adapter.identified = True
        self.adapter.lose_start_receipt = True
        second = await self.start()
        self.assertEqual(second["runner_runtime"]["phase"], "start_authorized")
        self.restart()
        self.adapter.fact = RunnerFact("running")
        running = (await self.start())["runner_runtime"]
        self.assertEqual(running["phase"], "running")
        self.assertIs(running["launch_confirmed"], True)
        self.restart()
        self.adapter.fact = RunnerFact("exited")
        retired = (await self.start())["runner_runtime"]
        self.assertEqual(retired["phase"], "exited")
        self.assertIs(retired["launch_confirmed"], True)
        self.assertEqual(self.adapter.register_calls, ["start-1"])
        self.assertEqual(self.adapter.launch_calls, ["start-1"])
        self.assertNotIn("registration_token", repr(self.ledger.row))
        with self.assertRaisesRegex(ManagedError, "operation_conflict"):
            await self.runner.start({**self.req, "operation_id": "another"}, self.ledger.load(), {}, {})

    async def test_accepted_restart_retains_receipt_but_does_not_launch_after_stop(self):
        current = RegistrationFact(True)

        async def observe_registration(target, op):
            self.assertEqual(op, "start-1")
            if current is None:
                raise AdapterUnavailable()
            return current

        self.adapter.observe_registration = observe_registration
        row = await self.start()
        self.assertIs(row["runner_runtime"]["registration_accepted"], True)
        self.restart()
        current = None
        self.assertFalse(await self.runner.observe(self.ledger.load(), {}, recover=True, spec={}))
        self.assertEqual(self.ledger.row["runner_runtime"]["phase"], "registering")
        await self.runner.stop({**self.req, "operation_id": "stop-1", "mode": "graceful"},
                               self.ledger.load(), {})
        current = RegistrationFact(True, 73)
        self.assertFalse(await self.runner.observe(self.ledger.load(), {}, recover=True, spec={}))
        self.assertEqual(self.ledger.row["runner_runtime"]["phase"], "never_started")
        self.assertEqual(self.adapter.register_calls, ["start-1"])
        self.assertEqual(self.adapter.launch_calls, [])

    async def test_release_needs_both_exit_and_resource_receipts(self):
        self.adapter.identified = True
        await self.start()
        self.adapter.fact = RunnerFact("running")
        stop = {**self.req, "operation_id": "stop-1", "mode": "graceful"}
        self.adapter.lose_stop_receipt = True
        await self.runner.stop(stop, self.ledger.load(), {})
        self.restart()
        req = {**self.req, "operation_id": "release-1", "admin_api_token": ""}
        self.assertEqual((await self.runner.release(req, self.ledger.load(), {}))["state"], "ready")
        self.assertEqual(self.adapter.stop_calls, ["stop-1", "stop-1"])
        self.assertEqual(self.adapter.release_calls, [])
        self.adapter.fact = RunnerFact("exited")
        self.assertEqual((await self.runner.release(req, self.ledger.load(), {}))["state"], "ready")
        self.adapter.lose_release_receipt = True
        lost = await self.runner.release(req, self.ledger.load(), {})
        self.assertEqual((lost["state"], lost["runner_runtime"]["phase"]), ("ready", "exited"))
        self.restart()
        closed = await self.runner.release(req, self.ledger.load(), {})
        self.assertEqual((closed["state"], closed["runner_runtime"]["cleanup"]), ("released", "pending"))
        cleaned = await self.runner.release({**req, "admin_api_token": "test"}, self.ledger.load(), {})
        self.assertEqual(cleaned["runner_runtime"]["cleanup"], "complete")
        self.assertEqual(self.adapter.release_calls, ["release-1"] * 3)
        self.assertEqual(self.adapter.deletes, [73])

    async def test_async_artifact_delivery_checks_digest_before_authorizing_launch(self):
        from tempfile import TemporaryDirectory
        from zipfile import ZipFile
        import hashlib
        import json

        from runnermeld_provider_base import host_bundle

        with TemporaryDirectory() as temp, patch.object(host_bundle, "host_target", return_value=("linux", "x64")):
            root = Path(temp)
            artifact = root / "handoff.zip"
            platform, arch = host_bundle.host_target()
            files = {name: name.encode() for name in host_bundle.payload_files(platform)}
            manifest = {"format": 2, "os": platform, "arch": arch, "sha256": {
                name: hashlib.sha256(data).hexdigest() for name, data in files.items()
            }}
            with ZipFile(artifact, "w") as bundle:
                bundle.writestr("manifest.json", json.dumps(manifest))
                for name, data in files.items():
                    bundle.writestr(name, data)
            expected = host_bundle.sha256(artifact)
            received = root / "transport.zip"
            received.write_bytes(b"wrong payload")
            installed = root / "host-artifact"

            async def delivered():
                try:
                    await asyncio.to_thread(host_bundle.stage_archive, received, expected, installed)
                except ValueError as exc:
                    raise AdapterUnavailable() from exc

            self.adapter.prepare_launch = delivered
            self.adapter.identified = True
            first = await self.start()
            self.assertEqual(first["runner_runtime"]["phase"], "registration_unknown")
            self.assertFalse(installed.exists())
            self.assertEqual(self.adapter.launch_calls, [])

            received.write_bytes(artifact.read_bytes())
            self.restart()
            second = await self.start()
            self.assertEqual(second["runner_runtime"]["phase"], "start_authorized")
            self.assertEqual(host_bundle.verify(installed), manifest)
            self.assertEqual(self.adapter.register_calls, ["start-1"])
            self.assertEqual(self.adapter.launch_calls, ["start-1"])
