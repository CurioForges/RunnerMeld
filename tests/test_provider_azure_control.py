from unittest import IsolatedAsyncioTestCase, TestCase
from unittest.mock import AsyncMock, Mock, patch

from provider_azure_pipelines.client import AzurePipelinesClient, AzurePipelinesApiError
from provider_azure_pipelines.control import sign, verify
from runnermeld_provider_base.hosted_runtime import apply_host_command
from runnermeld_provider_base.host_bundle import host_target


class ControlWireTest(TestCase):
    key = b"x" * 32
    scope = dict(run_id=81, resource_id="azp-" + "b" * 32, operation_id="start-1",
                 lane="command", sequence=1)

    def test_exact_run_command_and_facts(self):
        wire = sign(self.key, **self.scope, action="graceful")
        self.assertEqual(verify(wire, self.key, **self.scope), ("graceful", None))
        fact = {**self.scope, "lane": "fact"}
        wire = sign(self.key, **fact, action="registered", registration_id=93)
        self.assertEqual(verify(wire, self.key, **fact), ("registered", 93))

    def test_wrong_scope_replay_and_tamper_rejected(self):
        wire = sign(self.key, **self.scope, action="graceful")
        for change in ({"run_id": 92}, {"operation_id": "start-2"}, {"sequence": 2}, {"lane": "fact"}):
            with self.assertRaises(ValueError):
                verify(wire, self.key, **{**self.scope, **change})
        with self.assertRaises(ValueError):
            verify(wire.replace("graceful", "force"), self.key, **self.scope)
        with self.assertRaises(ValueError):
            sign(self.key, **self.scope, action="arbitrary-shell")
        with self.assertRaises(ValueError):
            sign(self.key, **self.scope, action="inspect", registration_id=9)

    def test_control_does_not_infer_launch_or_stop(self):
        host = Mock()
        host.control.return_value = "unrecognized result"
        with patch("runnermeld_provider_base.hosted_runtime.host_bundle.host_target", return_value=("windows", "x64")):
            self.assertEqual(apply_host_command(host, "launch"), "unknown")
        host.spawn.assert_called_once_with("windows", "x64")
        host.control.side_effect = ["graceful acknowledgment", "runner_graceful_requested"]
        self.assertEqual(apply_host_command(host, "graceful"), "stopping")
        host.control.assert_called_with("inspect")


class AzurePropertyTest(IsolatedAsyncioTestCase):
    async def test_fixed_key_scoped_request_and_no_arbitrary_property(self):
        client = AzurePipelinesClient("https://dev.azure.com", "org", "unused")
        client._call = AsyncMock(return_value="sample")
        self.assertEqual(await client.get_control_property("p", 81, "fact"), "sample")
        client._call.assert_awaited_once_with("readProperty", project="p", buildId=81,
                                             key="runnermeld-host-v1-fact")
        await client.put_host_command("p", 81, "command")
        client._call.assert_awaited_with("writeProperty", project="p", buildId=81,
                                        key="runnermeld-host-v1-command", wire="command")
        with self.assertRaises(ValueError):
            await client.get_control_property("p", 81, "../other")
        client._call.return_value = 7
        with self.assertRaises(AzurePipelinesApiError):
            await client.get_control_property("p", 81, "fact")

    async def test_mailbox_reads_both_signed_lanes_in_one_sdk_call(self):
        client = AzurePipelinesClient("https://dev.azure.com", "org", "unused")
        valid = {"build": {"id": 81}, "command": None, "fact": "example"}
        client._call = AsyncMock(return_value=valid)
        self.assertEqual(await client.read_host_mailbox("runner", 81), valid)
        client._call.assert_awaited_once_with("readMailbox", project="runner", buildId=81)
        for bad in ({"build": {}, "command": None}, {**valid, "fact": 1}, {**valid, "fact": "x" * 1025},
                    {**valid, "build": None}):
            client._call.return_value = bad
            with self.assertRaises(AzurePipelinesApiError):
                await client.read_host_mailbox("runner", 81)

    async def test_pipeline_pin_comes_from_bound_repository_not_assumed_main(self):
        c = AzurePipelinesClient("https://dev.azure.com", "org", "azure-only-pat")
        c._call = AsyncMock(return_value={"githubRepository": "example/runner", "pipelineVersion": 6})
        with patch("provider_azure_pipelines.client._github_head",
                   new_callable=AsyncMock, return_value=("refs/heads/release+stable", "b" * 40)) as read:
            self.assertEqual(await c.pipeline_source("p", 81), ("refs/heads/release+stable", "b" * 40, 6))
            read.assert_awaited_once_with("example/runner", 20.0)
        c._call.return_value = {"branch": "refs/heads/team/other", "commit": "c" * 40, "pipelineVersion": 2}
        self.assertEqual(await c.pipeline_source("p", 81), ("refs/heads/team/other", "c" * 40, 2))

    async def test_sdk_bridge_does_not_replay_or_expose_pat(self):
        client = AzurePipelinesClient("https://dev.azure.com", "org", "test-only-pat")
        for response, unknown in ((b'{"ok":false,"status":401}', False),
                                  (b'{"ok":false,"status":503}', True),
                                  (b"", True)):
            worker = Mock(returncode=0, communicate=AsyncMock(return_value=(response, b"")))
            with patch("asyncio.create_subprocess_exec", new=AsyncMock(return_value=worker)) as start:
                with self.assertRaises(AzurePipelinesApiError) as error:
                    await client.run_pipeline("p", 1)
                self.assertEqual(error.exception.outcome_unknown, unknown)
                self.assertNotIn("test-only-pat", str(error.exception))
                self.assertNotIn("test-only-pat", repr(start.call_args))
                start.assert_awaited_once()
                worker.communicate.assert_awaited_once()


class AzureHostedJobTest(IsolatedAsyncioTestCase):
    async def test_no_replay_and_retries_fact_without_repeating_native_operation(self):
        import asyncio

        from provider_azure_pipelines.host_job import HostedRunner, serve

        scope = dict(run_id=81, resource_id="azp-" + "b" * 32, operation_id="start-1")
        key = b"x" * 32
        status = "unverified"
        host = Mock()
        host.identity.return_value = 93

        def control(verb):
            nonlocal status
            if verb == "graceful":
                status = "exited"
            return status

        def spawn(*_):
            nonlocal status
            status = "running"

        host.control.side_effect = control
        host.spawn.side_effect = spawn
        phases = []
        def report_phase(phase, started):
            self.assertIsInstance(started, float)
            phases.append(phase)

        runner = HostedRunner(host, {"name": "runner"}, "registration-secret", report_phase=report_phase)
        commands = [
            sign(key, **scope, lane="command", sequence=i, action=verb)
            for i, verb in enumerate(("register", "prepare", "launch", "graceful"), 1)
        ]
        observed = []
        done = asyncio.Event()

        async def read_command():
            # An already applied command remains in the latest-value property
            # until it is acknowledged and the controller advances.
            return commands[min(len(observed), len(commands) - 1)]

        async def write_fact(wire):
            sequence = len(observed) + 1
            action, rid = verify(wire, key, **scope, lane="fact", sequence=sequence)
            if sequence == 1 and client.write_fact.await_count == 1:
                raise AzurePipelinesApiError("transient PATCH failure")
            observed.append((action, rid))
            if len(observed) == len(commands):
                done.set()

        client = Mock(read_command=AsyncMock(side_effect=read_command),
                      write_fact=AsyncMock(side_effect=write_fact))
        worker = asyncio.create_task(serve(client, runner, key, scope, interval=0, report_phase=report_phase))
        try:
            await asyncio.wait_for(done.wait(), timeout=3)
        finally:
            worker.cancel()
            try:
                await worker
            except asyncio.CancelledError:
                pass
        self.assertEqual(observed, [("registered", 93), ("prepared", None),
                                    ("running", None), ("exited", None)])
        self.assertEqual(phases, ["wait_for_register", "runner_registration", "runner_identity",
                                  "host_prepare", "runner_launch"])
        host.register.assert_called_once_with({"name": "runner"}, "registration-secret")
        host.spawn.assert_called_once_with(*host_target())

    async def test_job_client_reads_command_and_writes_fact_using_bearer(self):
        from provider_azure_pipelines.client import AzureJobClient

        guid = "1b370ba5-cc54-4c3a-878c-5f7841f4b2d5"
        client = AzureJobClient("https://dev.azure.com/example/", guid, 81, "job-token")
        self.assertEqual(client._mode, "bearer")
        client._call = AsyncMock(return_value="sample")
        self.assertEqual(await client.read_command(), "sample")
        await client.write_fact("fact")
        client._call.assert_awaited_with(
            "writeProperty", project=guid, buildId=81,
            key="runnermeld-host-v1-fact", wire="fact",
        )
        for collection in ("http://dev.azure.com/example", "https://dev.azure.com.example.net/example"):
            with self.assertRaises(ValueError):
                AzureJobClient(collection, guid, 81, "job-token")
