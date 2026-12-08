from unittest import IsolatedAsyncioTestCase, TestCase
from unittest.mock import AsyncMock, Mock

from provider_azure_pipelines.client import AzurePipelinesClient, AzurePipelinesApiError
from provider_azure_pipelines.control import sign, verify
from provider_azure_pipelines.host_commands import apply_host_command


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
        self.assertEqual(apply_host_command(host, "launch"), "unknown")
        host.spawn.assert_called_once_with("linux", "x64")
        host.control.side_effect = ["graceful acknowledgment", "runner_graceful_requested"]
        self.assertEqual(apply_host_command(host, "graceful"), "stopping")
        host.control.assert_called_with("inspect")


class AzurePropertyTest(IsolatedAsyncioTestCase):
    async def test_fixed_key_scoped_request_and_no_arbitrary_property(self):
        client = AzurePipelinesClient("https://dev.azure.com", "org", "unused")
        client._request = AsyncMock(return_value={"runnermeld-host-v1-fact": "sample"})
        self.assertEqual(await client.get_control_property("p", 81, "fact"), "sample")
        client._request.assert_awaited_once_with("GET", "/p/_apis/build/builds/81/properties",
                                                params={"filter": "runnermeld-host-v1-fact"})
        await client.put_host_command("p", 81, "command")
        client._request.assert_awaited_with("PATCH", "/p/_apis/build/builds/81/properties",
                                          body=[{"op": "add", "path": "/runnermeld-host-v1-command",
                                                 "value": "command"}],
                                          content_type="application/json-patch+json")
        with self.assertRaises(ValueError):
            await client.get_control_property("p", 81, "../other")
        client._request.return_value = {"runnermeld-host-v1-fact": 7}
        with self.assertRaises(AzurePipelinesApiError):
            await client.get_control_property("p", 81, "fact")
