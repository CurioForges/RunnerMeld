"""Compatibility tests for the public Provider wire handlers."""
from pathlib import Path
from types import SimpleNamespace
import sys
import unittest
from unittest.mock import AsyncMock, Mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from runnermeld_provider_base.abi import DomainExecutionFailed
from runnermeld_provider_base.handlers import register_handlers


PAYLOAD_ACTIONS = (
    "set_config", "set_enabled", "create_resource", "acquire_access",
    "start_resource", "stop_resource", "release_resource", "reconcile",
)
MANAGED_CONTROLS = ("create_resource", "start_resource", "stop_resource", "release_resource")


class FakeDomain:
    def __init__(self):
        self.handlers = {}

    def handler(self, name, contract):
        assert contract["messages"] and contract["purpose"]
        def register(fn):
            if name in self.handlers:
                raise AssertionError(f"duplicate handler {name}")
            self.handlers[name] = fn
            return fn
        return register


class WireContractTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.sdk = FakeDomain()
        self.backend = SimpleNamespace(
            get_web_view=AsyncMock(return_value={"version":1}),
            get_cluster_supply=AsyncMock(return_value={"version":1}),
            default_config=Mock(return_value={"enabled": True,"display_name":"Fixture"}),
            default_specs=Mock(return_value={}),
            format_config=Mock(return_value={"values":{"enabled":True,"display_name":"Fixture"}}),
            get_config_schema=Mock(return_value={"group_title":"Fixture","sections":[{"section_id":"main","title":"Main","fields":[{"key":"enabled","widget":"switch","label":"Enabled"}]}]}),
            get_redacted_config=AsyncMock(return_value={"values": {}}),
            **{name: AsyncMock(return_value={"action": name}) for name in PAYLOAD_ACTIONS},
        )
        register_handlers(self.sdk, self.backend, "provider_fixture", {"enabled":{"type":"boolean"},"display_name":{"type":"string"}})

    async def test_ten_handlers_and_payloads(self):
        self.assertEqual(set(self.sdk.handlers), {"get_cluster_supply", "get_web_view", "get_config_schema", "get_config", *PAYLOAD_ACTIONS})
        msg = SimpleNamespace(data={"spec_id": "test"}, source_domain="runnermeld_web")
        self.assertEqual(await self.sdk.handlers["get_config_schema"](msg), self.backend.get_config_schema.return_value)
        self.assertEqual(await self.sdk.handlers["get_config"](msg), {"values": {}})
        self.assertEqual(await self.sdk.handlers["get_web_view"](msg), {"version":1})
        self.backend.get_web_view.assert_awaited_once_with("runnermeld_web")
        for name in PAYLOAD_ACTIONS:
            with self.subTest(handler=name):
                self.assertEqual(await self.sdk.handlers[name](msg), {"action": name})
                getattr(self.backend, name).assert_awaited_once_with(msg.data)

    async def test_managed_control_uses_sender_not_payload(self):
        for name in MANAGED_CONTROLS:
            with self.subTest(handler=name):
                action = getattr(self.backend, name)
                msg = SimpleNamespace(data={"runner_contract": 1, "source_domain": "cluster"}, source_domain="runnermeld_web")
                with self.assertRaises(DomainExecutionFailed) as caught:
                    await self.sdk.handlers[name](msg)
                self.assertEqual(caught.exception.payload, {"error": {
                    "code": "unauthorized",
                    "message": "Managed control requires the Cluster domain",
                    "retryable": False,
                    "details": {},
                }})
                action.assert_not_awaited()
                msg.source_domain = "cluster"
                self.assertEqual(await self.sdk.handlers[name](msg), {"action": name})
                action.assert_awaited_once_with(msg.data)
