"""Full non-local Provider through the ten actual registered handlers."""
from __future__ import annotations

import asyncio
from types import SimpleNamespace
from copy import deepcopy
import unittest
from unittest.mock import patch

from runnermeld_provider_base.abi import DomainExecutionFailed
from runnermeld_provider_base.domain import ProviderDomain
from runnermeld_provider_base.handlers import register_handlers
from runnermeld_provider_base.lifecycle import AdapterUnavailable, RunnerFact
from runnermeld_provider_base.publication import SupplyFacts, utc_now
from runnermeld_provider_base.reservation import ReservationIdentity
from test_provider_local import FakeSdk


class Wire(FakeSdk):
    def __init__(self):
        super().__init__()
        self.handlers = {}
        self.resource_events = []

    async def request(self, target, message_type, params=None, data=None, timeout=None):
        if target == "cluster.notify_provider_changed" and data.get("category") == "resource":
            row = self.store.get(data["record_id"])
            self.resource_events.append((deepcopy(data), deepcopy(row)))
        return await super().request(target, message_type, params, data, timeout)

    def handler(self, name, contract):
        assert contract["messages"] and contract["purpose"]
        def bind(callback):
            self.handlers[name] = callback
        return bind

    async def call(self, name, data=None, *, source="cluster"):
        return await self.handlers[name](SimpleNamespace(data=data or {}, source_domain=source))


class External:
    """Simulated vendor control plane, independent from the Provider's storage."""
    def __init__(self, check_intent):
        self.check_intent = check_intent
        self.external_occupancy = 0
        self.capacity = 2
        self.stage = "healthy"
        self.unreachable = False
        self.registration_visible = False
        self.runner_exists = True
        self.state = "unknown"
        self.external_lease = False
        self.launches = []
        self.registrations = []
        self.stops = []
        self.releases = []
        self.supply_gate = None
        self.fetch_entered = asyncio.Event()

    async def fetch_supply(self, config, specs):
        self.fetch_entered.set()
        if self.supply_gate is not None:
            await self.supply_gate.wait()
        else:
            await asyncio.sleep(0)
        if self.unreachable:
            raise AdapterUnavailable()
        return SupplyFacts(
            {"status": "authoritative", "dimensions": [], "observed_at": utc_now()},
            ({"pool_id": "vendor", "name": "Vendor", "limit": 2,
              "externally_active": self.external_occupancy, "spec_ids": tuple(specs)},),
            {sid: (self.stage, None) for sid in specs},
            {sid: self.capacity for sid in specs},
        )

    def open_resource(self, cfg, resource):
        assert resource["resource_id"] == "ext-1"
        return self

    async def register(self, target, token, operation_id):
        await self.check_intent("start", operation_id)
        self.registrations.append(operation_id)
        raise AdapterUnavailable("registration accepted, reply not delivered")

    async def identity(self, target):
        await asyncio.sleep(0)
        return 73 if self.registration_visible else None

    async def prepare_launch(self):
        await asyncio.sleep(0)

    async def launch(self, spec, operation_id):
        await self.check_intent("start", operation_id)
        self.launches.append(operation_id)
        self.external_lease = True
        self.state = "running"
        raise AdapterUnavailable("launch accepted, reply not delivered")

    async def inspect(self):
        await asyncio.sleep(0)
        return RunnerFact(self.state)

    async def fence_launch(self):
        return False

    async def request_stop(self, mode, operation_id):
        await self.check_intent("stop", operation_id)
        self.stops.append((mode, operation_id))
        self.state = "stopping"
        raise AdapterUnavailable("stop accepted, reply not delivered")

    async def release_compute(self, cfg, resource, operation_id):
        await self.check_intent("release", operation_id)
        self.releases.append(operation_id)
        if self.external_lease:
            self.external_lease = False
            raise AdapterUnavailable("release accepted, reply not delivered")
        return True

    async def lookup_runner(self, target, admin, rid):
        assert rid == 73
        return {"busy": False, "status": "offline"} if self.runner_exists else None

    async def delete_runner(self, target, admin, rid):
        assert rid == 73
        self.runner_exists = False

    async def finish_identity_cleanup(self):
        pass


class ExternalProviderTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.wire = Wire()

        async def check_intent(action, op_id):
            row = await self.provider.store.load_resource("ext-1")
            self.assertEqual(row["runner_runtime"]["operations"][action]["id"], op_id)

        self.external = External(check_intent)
        await self.restart()

    async def restart(self):
        api = self.external
        self.provider = ProviderDomain(
            self.wire, "provider_async_fixture",
            default_config=lambda: {"enabled": True, "display_name": "Remote"},
            default_specs=lambda: {"sku": {"spec_id": "sku", "enabled": True, "os": "linux",
                                           "arch": "x64", "capacity": 2,
                                           "capabilities": {"runner_lifecycle_version": 1}}},
            settings_schema=lambda: {"group_title":"Remote", "sections":[{"section_id":"main","title":"Main","fields":[{"key":"enabled","widget":"switch","label":"Enabled"}]}]},
            validate_config=lambda cfg, values: ({**cfg, **values}, None),
            apply_spec_updates=lambda *_: [],
            format_config=lambda cfg, specs: {"values": cfg},
            fetch_supply=api.fetch_supply, runtime_adapter=api,
            allocate_identity=lambda spec: ReservationIdentity("ext-1", "logical:1", "creating"),
        )
        register_handlers(self.wire, self.provider, "provider_async_fixture", {"enabled":{"type":"boolean"}, "display_name":{"type":"string"}})
        await self.provider.bootstrap()

    async def test_cluster_supply_uses_one_index_sample_and_separates_linked_reads(self):
        await self.provider._refresh_supply()
        await self.provider.store.save_resource({"resource_id":"busy","spec_id":"sku","state":"ready",
            "credential":"must-not-leak"})
        await self.provider.store.save_resource({"resource_id":"done","spec_id":"sku","state":"released"})
        original = self.provider.store.load_occupied_resources
        async def transition():
            snapshot = await original()
            # An independently changing Runtime fact can cross this read.
            await self.provider.store.save_resource({"resource_id":"late","spec_id":"sku","state":"starting"})
            return snapshot
        self.provider.store.load_occupied_resources = transition
        result = await self.wire.call("get_cluster_supply", {"linked_resource_ids":["busy","done","late","missing"]})
        self.assertEqual([r["resource_id"] for r in result["occupied"]], ["busy"])
        self.assertEqual(result["specs"][0]["active_count"], 1)
        self.assertEqual((result["pools"][0]["active"], result["pools"][0]["reserved"]), (1, 0))
        self.assertEqual(set(result["linked"]), {"done", "late"})
        self.assertEqual(result["linked"]["late"]["state"], "starting")
        self.assertNotIn("credential", result["occupied"][0])
        await self.rejected("get_cluster_supply", {}, "unauthorized", source="runnermeld_web")

    async def test_web_quota_uses_the_same_unit_for_bar_and_card(self):
        from unittest.mock import AsyncMock
        self.provider.store.load_quota = AsyncMock(return_value=({
            "dimensions": [
                {"unit":"credit","used":18986,"limit":30000,"remaining":11014,
                 "display":{"unit":"minute","limit":3000,"remaining":1101}},
                {"unit":"count","used":1,"limit":4},
                {"unit":"credit","used":18986,"limit":30000,
                 "display":{"unit":"minute","limit":3000}},
                {"unit":"credit","used":18986,"limit":30000,
                 "display":{"unit":"minute","limit":3000,"occupied_percent":42}},
            ]
        }, True))
        view = await self.wire.call("get_web_view")
        dims = view["view"]["quota"]["dimensions"]
        self.assertAlmostEqual(dims[0]["display"]["occupied_percent"], 63.3)
        self.assertEqual(dims[1]["display"]["occupied_percent"], 25)
        self.assertNotIn("occupied_percent", dims[2]["display"])
        self.assertEqual(dims[3]["display"]["occupied_percent"], 42)

    async def rejected(self, action, payload, code, **kwargs):
        with self.assertRaises(DomainExecutionFailed) as caught:
            await self.wire.call(action, payload, **kwargs)
        info = caught.exception.payload["error"]
        self.assertEqual(info["code"], code)
        return info

    def spec(self):
        return self.wire.store["spec:sku"]["data"]

    async def test_wire_contract_and_recovery_without_host_files(self):
        w, api = self.wire, self.external
        self.assertEqual(set(w.handlers), {
            "get_cluster_supply", "get_web_view", "get_config_schema", "get_config", "set_config", "set_enabled", "create_resource",
            "acquire_access", "start_resource", "stop_resource", "release_resource", "reconcile",
        })
        self.assertEqual(await w.call("get_config_schema"), self.provider.get_config_schema())
        self.assertEqual((await w.call("get_config"))["values"]["display_name"], "Remote")
        await w.call("set_config", {"values": {"display_name": "Changed"}})
        self.assertEqual((await w.call("get_config"))["values"]["display_name"], "Changed")
        self.assertFalse(self.spec()["allocatable"])
        await w.call("reconcile")

        c = {"spec_id": "sku", "client_ref": "first", "runner_contract": 1, "operation_id": "create"}
        await self.rejected("create_resource", c, "unauthorized", source="runnermeld_web")
        await w.call("set_enabled", {"enabled": False, "spec_id": "sku"})
        await self.rejected("create_resource", c, "disabled")
        await w.call("set_enabled", {"enabled": True, "spec_id": "sku"})
        for stage in ("soft_limit", "hard_limit", "blocked", "unknown"):
            api.stage = stage
            await w.call("reconcile")
            self.assertFalse(self.spec()["allocatable"])
            await self.rejected("create_resource", c, "capacity_unavailable")
            self.assertFalse(await self.provider.store.load_resources())
            self.assertEqual(api.registrations + api.launches + api.releases, [])
        api.stage = "healthy"
        api.capacity = 4
        api.external_occupancy = 2
        await w.call("reconcile")
        self.assertEqual(self.spec()["capacity"], 4)
        error = await self.rejected("create_resource", c, "capacity_unavailable")
        self.assertEqual(error["details"]["occupied"], 2)
        api.external_occupancy = 1
        await w.call("reconcile")
        reserve = await w.call("create_resource", c)
        self.assertEqual(reserve["state"], "creating")
        self.assertFalse(api.external_lease)
        self.assertEqual(self.spec()["active_count"], 1)
        self.assertEqual(w.store["state"]["data"]["shared_pools"][0]["reserved"], 1)
        self.assertEqual((await w.call("create_resource", c))["resource_id"], reserve["resource_id"])
        await self.rejected("acquire_access", {"resource_id": reserve["resource_id"]}, "not_supported")
        common = {"client_ref": c["client_ref"], "resource_id": reserve["resource_id"], "runner_contract": 1}
        start = {**common, "operation_id": "start", "registration_token": "registration-secret",
                 "admin_api_token": "admin-secret", "runner": {"url": "https://git.example",
                 "labels": ["test"], "name": "one", "mode": "ephemeral"}}
        pending = await w.call("start_resource", start)
        self.assertEqual(pending["runner_runtime"]["phase"], "registration_unknown")
        await self.restart()
        api.registration_visible = True
        ready = await w.call("start_resource", start)
        self.assertEqual((ready["state"], ready["runner_runtime"]["phase"]), ("ready", "running"))
        self.assertTrue(api.external_lease)
        self.assertEqual(api.registrations, ["start"])
        self.assertEqual(api.launches, ["start"])
        self.assertNotIn("registration-secret", repr(w.store))
        self.assertNotIn("admin-secret", repr(w.store))

        # A soft limit and then an unavailable quota endpoint do not touch an
        # active resource. Both reject new capacity without hiding obligations.
        api.stage = "soft_limit"
        await w.call("reconcile")
        other = {**c, "client_ref": "another", "operation_id": "another-create"}
        await self.rejected("create_resource", other, "capacity_unavailable")
        self.assertEqual(api.stops, [])
        await w.call("stop_resource", {**common, "operation_id": "stop", "mode": "graceful"})
        self.assertEqual(api.stops, [("graceful", "stop")])
        api.unreachable = True
        await w.call("reconcile")
        count = len(w.notifications)
        await w.call("reconcile")
        self.assertEqual(len(w.notifications), count)
        self.assertFalse(self.spec()["allocatable"])
        self.assertEqual(self.spec()["active_count"], 1)
        await self.rejected("create_resource", other, "capacity_unavailable")
        release = {**common, "operation_id": "release", "admin_api_token": "admin-secret"}
        self.assertEqual((await w.call("release_resource", release))["state"], "ready")
        self.assertEqual(api.releases, [])
        api.state = "exited"
        await w.call("reconcile")
        self.assertEqual((await self.provider.store.load_resource("ext-1"))["runner_runtime"]["phase"], "exited")
        self.assertEqual((await w.call("release_resource", release))["state"], "ready")
        self.assertEqual(self.spec()["active_count"], 1)
        await self.restart()
        closed = await w.call("release_resource", release)
        self.assertEqual((closed["state"], closed["runner_runtime"]["cleanup"]), ("released", "complete"))
        self.assertEqual(api.releases, ["release", "release"])
        reports = [(event, row) for event, row in w.resource_events
                   if event.get("resource_fact", {}).get("state") == "released"]
        self.assertEqual(len(reports), 1)
        event, persisted = reports[0]
        timestamp = persisted["data"]["release_confirmed_at"]
        self.assertTrue(timestamp.endswith("Z"))
        self.assertEqual(event["resource_fact"], {
            "version": 1, "allocation_id": c["client_ref"], "resource_id": "ext-1",
            "state": "released", "release_confirmed_at": timestamp,
        })
        self.assertFalse(api.runner_exists)
        self.assertEqual(self.spec()["active_count"], 0)

    async def test_history_report_can_add_late_vendor_usage_without_leaking_receipts(self):
        w = self.wire
        row = {"runner_contract": 1, "client_ref": "alloc-test", "resource_id": "ext-1",
               "state": "released", "updated_at": utc_now(), "vendor_receipt": {"token": "hidden"},
               "compute_usage": {"duration_ms": 0, "source": "vendor_metric", "credential": "hidden"}}
        await self.provider.store.save_resource(row)
        await self.provider._notify_changed("resource", "res:ext-1")
        data, _ = w.resource_events[-1]
        self.assertEqual(data["resource_fact"], {
            "version": 1, "allocation_id": "alloc-test", "resource_id": "ext-1", "state": "released",
            "compute_usage": {"duration_ms": 0, "source": "vendor_metric"},
        })
        self.assertNotIn("resource_fact", w.notifications[-1]["details"])
        self.assertNotIn("hidden", repr(data))
        row["compute_usage"]["duration_ms"] = True
        await self.provider.store.save_resource(row)
        await self.provider._notify_changed("resource", "res:ext-1")
        self.assertNotIn("compute_usage", w.resource_events[-1][0]["resource_fact"])
        await self.provider._notify_changed("resource", "res:missing")
        self.assertNotIn("resource_fact", w.resource_events[-1][0])

    async def test_slow_supply_does_not_hold_domain_lock_or_publish_obsolete_config(self):
        w, api = self.wire, self.external
        api.fetch_entered.clear()
        api.capacity = 99
        api.supply_gate = asyncio.Event()
        task = asyncio.create_task(w.call("reconcile"))
        try:
            await asyncio.wait_for(api.fetch_entered.wait(), 1)
            await asyncio.wait_for(w.call("get_config"), 1)
            await asyncio.wait_for(w.call("set_config", {"values": {"display_name": "New"}}), 1)
            self.assertFalse(self.spec()["allocatable"])
        finally:
            api.supply_gate.set()
            await task
        self.assertEqual(w.store["state"]["data"]["display_name"], "New")
        self.assertFalse(self.spec()["allocatable"])
        self.assertNotEqual(self.spec()["capacity"], 99)
        await w.call("reconcile")
        self.assertEqual(self.spec()["capacity"], 99)
        self.assertTrue(self.spec()["allocatable"])
        previous = len(w.notifications)
        await w.call("reconcile")
        self.assertEqual(len(w.notifications), previous)


class WebDeliveryTests(unittest.IsolatedAsyncioTestCase):
    async def test_pending_view_retries_past_four_failures_and_sleeps_after_ack(self):
        dirty = asyncio.Event()
        acked = asyncio.Event()
        attempts = []
        delays = []

        async def sleep(delay):
            delays.append(delay)

        async def build_view():
            return {"version": 1, "view": {}}

        async def request(*args, **kwargs):
            attempts.append(args[0])
            n = len(attempts)
            if n in (2, 4):
                raise TimeoutError
            if n == 6:
                acked.set()
            return {"data": {"accepted": n >= 6}}

        owner = SimpleNamespace(_web_dirty=dirty, _web_pending=False,
                                _build_web_view=build_view, sdk=SimpleNamespace(request=request))
        with patch("runnermeld_provider_base.domain.asyncio", SimpleNamespace(sleep=sleep)):
            worker = asyncio.create_task(ProviderDomain._push_web_views(owner))
            try:
                dirty.set()
                await asyncio.wait_for(acked.wait(), timeout=1)
                await asyncio.sleep(0)
                self.assertEqual(attempts, ["runnermeld_web.accept_view"] * 6)
                self.assertEqual(delays, [.12, .25, 1, 4, 4, 4])
                self.assertFalse(owner._web_pending)
            finally:
                worker.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await worker
