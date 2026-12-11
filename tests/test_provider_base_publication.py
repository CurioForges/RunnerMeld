"""Common supply projection uses observed resources and adapter facts."""
from pathlib import Path
import sys
import unittest
from unittest.mock import AsyncMock
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from runnermeld_provider_base.admission import AdmissionDenied, require_capacity
from runnermeld_provider_base.publication import project_supply, publish_changed


class SupplyProjectionTests(unittest.TestCase):
    def test_unknown_spec_blocks_and_shared_reservations_count(self):
        cfg = {"display_name": "Test", "enabled": True}
        specs = {sid: {"spec_id": sid, "capacity": 3} for sid in ("known", "unknown")}
        resources = {
            "1": {"spec_id": "known", "state": "creating"},
            "2": {"spec_id": "known", "state": "ready"},
            "3": {"spec_id": "known", "state": "released"},
            "4": {"spec_id": "removed", "state": "ready"},
        }
        meta = project_supply(
            cfg, specs, resources, provider_id="provider_fixture",
            pools=[{"pool_id": "shared", "name": "Shared", "spec_ids": ["known", "unknown"],
                    "externally_active": 1, "limit": 3}],
            stages={"known": ("healthy", None)}, status_reasons={},
        )
        self.assertEqual(meta["status"], "ready")
        self.assertEqual(specs["known"]["active_count"], 2)
        self.assertTrue(specs["known"]["allocatable"])
        self.assertFalse(specs["unknown"]["allocatable"])
        self.assertEqual(specs["unknown"]["allocatable_reason"], "supply_unknown")
        self.assertEqual(meta["shared_pools"], [
            {"pool_id": "shared", "name": "Shared", "spec_ids": ["known", "unknown"],
             "active": 2, "externally_active": 1, "reserved": 1, "limit": 3},
        ])
        with self.assertRaises(AdmissionDenied) as denied:
            require_capacity(cfg, specs["known"], meta)
        self.assertEqual(denied.exception.details["occupied"], 3)


    def test_ambiguous_or_malformed_pool_blocks_without_losing_resource_projection(self):
        cfg = {"display_name": "test"}
        base = {"pool_id":"p", "limit":2, "spec_ids":["a"]}
        for pools in ([base, {**base, "pool_id":"q"}], [base, base],
                      [{**base, "spec_ids":["a", "nope"]}], [{**base, "spec_ids":["a", "a"]}],
                      [{**base, "limit":False}], [{**base, "externally_active":None}],
                      [{**base, "externally_active":-1}]):
            with self.subTest(pools=pools):
                specs = {"a":{"spec_id":"a","capacity":2}}
                meta = project_supply(cfg, specs, {"r":{"spec_id":"a","state":"releasing"}},
                                      provider_id="provider_fixture", pools=pools,
                                      stages={"a":("healthy",None)}, status_reasons={})
                self.assertEqual(specs["a"]["active_count"], 1)
                self.assertEqual(specs["a"]["allocatable_reason"], "invalid_shared_pools")
                self.assertFalse(specs["a"]["allocatable"])
                self.assertEqual(meta["shared_pools"], [])


class PublishDeltaTests(unittest.IsolatedAsyncioTestCase):
    async def test_publishes_changed_spec_only_and_preserves_noop(self):
        meta, quota = {"status": "ready"}, {"status": "authoritative"}
        store = SimpleNamespace(read_one=AsyncMock(return_value=meta),
                                load_quota=AsyncMock(return_value=(quota, True)),
                                publish_supply=AsyncMock())
        saved = {"x64": {"capacity": 1, "updated_at": "before"}, "arm64": {"capacity": 1}}
        current = {"x64": {"capacity": 1, "updated_at": "after"}, "arm64": {"capacity": 2}}
        self.assertTrue(await publish_changed(store, saved, current, (meta, quota)))
        store.publish_supply.assert_awaited_once_with(config=None, meta=meta, quota=quota,
                                                     specs={"arm64": current["arm64"]})
        store.publish_supply.reset_mock()
        self.assertFalse(await publish_changed(store, current, current, (meta, quota)))
        store.publish_supply.assert_not_called()
