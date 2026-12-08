"""Shared admission uses normalized facts, not the factory's identity."""
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from runnermeld_provider_base.admission import AdmissionDenied, require_capacity


class AdmissionTests(unittest.TestCase):
    def test_disabled_and_unverified_supply_fail_closed(self):
        facts = {"spec_id": "machine", "capacity": 2, "active_count": 0,
                 "allocatable": True, "supply_stage": "healthy"}
        for config, spec, code in (
            ({"enabled": False}, facts, "disabled"),
            ({}, {**facts, "enabled": False}, "disabled"),
            ({}, {**facts, "allocatable": False, "allocatable_reason": "quota_unknown"}, "capacity_unavailable"),
            *(({}, {**facts, "supply_stage": stage}, "capacity_unavailable")
              for stage in ("soft_limit", "hard_limit", "blocked", "unknown", None)),
            ({}, {**facts, "active_count": 2}, "capacity_unavailable"),
        ):
            with self.subTest(spec=spec), self.assertRaises(AdmissionDenied) as denied:
                require_capacity(config, spec, {})
            self.assertEqual(denied.exception.code, code)

    def test_single_enclosing_pool(self):
        spec = {"spec_id": "machine", "capacity": 3, "active_count": 1,
                "allocatable": True, "supply_stage": "healthy"}
        pool = {"pool_id": "shared", "spec_ids": ["machine", "other"],
                "active": 1, "reserved": 1, "limit": 2}
        require_capacity({}, {**spec, "pool_id": "shared"}, {"shared_pools": [{**pool, "limit": 3}]})
        require_capacity({}, spec, {"shared_pools": [{**pool, "spec_ids": ["other"]}]})
        with self.assertRaises(AdmissionDenied) as denied:
            require_capacity({}, {**spec, "pool_id": "shared"}, {"shared_pools": [pool]})
        with self.assertRaisesRegex(AdmissionDenied, "duplicate"):
            require_capacity({}, spec, {"shared_pools": [{**pool, "limit": 3}, pool]})
        self.assertEqual(denied.exception.details, {"pool_id": "shared", "limit": 2, "occupied": 2})
