from copy import deepcopy
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest import IsolatedAsyncioTestCase, TestCase
from unittest.mock import AsyncMock

from provider_circleci.client import CircleCiApiError
from provider_circleci.quota import BillingBaseline, calendar_month, parse_parts, projection, reservation_credits

NOW = datetime(2026, 12, 9, 12, tzinfo=timezone.utc)
ORG = "a7d0bd7c-810e-48a2-96a0-b065c351e5e8"
JOB = "6a190aa9-d42b-47b6-bdb4-672e9364d064"
CYCLE = calendar_month(NOW)[0].isoformat()
HEADER = "ORGANIZATION_ID,JOB_ID,JOB_RUN_STOPPED_AT,TOTAL_CREDITS\n"


def sheet(credits):
    return (HEADER + f"{ORG},{JOB},2026-12-09T10:00:00+00:00,{credits}\n").encode()


class QuotaTests(TestCase):
    def test_billing_parts_aggregate_without_duplicate_job_charge(self):
        self.assertEqual(parse_parts([sheet("200.5"), sheet("200.5")], ORG, {JOB}), (201, [JOB]))
        with self.assertRaises(ValueError):
            parse_parts([sheet(200), sheet(201)], ORG, set())
        with self.assertRaises(ValueError):
            parse_parts([sheet(200)], "other-org", set())

    def test_pending_estimate_then_replaced_by_official_job_fact(self):
        data = {"org_id": ORG, "cycle": CYCLE, "through": NOW.isoformat(), "used": 1000, "billed_jobs": []}
        row = {"circleci_run": {"submission": "accepted", "credits_reserved": 12000, "job_uuid": JOB}}
        rows = {"one": row}
        d = projection(data, rows, NOW, ORG, {}, free_plan=True)["dimensions"][0]
        self.assertEqual((d["reserved_credits"], d["remaining"]), (12000, 17000))
        row["circleci_run"].update(billing_ended_at=NOW.isoformat(), estimated_credits=600)
        d = projection(data, rows, NOW, ORG, {}, free_plan=True)["dimensions"][0]
        self.assertEqual((d["pending_credits"], d["remaining"]), (600, 28400))
        d = projection({**data, "used": 1480, "billed_jobs": [JOB]}, rows, NOW, ORG, {},
                       free_plan=True)["dimensions"][0]
        self.assertEqual((d["pending_credits"], d["remaining"]), (0, 28520))

    def test_linux_equivalent_display_is_independent_of_actual_spec_rate(self):
        data = {"org_id": ORG, "cycle": CYCLE, "through": NOW.isoformat(),
                "used": 7599, "billed_jobs": []}
        for rate in (10, 40, 200):
            with self.subTest(actual_spec_rate=rate):
                q = projection(data, {}, NOW, ORG, {"test": rate}, free_plan=True)
                d = q["dimensions"][0]
                self.assertEqual((d["remaining"], d["limit"], d["unit"]), (22401, 30000, "credit"))
                self.assertEqual((d["display"]["remaining"], d["display"]["limit"], d["display"]["unit"]),
                                 (2240, 3000, "minute"))
                self.assertIn("Linux", d["display"]["note"])
        row = {"circleci_run": {"submission": "accepted", "credits_reserved": 12000}}
        out = projection(data, {"one": row}, NOW, ORG, {}, free_plan=True)
        self.assertEqual(out["dimensions"][0]["display"]["remaining"], 1040)

    def test_no_admission_on_unverified_tier_old_snapshot_or_low_balance(self):
        data = {"org_id": ORG, "cycle": CYCLE, "through": NOW.isoformat(), "used": 29999, "billed_jobs": []}
        self.assertIsNone(projection(data, {}, NOW, ORG, {}, free_plan=False))
        self.assertIsNone(projection(data, {}, NOW + timedelta(days=2), ORG, {}, free_plan=True))
        self.assertIsNone(projection(data, {}, NOW, "other-org", {}, free_plan=True))
        self.assertEqual(projection(data, {}, NOW, ORG, {}, free_plan=True)["dimensions"][0]["remaining"], 1)


    def test_reservation_prices_use_real_rate_for_ten_minutes(self):
        self.assertEqual([reservation_credits(i) for i in (10, 40, 200)], [100, 400, 2000])

    def test_baseline_expires_at_month_boundary_without_prorating_the_hold(self):
        now = calendar_month(NOW)[1] - timedelta(seconds=20)
        data = {"org_id": ORG, "cycle": CYCLE, "through": now.isoformat(), "used": 28000}
        rates = {"mac": 200}
        rows = {"mac": {"state": "creating", "spec_id": "mac"}}
        dim = projection(data, rows, now, ORG, rates, free_plan=True)["dimensions"][0]
        self.assertEqual((dim["reserved_credits"], dim["remaining"]), (2000, 0))
        self.assertIsNone(projection(data, rows, now + timedelta(seconds=21), ORG, rates, free_plan=True))

    def test_pending_reserve_grows_after_approval_and_reconciles_to_exact_usage(self):
        data = {"org_id": ORG, "cycle": CYCLE, "through": NOW.isoformat(), "used": 29760}
        receipt = {"submission": "accepted", "credits_reserved":10, "credits_rate":10,
                   "approval_requested_at": (NOW - timedelta(minutes=12, seconds=8)).isoformat()}
        rows = {"active":{"circleci_run": receipt}}
        q = projection(data, rows, NOW, ORG, {}, free_plan=True)
        self.assertEqual(q["dimensions"][0]["reserved_credits"], 122)
        receipt.update(billing_ended_at=NOW.isoformat(), estimated_credits=7)
        q = projection(data, rows, NOW, ORG, {}, free_plan=True)
        self.assertEqual(q["dimensions"][0]["pending_credits"], 7)
        self.assertEqual(q["dimensions"][0]["reserved_credits"], 0)

    def test_legacy_active_rows_hold_ten_minutes_until_terminal_metering(self):
        data = {"org_id": ORG, "cycle": CYCLE, "through": NOW.isoformat(), "used": 0}
        receipt = {"submission": "accepted", "credits_reserved": 40, "credits_rate": 40}
        rows = {"submitted": {"state": "releasing", "circleci_run": receipt},
                "unsent": {"state": "creating", "spec_id": "linux"}}
        rates = {"linux": 10}
        dim = projection(data, rows, NOW, ORG, rates, free_plan=True)["dimensions"][0]
        self.assertEqual(dim["reserved_credits"], 500)
        receipt.update(billing_ended_at=NOW.isoformat())
        dim = projection(data, rows, NOW, ORG, rates, free_plan=True)["dimensions"][0]
        self.assertEqual((dim["reserved_credits"], dim["pending_credits"]), (100, 40))


class ExportTests(IsolatedAsyncioTestCase):
    async def test_pending_export_resumes_across_restart_one_request_a_day(self):
        data = {}

        async def save(_, __, row, **_kw):
            data.update(deepcopy(row))

        store = SimpleNamespace(sdk=SimpleNamespace(storage_insert=save),
                                read_one=AsyncMock(side_effect=lambda _: deepcopy(data)),
                                load_resources=AsyncMock(return_value={"r": {"circleci_run": {"job_uuid": JOB}}}))
        client = SimpleNamespace(create_usage_export=AsyncMock(return_value="report-1"),
                                 get_usage_export=AsyncMock(return_value={
                                     "phase": "ended", "outcome": "succeeded", "download_urls": ["url"]}))
        baseline = BillingBaseline(store, download=lambda _: sheet(600), now=lambda: NOW)
        self.assertIsNone(await baseline.update(client, ORG))
        self.assertEqual(data["request"]["job"], "report-1")
        restarted = BillingBaseline(store, download=lambda _: sheet(600), now=lambda: NOW)
        snapshot = await restarted.update(client, ORG)
        self.assertEqual(snapshot["used"], 600)
        self.assertEqual(snapshot["billed_jobs"], [JOB])
        self.assertEqual(await restarted.update(client, ORG), snapshot)
        client.create_usage_export.assert_awaited_once()

    async def test_submit_timeout_does_not_resubmit_same_day_or_invent_zero(self):
        data = {}

        async def save(_, __, row, **_kw):
            data.update(deepcopy(row))

        store = SimpleNamespace(sdk=SimpleNamespace(storage_insert=save),
                                read_one=AsyncMock(side_effect=lambda _: deepcopy(data)))
        client = SimpleNamespace(create_usage_export=AsyncMock(side_effect=CircleCiApiError("timeout")))
        baseline = BillingBaseline(store, now=lambda: NOW)
        self.assertIsNone(await baseline.update(client, ORG))
        self.assertIsNone(await baseline.update(client, ORG))
        client.create_usage_export.assert_awaited_once()
