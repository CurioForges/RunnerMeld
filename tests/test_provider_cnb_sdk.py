"""Exercise official CNB SDK DTOs and HTTP behavior without a live cloud mutation."""

import json
import sys
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

import requests

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from provider_cnb.client import CnbApiError, CnbClient


def response(payload, status=200, **headers):
    result = requests.Response()
    result.status_code = status
    result.headers.update(headers)
    result.encoding = "utf-8"
    result._content = json.dumps(payload).encode()
    return result


class CnbSdkTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.client = CnbClient("https://cnb.example.invalid", "fixture-token")

    async def test_read_retries_without_replaying_an_uncertain_write(self):
        fault = requests.exceptions.ConnectionError("fixture-token")
        quota = response({"dev_in_sec": {"free": 100, "total": 200}})
        with patch.object(requests.adapters.HTTPAdapter, "send", side_effect=[fault, quota, fault]) as send:
            with patch("provider_cnb.client.asyncio.sleep", new_callable=AsyncMock) as sleep:
                self.assertEqual(await self.client.get_charge_quota("org"), {"dev_in_sec": {"free": 100, "total": 200}})
                with self.assertRaises(CnbApiError) as context:
                    await self.client.start_build("org/project/runner", branch="test")
        self.assertTrue(context.exception.outcome_unknown)
        self.assertNotIn("fixture-token", str(context.exception))
        sleep.assert_awaited_once_with(0.5)
        first, _, write = [c.args[0] for c in send.call_args_list]
        self.assertEqual((first.method, first.path_url), ("GET", "/org/-/charge/quota"))
        self.assertEqual((write.method, write.path_url), ("POST", "/org/project/runner/-/build/start"))
        self.assertEqual(json.loads(write.body)["branch"], "test")
        self.assertEqual(first.headers["Authorization"], "Bearer fixture-token")

    async def test_build_payload_uses_sdk_model(self):
        built = response({"sn": "run-sn", "success": True})
        with patch.object(requests.adapters.HTTPAdapter, "send", return_value=built) as send:
            self.assertEqual(await self.client.start_build("org/repo", config_yaml="test-yaml"), {"sn": "run-sn", "success": True})
        body = json.loads(send.call_args.args[0].body)
        self.assertEqual(body["config"], "test-yaml")
        self.assertEqual(body["sync"], "false")

    async def test_ambiguous_submission_recovery_requires_unique_exact_metadata(self):
        remote = dict(sn="run-1", slug="org/repo", sourceSlug="org/repo", sourceRef="main",
                      targetRef="main", sha="a"*40, title="RunnerMeld unique", event="custom")
        candidates = [
            ({"data": [remote]}, "run-1"),
            ({"data": [remote, dict(remote, sn="run-2")]}, None),
            ({"data": [dict(remote, sourceSlug="other/repo")]}, None),
            ({"data": [remote], "total": 2}, None),
        ]
        for payload, expected in candidates:
            with patch.object(requests.adapters.HTTPAdapter, "send", return_value=response(payload)) as send:
                self.assertEqual(await self.client.find_build_receipt(
                    "org/repo", "main", "a"*40, "RunnerMeld unique", "custom"), expected)
                self.assertEqual(send.call_args.args[0].method, "GET")

    async def test_build_status_retains_live_numeric_labels(self):
        body = {"status": "success", "pipelinesStatus": {"p": {
            "status": "success", "labels": [{"key": "cpus", "value": [2]}],
        }}}
        with patch.object(requests.adapters.HTTPAdapter, "send", return_value=response(body)) as send:
            self.assertEqual(await self.client.get_build_status("org/repo", "test-sn"), body)
        self.assertEqual(send.call_args.args[0].path_url, "/org/repo/-/build/status/test-sn")


    async def test_key_log_uses_exact_accepted_stage_and_rejects_unsafe_paths(self):
        import base64
        encoded = base64.b64encode(b"x" * 294).decode()
        with patch.object(requests.adapters.HTTPAdapter, "send",
                          return_value=response({"content": ["RM_EPHEMERAL_KEY=" + encoded]})) as send:
            self.assertEqual(await self.client.get_build_public_key("org/repo", "sn-1", "pipe_1", "key-1"),
                             b"x" * 294)
            with self.assertRaises(ValueError):
                await self.client.get_build_public_key("org/repo", "sn-1", "../pipe_1", "key-1")
        self.assertEqual(send.call_count, 1)
        self.assertEqual(send.call_args.args[0].path_url,
                         "/org/repo/-/build/logs/stage/sn-1/pipe_1/key-1")

    async def test_mailbox_sdk_round_trip_uses_only_exact_commit_and_key(self):
        sha = "a" * 40
        key = "rm-" + "1" * 32 + "-command"
        replies = [response({}), response([{"key": key, "value": "fixture"}]), response({})]
        with patch.object(requests.adapters.HTTPAdapter, "send", side_effect=replies) as send:
            await self.client.write_mailbox("org/repo", sha, key, "fixture")
            self.assertEqual(await self.client.read_mailbox("org/repo", sha, key), "fixture")
            await self.client.delete_mailbox("org/repo", sha, key)
            with self.assertRaises(ValueError):
                await self.client.delete_mailbox("org/repo", "main", key)
        self.assertEqual([r.args[0].method for r in send.call_args_list], ["PUT", "GET", "DELETE"])
        self.assertTrue(send.call_args.args[0].path_url.endswith(f"/{sha}/{key}"))

    async def test_redirect_does_not_replay_write_and_rejection_omits_body(self):
        redirect = response({}, 307, Location="https://different.example.invalid/")
        rejected = response({"errmsg": "bad key fixture-token"}, 403)
        with patch.object(requests.adapters.HTTPAdapter, "send", side_effect=[redirect, rejected]) as send:
            with self.assertRaises(CnbApiError) as ambiguous:
                await self.client.stop_build("org/repo", "test-sn")
            with self.assertRaises(CnbApiError) as denied:
                await self.client.stop_build("org/repo", "test-sn")
        self.assertTrue(ambiguous.exception.outcome_unknown)
        self.assertFalse(denied.exception.outcome_unknown)
        self.assertEqual(denied.exception.status_code, 403)
        self.assertNotIn("fixture-token", str(denied.exception))
        self.assertEqual(send.call_count, 2)


class CnbQuotaTests(unittest.TestCase):
    def test_both_build_architectures_and_terminal_evidence(self):
        from provider_cnb.build import render, terminal
        self.assertIn("cnb:arch:amd64", render("main", "x64", 2))
        self.assertIn("cnb:arch:arm64:v8", render("main", "arm64", 2))
        with self.assertRaises(ValueError):
            render("main", "arm64", 17)
        self.assertFalse(terminal({"status": "error", "pipelinesStatus": {}}))
        self.assertFalse(terminal({"status": "success", "pipelinesStatus": {"p": {"status": "pending"}}}))
        self.assertTrue(terminal({"status": "success", "pipelinesStatus": {"p": {"status": "success"}}}))

    def test_cloud_usage_is_terminal_pipeline_metric_only(self):
        from provider_cnb.build import compute_usage

        def build(metric, *, status="success", peers=False):
            pipes = {"host": {"status": "success", "duration": 160378, "metricDuration": metric}}
            if peers:
                pipes["foreign"] = {"status": "success", "metricDuration": 900000}
            return {"status": status, "pipelinesStatus": pipes}

        self.assertEqual(compute_usage(build(128936, peers=True), "host")["duration_ms"], 128936)
        self.assertEqual(compute_usage(build(0), None)["duration_ms"], 0)
        self.assertIsNone(compute_usage(build(8000, peers=True), None))
        self.assertIsNone(compute_usage(build(8000), "missing"))
        self.assertIsNone(compute_usage(build(8000, status="pending"), "host"))
        for invalid in (None, True, -1, "54", float("inf"), float("nan"), 2**53):
            self.assertIsNone(compute_usage(build(invalid), "host"))

    def test_managed_bootstrap_pins_arch_cpu_and_requires_one_completed_key_stage(self):
        from provider_cnb.build import key_stage, render_managed

        for arch, tag in (("arm64", "cnb:arch:arm64:v8"), ("x64", "cnb:arch:amd64")):
            yaml = render_managed("main", arch)
            self.assertIn(tag, yaml)
            self.assertIn("cpus: 3", yaml)
            self.assertLess(yaml.index("name: publish-key"), yaml.index("name: bootstrap"))
        stage = {"id": "stage", "name": "publish-key", "status": "running"}
        build = {"status": "running", "pipelinesStatus": {"p1": {"status": "running", "stages": [stage]}}}
        self.assertIsNone(key_stage(build))
        stage["status"] = "success"
        self.assertEqual(key_stage(build), ("p1", "stage"))
        build["pipelinesStatus"]["p2"] = build["pipelinesStatus"]["p1"]
        self.assertIsNone(key_stage(build))

    def test_key_parser_rejects_ambiguous_or_extra_data(self):
        from provider_cnb.build import public_key

        line = "RM_EPHEMERAL_KEY=" + "A" * 392
        self.assertEqual(public_key(["prefix " + line + "\r\n"]), bytes(294))
        for lines in ([line, line], [line + "x"], ["prefix" + line], ["A" * 3000]):
            with self.subTest(lines=lines), self.assertRaises(ValueError):
                public_key(lines)

    def test_fixed_core_display_shares_one_build_pool_and_subtracts_frozen_once(self):
        from provider_cnb.state import build_quota_from_cnb
        result = build_quota_from_cnb(
            {"ci_in_sec": {"free": 576000, "total": 999000}},
            {"ci_in_sec": 135, "freeze_ci_in_sec": 240},
        )
        pool, = result["dimensions"]
        self.assertEqual(pool["name"], "ci_cpu_core_hours")
        self.assertEqual(pool["runtime_reference"], {
            "platforms": ["Linux x64", "Linux ARM64"],
            "cpu_cores": 3, "remaining_minutes": 3197, "limit_minutes": 3200,
        })
        self.assertNotIn("spec_ids", pool)
        self.assertEqual(pool["display"]["spec_ids"], ["linux-x64", "linux-arm64"])
        self.assertEqual(pool["display"]["remaining"], 3197)

    def test_paid_total_and_missing_usage_do_not_count_as_free(self):
        from provider_cnb.state import remaining_free_core_seconds

        usage = {"ci_in_sec": 100, "freeze_ci_in_sec": 20}
        self.assertIsNone(remaining_free_core_seconds({"ci_in_sec": {"total": 10000}}, usage, "ci_in_sec"))
        allowance = {"ci_in_sec": {"free": 250, "total": 10000}}
        self.assertIsNone(remaining_free_core_seconds(allowance, {}, "ci_in_sec"))
        self.assertEqual(remaining_free_core_seconds(allowance, usage, "ci_in_sec"), 130)
