import json
from io import BytesIO
from unittest import TestCase
from unittest.mock import patch
from urllib.error import HTTPError

from runnermeld_provider_base.runner import gitea_owned_runner

TARGET = {"url": "https://gitea.example.test", "name": "rm-fixture"}
MARKER = "rm-allocation-marker"


def runner(rid, name="other", owned=False):
    return {"id": rid, "name": name, "ephemeral": True, "busy": False, "status": "offline",
            "labels": [{"name": MARKER}] if owned else []}


def page(total, *rows):
    return {"total_count": total, "runners": list(rows)}


class OwnedRunnerInventoryTests(TestCase):
    def drive(self, payloads, expected):
        with patch("runnermeld_provider_base.runner.build_opener") as factory:
            opener = factory.return_value
            opener.open.side_effect = [
                p if isinstance(p, Exception) else BytesIO(json.dumps(p).encode()) for p in payloads
            ]
            if isinstance(expected, type) and issubclass(expected, Exception):
                with self.assertRaises(expected):
                    gitea_owned_runner(TARGET, "test-token", MARKER)
            else:
                self.assertEqual(gitea_owned_runner(TARGET, "test-token", MARKER), expected)
            return [c.args[0].full_url for c in opener.open.call_args_list]

    def test_exact_owner_is_on_later_page(self):
        owned = runner(9, TARGET["name"], True)
        urls = self.drive([page(2, runner(5)), page(2, owned), owned], 9)
        self.assertIn("?page=1&limit=", urls[0])
        self.assertIn("?page=2&limit=", urls[1])
        self.assertTrue(urls[2].endswith("/9"))

    def test_two_complete_scans_prove_absence(self):
        a, b = page(2, runner(1)), page(2, runner(2))
        self.assertEqual(len(self.drive([a, b, a, b], None)), 4)

    def test_duplicate_name_or_marker_is_a_conflict(self):
        owner = runner(2, TARGET["name"], True)
        for foreign in (runner(3, TARGET["name"]), runner(3, "different-name", True)):
            with self.subTest(foreign=foreign):
                self.drive([page(2, owner), page(2, foreign)], ValueError)

    def test_mixed_or_partial_inventory_cannot_prove_absence(self):
        a, b = page(2, runner(1)), page(2, runner(2))
        for payloads in ([a, page(2)], [a, a], [a, page(3, runner(2))],
                         [a, HTTPError(TARGET["url"], 503, "unavailable", {}, None)],
                         [a, b, a, page(2, runner(3))]):
            with self.subTest(payloads=payloads):
                self.drive(payloads, OSError)

    def test_match_disappearing_before_exact_read_is_not_absence(self):
        row = runner(2, TARGET["name"], True)
        self.drive([page(1, row), HTTPError(TARGET["url"], 404, "missing", {}, None)], OSError)
