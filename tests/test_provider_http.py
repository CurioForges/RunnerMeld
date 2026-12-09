"""Run the same HTTP fault scenarios through the HTTP-backed adapters."""

import ssl
import sys
import unittest
import urllib.error
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from provider_circleci.client import CircleCiApiError, CircleCiClient, PipelineBinding


class ProviderHttpTests(unittest.IsolatedAsyncioTestCase):
    async def test_circleci_reads_retry_and_writes_are_not_replayed(self):
        circleci = CircleCiClient("https://circleci.example.invalid", "fixture-token")
        cases = [
            (CircleCiApiError, circleci.list_collaborations,
             lambda: circleci.trigger_bound_pipeline(
                 PipelineBinding("circleci/org/runner", "6a190aa9-d42b-47b6-bdb4-672e9364d064",
                                 "a7d0bd7c-810e-48a2-96a0-b065c351e5e8", "org/runner", "main"),
                 parameters={"rm_operation_id": "test"}), b"[]"),
        ]
        for error_type, read, write, payload in cases:
            with self.subTest(provider=error_type.__name__):
                fault = urllib.error.URLError(ssl.SSLEOFError(8, "UNEXPECTED_EOF_WHILE_READING"))
                response = MagicMock()
                response.__enter__.return_value.read.return_value = payload
                with patch("urllib.request.urlopen", side_effect=[fault, response, fault]) as open_url, patch(
                    "atelier_provider_http.asyncio.sleep", new_callable=AsyncMock
                ) as sleep:
                    await read()
                    with self.assertRaises(error_type) as outcome:
                        await write()
                self.assertTrue(outcome.exception.outcome_unknown)
                self.assertEqual([call.args[0].method for call in open_url.call_args_list], ["GET", "GET", "POST"])
                sleep.assert_awaited_once_with(0.5)
