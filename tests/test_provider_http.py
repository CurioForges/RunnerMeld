"""Run the same HTTP fault scenarios through the three actual adapters."""

import ssl
import sys
import unittest
import urllib.error
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from provider_azure_pipelines.client import AzurePipelinesApiError, AzurePipelinesClient
from provider_circleci.client import CircleCiApiError, CircleCiClient
from provider_cnb.client import CnbApiError, CnbClient


class ProviderHttpTests(unittest.IsolatedAsyncioTestCase):
    async def test_vendor_reads_retry_and_writes_are_not_replayed(self):
        azure = AzurePipelinesClient("https://azure.example.invalid", "org", "fixture-token")
        circleci = CircleCiClient("https://circleci.example.invalid", "fixture-token")
        cnb = CnbClient("https://cnb.example.invalid", "fixture-token")
        cases = [
            (AzurePipelinesApiError, lambda: azure.list_builds("runner"),
             lambda: azure.run_pipeline("runner", 7), b'{"value":[]}'),
            (CircleCiApiError, circleci.list_collaborations,
             lambda: circleci.trigger_pipeline("gh/org/runner"), b"[]"),
            (CnbApiError, lambda: cnb.get_charge_quota("org"),
             lambda: cnb.start_workspace("org/runner"), b'{"quota":[]}'),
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
