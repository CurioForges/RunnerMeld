import json
from pathlib import Path
import unittest

from runnermeld_provider_base.registration_contract import load_provider_registrations


class ProviderRegistrationContractTest(unittest.TestCase):
    def test_shared_declarations_preserve_wire_shape_without_registration_credentials(self):
        contract = Path(__file__).resolve().parents[1] / "docs/cluster-provider-v1.json"
        declarations = load_provider_registrations()
        self.assertEqual(declarations, json.loads(contract.read_text(encoding="utf-8"))["provider"])
        self.assertEqual(set(declarations), {"request_resource", "release_resource", "get_status"})

        request = declarations["request_resource"]["messages"][0]["data_schema"]
        self.assertEqual(set(request["properties"]), {"request_id", "spec_id", "runner"})
        self.assertFalse(request["additionalProperties"])
        runner = request["properties"]["runner"]
        self.assertEqual(set(runner["properties"]), {"gitea_url", "name", "labels", "mode"})
        self.assertFalse(runner["additionalProperties"])
