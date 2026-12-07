"""Verify the platform gate and integrity checks for a host artifact."""
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from runnermeld_provider_base import host_bundle


class HostBundleTests(unittest.TestCase):
    def test_verify_detects_wrong_target_and_changed_payload(self):
        names = ["LICENSE", "runner_environment.py", "host_bundle.py", "runnermeld-local-supervisor"]
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for name in names:
                (root / name).write_bytes(name.encode())
            manifest = {"format": 1, "os": "linux", "arch": "x64",
                        "sha256": {name: host_bundle.sha256(root / name) for name in names}}
            (root / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
            with patch.object(host_bundle, "host_target", return_value=("linux", "arm64")):
                with self.assertRaisesRegex(ValueError, "target"):
                    host_bundle.verify(root)
            with patch.object(host_bundle, "host_target", return_value=("linux", "x64")):
                self.assertEqual(host_bundle.verify(root), manifest)
                (root / "runnermeld-local-supervisor").write_bytes(b"modified")
                with self.assertRaisesRegex(ValueError, "checksum mismatch"):
                    host_bundle.verify(root)
