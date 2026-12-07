"""Verify the platform gate and integrity checks for a host artifact."""
import hashlib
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

    def test_stage_pinned_archive_and_reject_bad_transport(self):
        import zipfile

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            zip_path = root / "job.zip"
            dest = root / "installed"
            payload = {name: name.encode() for name in host_bundle.payload_files("linux")}
            manifest = {"format": 1, "os": "linux", "arch": "x64",
                        "sha256": {name: hashlib.sha256(data).hexdigest()
                                   for name, data in payload.items()}}
            with zipfile.ZipFile(zip_path, "w") as package:
                package.writestr("manifest.json", json.dumps(manifest))
                for name, data in payload.items():
                    package.writestr(name, data)
            digest = host_bundle.sha256(zip_path)
            with patch.object(host_bundle, "host_target", return_value=("linux", "x64")):
                with self.assertRaisesRegex(ValueError, "digest"):
                    host_bundle.stage_archive(zip_path, "0" * 64, dest)
                self.assertFalse(dest.exists())
                self.assertEqual(host_bundle.stage_archive(zip_path, digest, dest), manifest)
                with self.assertRaisesRegex(ValueError, "already exists"):
                    host_bundle.stage_archive(zip_path, digest, dest)
                with zipfile.ZipFile(zip_path, "a") as package:
                    package.writestr("unexpected.txt", b"not part of the contract")
                with self.assertRaisesRegex(ValueError, "unexpected"):
                    host_bundle.stage_archive(zip_path, host_bundle.sha256(zip_path), root / "other")
                self.assertFalse((root / "other").exists())
