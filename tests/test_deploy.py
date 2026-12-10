import importlib.util
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

PATH = Path(__file__).resolve().parents[1] / "scripts" / "deploy.py"
SPEC = importlib.util.spec_from_file_location("deploy", PATH)
deploy = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(deploy)


class DeploymentTests(unittest.TestCase):
    def test_reuses_only_checksum_verified_cache(self):
        with tempfile.TemporaryDirectory() as directory:
            cache = Path(directory)
            artifact = cache / "package.tgz"
            artifact.write_bytes(b"pinned contents")
            expected = deploy.digest(artifact)
            self.assertEqual(deploy.fetch(cache, artifact.name, "/unused", expected, None), artifact)
            artifact.write_bytes(b"wrong contents")
            with self.assertRaisesRegex(ValueError, "SHA-256 mismatch"):
                deploy.fetch(cache, artifact.name, "/unused", expected, "not-a-real-token")
            self.assertEqual(artifact.read_bytes(), b"wrong contents")

    def test_runtime_configuration_binds_loopback_and_uses_requested_data_directory(self):
        with tempfile.TemporaryDirectory() as directory:
            data = Path(directory).resolve()
            config = deploy.configure(deploy.ROOT / "kernel_boot.json", "node", sys.executable,
                                      "cluster-bin", data, 18795)
            self.assertEqual(config["db_path"], str(data / "runner-meld-v3.db"))
            domains = {d["domain_id"]: d for d in config["domains"]}
            self.assertEqual(domains["web"]["ports"][0]["listen"], "127.0.0.1:18795")
            self.assertEqual(domains["cluster"]["command"], "cluster-bin")
            self.assertTrue(all(Path(d["working_dir"]).is_absolute() for d in domains.values()))

    def test_artifact_auth_is_not_inherited_by_deployment_subprocesses(self):
        with patch.dict(os.environ, {deploy.TOKEN: "not-a-real-token"}):
            result = deploy.command(sys.executable, "-c", f"import os; print({deploy.TOKEN!r} in os.environ)",
                                    capture=True)
        self.assertEqual(result.strip(), "False")


if __name__ == "__main__":
    unittest.main()
