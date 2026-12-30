import contextlib
import io
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

import runnermeld_cli as deploy

ROOT = Path(__file__).resolve().parents[1]


class DeploymentTests(unittest.TestCase):
    def test_reuses_only_checksum_verified_cache(self):
        with tempfile.TemporaryDirectory() as directory:
            cache = Path(directory)
            artifact = cache / "package.tgz"
            artifact.write_bytes(b"pinned contents")
            expected = deploy.digest(artifact)
            self.assertEqual(deploy.fetch_release_asset(cache, artifact.name, "https://example.invalid", expected), artifact)
            artifact.write_bytes(b"wrong contents")
            with self.assertRaisesRegex(ValueError, "SHA-256 mismatch"):
                deploy.fetch_release_asset(cache, artifact.name, "https://example.invalid", expected)
            self.assertEqual(artifact.read_bytes(), b"wrong contents")

    def test_runtime_configuration_binds_loopback_and_uses_requested_data_directory(self):
        with tempfile.TemporaryDirectory() as directory:
            data = Path(directory).resolve()
            config = deploy.configure(ROOT / "kernel_boot.json", "node", sys.executable,
                                      "cluster-bin", data, 18795)
            self.assertEqual(config["db_path"], str(data / "runner-meld-v3.db"))
            domains = {d["domain_id"]: d for d in config["domains"]}
            self.assertEqual(domains["runnermeld_web"]["ports"][0]["listen"], "127.0.0.1:18795")
            self.assertEqual(domains["cluster"]["command"], "cluster-bin")
            self.assertTrue(all(Path(d["working_dir"]).is_absolute() for d in domains.values()))

    def test_public_requests_do_not_use_authorization(self):
        with tempfile.TemporaryDirectory() as directory:
            cache = Path(directory)
            for endpoint, asset in [(deploy.GITHUB_RELEASE + "/v0.0.6", "sdk.tgz"),
                                    (deploy.PROVIDER_HTTP_RELEASE, deploy.HTTP_WHEEL)]:
                with self.subTest(endpoint=endpoint), patch.object(
                    deploy, "download", return_value=cache / asset
                ) as download:
                    self.assertEqual(deploy.fetch_release_asset(cache, asset, endpoint, "hash"),
                                     cache / asset)
                    request = download.call_args.args[3]
                    self.assertEqual(request.full_url, endpoint + "/" + asset)
                    self.assertIsNone(request.get_header("Authorization"))

    def test_missing_public_asset_reports_cache_alternative(self):
        with tempfile.TemporaryDirectory() as directory:
            cache = Path(directory)
            failure = deploy.urllib.error.HTTPError(deploy.GITHUB_RELEASE, 404, "missing", {}, None)
            with patch.object(deploy, "download", side_effect=failure):
                with self.assertRaisesRegex(ValueError, "HTTP 404.*verified asset"):
                    deploy.fetch_release_asset(cache, "sdk.tgz", deploy.GITHUB_RELEASE + "/v0.0.6", "hash")

    def test_cli_deploy_dispatches_parsed_options(self):
        with patch.object(deploy, "prepare") as prepare:
            self.assertEqual(deploy.main(["deploy", "--project-dir", "checkout", "--port", "8875",
                                          "--data-dir", "state", "--assets", "cache", "--prepare-only"]), 0)
        args = prepare.call_args.args[0]
        self.assertEqual((args.project_dir, args.port, args.data_dir, args.assets, args.prepare_only),
                         (Path("checkout"), 8875, Path("state"), Path("cache"), True))

    def test_cli_help_requires_no_deployment_and_documents_options(self):
        for argv, expected in [(["--help"], "deploy"), (["deploy", "--help"], "--prepare-only")]:
            with self.subTest(argv=argv), contextlib.redirect_stdout(io.StringIO()) as stdout:
                with self.assertRaises(SystemExit) as done:
                    deploy.main(argv)
                self.assertEqual(done.exception.code, 0)
                self.assertIn(expected, stdout.getvalue())

    def test_wrong_checkout_fails_before_install(self):
        with tempfile.TemporaryDirectory() as directory, contextlib.redirect_stderr(io.StringIO()) as stderr:
            with self.assertRaises(SystemExit) as done:
                deploy.main(["deploy", "--project-dir", directory])
            self.assertEqual(done.exception.code, 1)
            self.assertIn("Not a RunnerMeld source checkout", stderr.getvalue())


if __name__ == "__main__":
    unittest.main()
