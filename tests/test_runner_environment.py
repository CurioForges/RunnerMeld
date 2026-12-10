import importlib.util
import json
import zipfile
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import call, patch


SOURCE = Path(__file__).resolve().parents[1] / "src/runnermeld_provider_base/runner_environment.py"
SPEC = importlib.util.spec_from_file_location("runner_environment", SOURCE)
env = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(env)


class RunnerEnvironmentTests(TestCase):
    def test_wrong_arch_cannot_prepare(self):
        with (
            TemporaryDirectory() as work,
            patch.object(sys, "argv", [str(SOURCE), "prepare", "linux", "arm64", work]),
            patch.object(env.platform, "system", return_value="Linux"),
            patch.object(env.platform, "machine", return_value="x86_64"),
        ):
            with self.assertRaises(SystemExit) as failure:
                env.main()
            self.assertEqual(failure.exception.code, 1)

    def test_satisfied_profile_skips_download(self):
        with (
            TemporaryDirectory() as work,
            patch.object(env.platform, "system", return_value="Linux"),
            patch.object(env.platform, "machine", return_value="aarch64"),
            patch.object(env.shutil, "which", return_value="/usr/bin/tool"),
            patch.object(env, "output", side_effect=[
                "git", "curl", "tar", "", "arm64 22.23.5", "10.9.9", "jq-1.7", "pip 24.0 fixture",
            ]),
            patch.object(env, "download") as download,
        ):
            report = env.prepare("linux", "arm64", Path(work))
            self.assertEqual(report, {
                "profile": "runnermeld-base-v2", "os": "linux", "arch": "arm64",
                "node": "22.23.5", "npm": "10.9.9", "jq": "jq-1.7", "pip": "24.0",
            })
            download.assert_not_called()

    def test_restricted_windows_does_not_reuse_launcher_node(self):
        with (
            TemporaryDirectory() as directory,
            patch.dict(env.os.environ, {"PATH": "launcher-private", "RM_WINDOWS_EXEC_CREDENTIAL_FILE": "configured"}, clear=True),
            patch.object(env, "verified_artifact") as fetch,
            patch.object(env.subprocess, "run") as extract,
            patch.object(env, "versions", return_value=("22.23.5", "10.9.9")) as probe,
        ):
            work = Path(directory)
            name = env.node_distribution("windows", "x64")
            def unpack(argv, **_kwargs):
                self.assertEqual(Path(argv[-1]), work, 'extract under the workload ACL, not the launcher temp ACL')
                stage = Path(argv[-1]) / name
                stage.mkdir()
                (stage / "node.exe").touch()
            extract.side_effect = unpack
            self.assertEqual(env.prepare_node("windows", "x64", work), ("22.23.5", "10.9.9"))
            self.assertEqual(env.os.environ["PATH"].split(env.os.pathsep), [str(work / name), "launcher-private"])
            probe.assert_called_once_with(True, "x64")
            fetch.assert_called_once()
            self.assertEqual(fetch.call_args.args[2], env.NODE_HASHES[("windows", "x64")])

    def test_ci_tools_use_matching_artifacts_when_missing(self):
        with (
            TemporaryDirectory() as directory,
            patch.dict(env.os.environ, {"PATH": "original", "PYTHONPATH": "project"}, clear=True),
            patch.object(env, "output", side_effect=[
                FileNotFoundError(), "jq-1.8.2", env.subprocess.CalledProcessError(1, "python"),
                "pip 25.3 fixture",
            ]),
            patch.object(env, "cached_download") as fetch,
        ):
            work = Path(directory)
            jq = work / "jq-1.8.2" / "jq.exe"
            wheel = work / "pip-25.3-py3-none-any.whl"
            self.assertEqual(env.prepare_ci_tools("windows", "arm64", work), ("jq-1.8.2", "25.3"))
            self.assertEqual(fetch.call_args_list, [
                call("https://github.com/jqlang/jq/releases/download/jq-1.8.2/jq-windows-arm64.exe",
                     jq, env.JQ_HASHES[("windows", "arm64")], executable=True),
                call(env.PIP_WHEEL_URL, wheel, env.PIP_HASH),
            ])
            self.assertEqual(env.os.environ["PATH"].split(env.os.pathsep), [str(jq.parent), "original"])
            self.assertEqual(env.os.environ["PYTHONPATH"].split(env.os.pathsep), [str(wheel), "project"])

    def test_bundle_is_reproducible_and_preserves_pinned_upstream_files(self):
        with TemporaryDirectory() as temp, patch.dict(env.os.environ, {}, clear=True):
            root = Path(temp)
            first, second = root / "a", root / "b"
            first.mkdir()
            second.mkdir()
            payloads = {"node.tar.gz": b"node fixture", "jq-linux-amd64": b"jq fixture", "pip.whl": b"pip fixture"}
            artifacts = {
                tool: (name, "https://example.invalid/" + name, env.hashlib.sha256(data).hexdigest())
                for tool, (name, data) in zip(("node", "jq", "pip"), payloads.items())
            }
            def fixture_download(url, path):
                path.write_bytes(payloads[url.rsplit("/", 1)[1]])
            with patch.object(env, "base_artifacts", return_value=artifacts), patch.object(
                env, "download", side_effect=fixture_download
            ):
                pack = env.build_bundle("linux", "x64", first)
            unpacked = root / "unpacked"
            with zipfile.ZipFile(pack["package"]) as bundle:
                self.assertEqual(sorted(bundle.namelist()), sorted(["manifest.json", *payloads]))
                manifest = json.loads(bundle.read("manifest.json"))
                self.assertEqual(manifest["profile"], env.PROFILE)
                self.assertEqual((manifest["os"], manifest["arch"]), ("linux", "x64"))
                for name, content in payloads.items():
                    self.assertEqual(bundle.read(name), content)
                bundle.extractall(unpacked)
            with patch.dict(env.os.environ, {"RUNNERMELD_BASE_BUNDLE_DIR": str(unpacked)}), patch.object(
                env, "base_artifacts", return_value=artifacts
            ), patch.object(env, "download") as network:
                repeated = env.build_bundle("linux", "x64", second)
                self.assertEqual(pack["sha256"], repeated["sha256"])
                self.assertEqual(Path(pack["package"]).read_bytes(), Path(repeated["package"]).read_bytes())
                self.assertEqual(
                    (first / (Path(pack["package"]).name + ".sha256")).read_text(),
                    f"{pack['sha256']}  {Path(pack['package']).name}\n",
                )
                network.assert_not_called()

    def test_bundle_digest_failure_publishes_nothing_and_never_falls_back_to_network(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            unpacked, output = root / "unpacked", root / "out"
            unpacked.mkdir()
            output.mkdir()
            artifacts = env.base_artifacts("windows", "x64")
            filename = artifacts["node"][0]
            (unpacked / filename).write_bytes(b"corrupt")
            with patch.dict(env.os.environ, {"RUNNERMELD_BASE_BUNDLE_DIR": str(unpacked)}), patch.object(
                env, "download"
            ) as network:
                with self.assertRaisesRegex(RuntimeError, "checksum mismatch"):
                    env.build_bundle("windows", "x64", output)
                with self.assertRaisesRegex(ValueError, "unsupported"):
                    env.build_bundle("windows", "x86", output)
                network.assert_not_called()
            self.assertEqual(list(output.iterdir()), [])

    def test_verified_artifact_is_reused_by_later_bootstrap(self):
        contents = b"fixture artifact"
        digest = env.hashlib.sha256(contents).hexdigest()
        with (
            TemporaryDirectory() as directory,
            patch.object(env, "download", side_effect=lambda url, path: path.write_bytes(contents)) as fetch,
        ):
            target = Path(directory) / "tool" / "artifact"
            env.cached_download("https://example.invalid/artifact", target, digest)
            env.cached_download("https://example.invalid/artifact", target, digest)
            self.assertEqual(target.read_bytes(), contents)
            fetch.assert_called_once()
