import importlib.util
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import call, patch


SOURCE = Path(__file__).resolve().parents[1] / "src/provider_local/runner_environment.py"
SPEC = importlib.util.spec_from_file_location("runner_environment", SOURCE)
env = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(env)


class RunnerEnvironmentTests(TestCase):
    def test_wrong_arch_exits_before_registering(self):
        with (
            TemporaryDirectory() as work,
            patch.object(sys, "argv", [str(SOURCE), "bootstrap", "linux", "arm64", work]),
            patch.object(env.platform, "system", return_value="Linux"),
            patch.object(env.platform, "machine", return_value="x86_64"),
            patch.object(env, "launch") as launch,
        ):
            with self.assertRaises(SystemExit) as failure:
                env.main()
            self.assertEqual(failure.exception.code, 1)
            launch.assert_not_called()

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
