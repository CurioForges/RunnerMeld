import importlib.util
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch


SOURCE = Path(__file__).resolve().parents[1] / "src/cluster/src/runner_environment.py"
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
            patch.object(env, "output", side_effect=["git", "curl", "tar", "", "arm64 22.23.5", "10.9.9"]),
            patch.object(env, "download") as download,
        ):
            report = env.prepare("linux", "arm64", Path(work))
            self.assertEqual(report, {
                "profile": "runnermeld-base-v1", "os": "linux", "arch": "arm64",
                "node": "22.23.5", "npm": "10.9.9",
            })
            download.assert_not_called()
