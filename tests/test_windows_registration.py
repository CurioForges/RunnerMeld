import contextlib
import io
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from runnermeld_provider_base import host_runtime


@unittest.skipUnless(os.name == "nt", "Windows alternate identity path")
class WindowsRegistrationTests(unittest.TestCase):
    def test_profile_selection_and_output_filter(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            helper = root / "helper.exe"
            runner = root / "runner.exe"
            helper.touch()
            runner.touch()
            runtime = host_runtime.HostRuntime(root / "work", root / "witness", helper, runner)
            target = {"mode": "ephemeral", "url": "https://example.com", "name": "test", "labels": ["windows"]}
            sample = (b"discard this line\n"
                      b"RunnerMeld startup phase=register_spawn elapsed_ms=27\n"
                      b"RunnerMeld startup phase=register_child_wait elapsed_ms=42\n"
                      b"RunnerMeld startup phase=register_spawn elapsed_ms=secret\n")
            for enabled, expected in [("0", "register"), ("1", "register-no-profile")]:
                with self.subTest(enabled=enabled), patch.dict(os.environ, {
                    "RM_WINDOWS_EXEC_CREDENTIAL_FILE": "not-read-in-test",
                    "RM_WINDOWS_REGISTER_NO_PROFILE": enabled,
                }), patch.object(host_runtime.subprocess, "run", return_value=subprocess.CompletedProcess([], 0, sample)) as run:
                    output = io.StringIO()
                    with contextlib.redirect_stdout(output):
                        runtime.register(target, "fake-test-token")
                    argv = run.call_args.args[0]
                    self.assertEqual(argv, [str(helper), expected, str(runner)])
                    self.assertEqual(run.call_args.kwargs["stderr"], subprocess.DEVNULL)
                    self.assertNotIn("fake-test-token", str(argv))
                    self.assertIn(b"fake-test-token", run.call_args.kwargs["input"])
                    self.assertEqual(output.getvalue().splitlines(), [
                        "RunnerMeld startup phase=register_spawn elapsed_ms=27",
                        "RunnerMeld startup phase=register_child_wait elapsed_ms=42",
                    ])

