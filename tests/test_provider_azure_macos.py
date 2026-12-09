from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import TestCase, mock

from provider_azure_pipelines import host_job
from runnermeld_provider_base import host_bundle, hosted_runtime


class MacosAzureHostTest(TestCase):
    def test_detects_intel_macos_by_actual_host(self):
        with mock.patch.object(host_bundle.platform, "system", return_value="Darwin"):
            with mock.patch.object(host_bundle.platform, "machine", return_value="x86_64"):
                self.assertEqual(host_bundle.host_target(), ("macos", "x64"))
            with mock.patch.object(host_bundle.platform, "machine", return_value="arm64"):
                self.assertEqual(host_bundle.host_target(), ("macos", "arm64"))

    def test_macos_uses_shared_runtime_with_native_exec_identity_drop(self):
        user = SimpleNamespace(pw_uid=550, pw_gid=550)
        with TemporaryDirectory() as tmp, mock.patch.dict("sys.modules", {"pwd": SimpleNamespace(getpwnam=lambda _: user)}):
            root = Path(tmp)
            runner = root / "download"
            runner.write_bytes(b"fixture")
            with mock.patch.object(host_bundle, "host_target", return_value=("macos", "x64")), \
                 mock.patch.object(host_job.os, "geteuid", return_value=0, create=True), \
                 mock.patch.object(host_job.os, "chown", create=True), \
                 mock.patch.object(host_bundle, "stage_archive"), \
                 mock.patch.object(hosted_runtime, "verified_runner"), \
                 mock.patch.object(hosted_runtime, "HostRuntime") as host:
                host_job.private_runtime(root, root / "bundle.zip", "a"*64, runner, "b"*64, "rm-gitea")

            launcher = root / "run-as-workload-user"
            source = launcher.read_text(encoding="utf-8")
            self.assertIn("os.setgroups([]); os.setgid(gid); os.setuid(uid)", source)
            self.assertIn("os.execv(sys.argv[4],sys.argv[4:])", source)
            self.assertNotIn("setpriv", source)
            host.assert_called_once_with(root / "work", root / "private" / "witness",
                                         root / "bundle" / "runnermeld-local-supervisor", launcher)


class LinuxHostedBoundaryTest(TestCase):
    def test_linux_arm64_can_use_shared_runtime_without_forwarding_host_environment(self):
        user = SimpleNamespace(pw_uid=1001, pw_gid=1002)
        with TemporaryDirectory() as tmp, mock.patch.dict("sys.modules", {"pwd": SimpleNamespace(getpwnam=lambda _: user)}):
            root = Path(tmp)
            runner = root / "download"
            runner.write_bytes(b"fixture")
            with mock.patch.object(host_bundle, "host_target", return_value=("linux", "arm64")), \
                 mock.patch.object(hosted_runtime.os, "geteuid", return_value=0, create=True), \
                 mock.patch.object(hosted_runtime.os, "chown", create=True), \
                 mock.patch.object(hosted_runtime.os, "getgrouplist", return_value=[1002], create=True), \
                 mock.patch.object(host_bundle, "stage_archive"), \
                 mock.patch.object(hosted_runtime, "verified_runner"), \
                 mock.patch.object(hosted_runtime, "HostRuntime"):
                with self.assertRaises(ValueError):
                    hosted_runtime.private_unix_runtime(root, root / "bundle.zip", "a"*64, runner, "b"*64,
                                                        "rm-gitea", target=("linux", "x64"), clean_env=True)
                hosted_runtime.private_unix_runtime(root, root / "bundle.zip", "a"*64, runner, "b"*64,
                                                    "rm-gitea", target=("linux", "arm64"), clean_env=True)

            launcher = (root / "run-as-workload-user").read_text(encoding="ascii")
            self.assertIn("--clear-groups --no-new-privs", launcher)
            self.assertIn('--ambient-caps=-all /usr/bin/env -i "HOME=$HOME" "PATH=$PATH"', launcher)
            self.assertIn('"PYTHONPATH='+chr(36)+'{PYTHONPATH-}"', launcher)
            self.assertNotIn("CNB_TOKEN", launcher)
