"""Azure job entry point: fixed, signed commands on one Build, native host execution."""

from __future__ import annotations

import argparse
from contextlib import nullcontext
import asyncio
import base64
import json
import os
from pathlib import Path
import shlex
import subprocess
import sys
import tempfile
from time import monotonic
from shutil import copyfile

from runnermeld_provider_base import host_bundle
from runnermeld_provider_base.host_runtime import HostRuntime, native_fact, verified_runner
from runnermeld_provider_base.runner import parameters

from .client import AzureJobClient, AzurePipelinesApiError
from .control import read, sign
from .host_commands import apply_host_command


def _windows_startup_timing(phase, started):
    if os.name == "nt":
        print(f"RunnerMeld startup phase={phase} elapsed_ms={round((monotonic() - started) * 1000)}",
              flush=True)


class HostedRunner:
    """An Azure job owns one native runner. The launch witness stays private."""

    def __init__(self, host, target, registration_token):
        self.host = host
        self.target = target
        self._token = registration_token
        self._registration_id = None

    def apply(self, action):
        if action == "register":
            if self._registration_id is not None:
                return "registered", self._registration_id
            if self._token is None:
                return "unknown", None
            token, self._token = self._token, None
            started = monotonic()
            self.host.register(self.target, token)
            _windows_startup_timing("runner_registration", started)
            started = monotonic()
            self._registration_id = self.host.identity(self.target)
            _windows_startup_timing("runner_identity", started)
            if self._registration_id is None:
                return "unknown", None
            return "registered", self._registration_id
        if action in {"prepare", "launch"} and self._registration_id is None:
            return "unknown", None
        started = monotonic()
        fact = apply_host_command(self.host, action)
        if action in {"prepare", "launch"}:
            _windows_startup_timing("host_prepare" if action == "prepare" else "runner_launch", started)
        return fact, None

    def inspect(self):
        return native_fact(self.host.control("inspect"))[0], None


async def serve(client, runner, key, scope, *, interval=2):
    """Process each accepted command once within this hosted job.

    A transient write failure retries the fact only. The entry point is not
    restartable on the same job: the native and registration effects might
    already have happened. A new job attempt must not consume those commands.
    """
    entered = monotonic()
    sequence = 0
    action = None
    fact = None
    published = None
    while True:
        # Until the exact receipt is written, do not move to a newer command.
        if fact is None or published == fact:
            try:
                wire = await client.read_command()
            except AzurePipelinesApiError:
                wire = None
            if wire is not None:
                try:
                    incoming, verb, _ = read(wire, key, **scope, lane="command")
                except (ValueError, TypeError, RecursionError):
                    pass
                else:
                    if incoming == sequence + 1:
                        sequence, action = incoming, verb
                        if action == "register":
                            _windows_startup_timing("wait_for_register", entered)
                        try:
                            result, identity = await asyncio.to_thread(runner.apply, action)
                        except (OSError, ValueError, subprocess.SubprocessError):
                            result, identity = "unknown", None
                        fact = sign(key, **scope, lane="fact", sequence=sequence,
                                    action=result, registration_id=identity)
            if action in {"launch", "graceful", "force", "inspect", "fence"} and fact == published:
                try:
                    result, identity = await asyncio.to_thread(runner.inspect)
                except (OSError, ValueError, subprocess.SubprocessError):
                    result, identity = "unknown", None
                fact = sign(key, **scope, lane="fact", sequence=sequence,
                            action=result, registration_id=identity)
        if fact is not None and fact != published:
            try:
                await client.write_fact(fact)
            except AzurePipelinesApiError:
                pass
            else:
                published = fact
        await asyncio.sleep(interval)


def private_runtime(root, archive, archive_sha, binary, binary_sha, account):
    """Keep control and its process entirely outside the workload's user/group."""
    import pwd

    user = pwd.getpwnam(account)
    os_name, arch = host_bundle.host_target()
    minimum_uid = 1000 if os_name == "linux" else 500
    if os.geteuid() != 0 or user.pw_uid < minimum_uid or user.pw_gid < 500:
        raise ValueError("expected root controller and a dedicated unprivileged Runner user")
    if os_name == "linux" and os.getgrouplist(account, user.pw_gid) != [user.pw_gid]:
        raise ValueError("Runner user has unexpected supplementary groups")
    if os_name not in {"macos", "linux"} or arch != "x64":
        raise ValueError("Azure Unix bootstrap does not match its host")
    # The job must prepare a fresh locked filesystem before launching any Runner.
    root.chmod(0o755)
    bundle = root / "bundle"
    host_bundle.stage_archive(archive, archive_sha, bundle)
    private = root / "private"
    private.mkdir(mode=0o700)
    witness = private / "witness"
    witness.mkdir(mode=0o700)

    # Do not invoke a binary from an agent checkout or job-writable directory.
    pinned = root / "native-runner"
    copyfile(binary, pinned)
    pinned.chmod(0o755)
    verified_runner(pinned, binary_sha)
    work = root / "work"
    work.mkdir(mode=0o770)
    os.chown(work, 0, user.pw_gid)
    work.chmod(0o770)
    home = root / "home"
    home.mkdir(mode=0o700)
    os.chown(home, user.pw_uid, user.pw_gid)
    launcher = root / "run-as-workload-user"
    if os_name == "linux":
        # setpriv execs in place: the shared supervisor owns the exact child PID.
        launcher.write_text(
            "#!/bin/sh\n"
            f"export HOME={shlex.quote(str(home))}\n"
            f"umask 077\nexec /usr/bin/setpriv --reuid={user.pw_uid} --regid={user.pw_gid} "
            "--clear-groups --no-new-privs --bounding-set=-all --inh-caps=-all --ambient-caps=-all "
            f"{shlex.quote(str(pinned))} \"$@\"\n", encoding="ascii",
        )
    else:
        # macOS has no setpriv. The root-owned launcher relinquishes all
        # controller credentials and execs the exact child without a sudo parent.
        launcher.write_text(
            "#!/bin/sh\n"
            f"exec {shlex.quote(sys.executable)} -I -c "
            + shlex.quote(
                "import os,sys; uid=int(sys.argv[1]); gid=int(sys.argv[2]); "
                "os.setgroups([]); os.setgid(gid); os.setuid(uid); "
                "(os.getuid() == os.geteuid() == uid and os.getgid() == os.getegid() == gid) or sys.exit(1); "
                "os.environ['HOME']=sys.argv[3]; os.umask(0o077); "
                "os.execv(sys.argv[4],sys.argv[4:])"
            )
            + f" {user.pw_uid} {user.pw_gid} {shlex.quote(str(home))} {shlex.quote(str(pinned))} \"$@\"\n",
            encoding="utf-8",
        )
    launcher.chmod(0o755)
    (work / "daemon.log").touch(mode=0o600, exist_ok=False)
    return HostRuntime(work, witness, bundle / host_bundle.supervisor_filename(os_name), launcher)


def private_windows_runtime(root, archive, archive_sha, binary, binary_sha):
    if host_bundle.host_target() != ("windows", "x64"):
        raise ValueError("Azure host bundle requires Windows x64")
    root = root.resolve(strict=True)
    credential = root / "private" / "account"
    work = root / "work"
    # These boundaries are provisioned by the Azure Windows bootstrap. Never
    # accept a writable checkout or a missing account as an ordinary Local run.
    if not credential.is_file() or not work.is_dir() or not root.name.startswith("RunnerMeldHost-"):
        raise ValueError("Azure Windows workload boundary was not prepared")
    bundle = root / "bundle"
    host_bundle.stage_archive(archive, archive_sha, bundle)
    witness = root / "private" / "witness"
    witness.mkdir()
    pinned = root / "native-runner.exe"
    copyfile(binary, pinned)
    verified_runner(pinned, binary_sha)
    home = work / "home"
    scratch = work / "tmp"
    for folder in (home, scratch, home / "AppData" / "Roaming", home / "AppData" / "Local"):
        folder.mkdir(parents=True, exist_ok=True)
    os.environ.update(RM_WINDOWS_EXEC_CREDENTIAL_FILE=str(credential), HOME=str(home), USERPROFILE=str(home),
                      APPDATA=str(home / "AppData" / "Roaming"), LOCALAPPDATA=str(home / "AppData" / "Local"),
                      TEMP=str(scratch), TMP=str(scratch))
    return HostRuntime(work, witness, bundle / host_bundle.supervisor_filename("windows"), pinned)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--archive-sha256", required=True)
    parser.add_argument("--runner", type=Path, required=True)
    parser.add_argument("--runner-sha256", required=True)
    parser.add_argument("--account")
    parser.add_argument("--windows-root", type=Path)
    args = parser.parse_args()
    try:
        if os.environ.get("RM_JOB_ATTEMPT") != "1":
            raise ValueError("retry on the same hosted job is not supported")
        build = int(os.environ["RM_BUILD_ID"])
        client = AzureJobClient(os.environ["RM_COLLECTION"], os.environ["RM_PROJECT"], build,
                                os.environ["RM_JOB_TOKEN"])
        key = bytes.fromhex(os.environ["RM_CONTROL_KEY"])
        token = os.environ["RM_REGISTER_TOKEN"]
        target = parameters(json.loads(base64.b64decode(os.environ["RM_TARGET"], validate=True)))
        if not target["url"].startswith("https://") or not token or token.startswith("$("):
            raise ValueError("expected HTTPS Runner endpoint and a secret registration token")
        scope = dict(run_id=build, resource_id=os.environ["RM_RESOURCE_ID"],
                     operation_id=os.environ["RM_OPERATION_ID"])
        sign(key, **scope, lane="fact", sequence=1, action="unknown")
        # An allowlist, not subtraction of known variable names. In particular
        # the shared host's inherited environment must not contain job secrets.
        node = os.environ.get("RUNNERMELD_AZURE_NODE")
        if os.name == "nt":
            if args.windows_root is None or args.account is not None:
                raise ValueError("expected a prepared Windows boundary")
            allow = {"PATH", "SYSTEMROOT", "WINDIR", "SYSTEMDRIVE", "PROGRAMDATA",
                     "PROGRAMFILES", "COMSPEC", "PATHEXT"}
            system = {k: v for k, v in os.environ.items() if k.upper() in allow}
            directory = nullcontext(args.windows_root)
        else:
            if not args.account or args.windows_root is not None:
                raise ValueError("expected a dedicated Unix account")
            macos = host_bundle.host_target()[0] == "macos"
            system = {"PATH": "/usr/local/bin:/usr/bin:/bin",
                      "LANG": "en_US.UTF-8" if macos else "C.UTF-8",
                      "HOME": "/var/root" if macos else "/root"}
            directory = tempfile.TemporaryDirectory(prefix="runnermeld-azure-", dir="/var/tmp")
        os.environ.clear()
        os.environ.update(system)
        if node:
            os.environ["RUNNERMELD_AZURE_NODE"] = node
        os.umask(0o077)
        with directory as root:
            if os.name == "nt":
                started = monotonic()
                host = private_windows_runtime(Path(root), args.archive, args.archive_sha256,
                                               args.runner, args.runner_sha256)
                _windows_startup_timing("bundle_and_hashes", started)
            else:
                host = private_runtime(Path(root), args.archive, args.archive_sha256, args.runner,
                                       args.runner_sha256, args.account)
            # Shared tool preparation must leave its binaries readable by the workload.
            os.umask(0o022)
            asyncio.run(serve(client, HostedRunner(host, target, token), key, scope))
    except (KeyError, OSError, TypeError, ValueError, subprocess.SubprocessError):
        # Secret values must not end up in Azure task logs, even on errors.
        parser.exit(1, "RunnerMeld Azure host could not start\n")


if __name__ == "__main__":
    main()
