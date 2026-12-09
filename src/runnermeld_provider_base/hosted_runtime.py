"""Host-side fixed commands and native Unix privilege boundary shared by cloud providers."""
from __future__ import annotations

import asyncio
import os
import shlex
import sys
import subprocess
from shutil import copyfile
from time import monotonic

from . import host_bundle
from .host_runtime import HostRuntime, native_fact, verified_runner


def apply_host_command(host, action: str) -> str:
    """The transport must verify the original Build, allocation and sequence first.

    The host passed here owns one already authenticated, bundle pinned to its actual OS and architecture.
    A successful request or process spawn is not evidence of Runner readiness.
    """
    if action == "prepare":
        host.control("prepare")
        return "prepared"
    if action == "launch":
        host.spawn(*host_bundle.host_target())
    elif action in {"fence", "graceful", "force"}:
        host.control(action)
    elif action != "inspect":
        raise ValueError("unknown hosted operation")
    return native_fact(host.control("inspect"))[0]


class HostedRunner:
    """A hosted job owns one native Runner. The launch witness stays private."""

    def __init__(self, host, target, registration_token, *, report_phase=None):
        self.host = host
        self.target = target
        self._token = registration_token
        self._report_phase = report_phase
        self._registration_id = None

    def _measure(self, phase, operation, *args):
        if self._report_phase is None:
            return operation(*args)
        started = monotonic()
        result = operation(*args)
        self._report_phase(phase, started)
        return result

    def apply(self, action):
        if action == "register":
            if self._registration_id is not None:
                return "registered", self._registration_id
            if self._token is None:
                return "unknown", None
            token, self._token = self._token, None
            self._measure("runner_registration", self.host.register, self.target, token)
            self._registration_id = self._measure("runner_identity", self.host.identity, self.target)
            if self._registration_id is None:
                return "unknown", None
            return "registered", self._registration_id
        if action in {"prepare", "launch"} and self._registration_id is None:
            return "unknown", None
        if action in {"prepare", "launch"}:
            phase = "host_prepare" if action == "prepare" else "runner_launch"
            return self._measure(phase, apply_host_command, self.host, action), None
        return apply_host_command(self.host, action), None

    def inspect(self):
        return native_fact(self.host.control("inspect"))[0], None


async def serve_hosted_runner(client, runner, *, decode, encode, api_error, interval=2, finish=None,
                              report_phase=None):
    """Process each accepted command once within this hosted job.

    A transient write failure retries the fact only. The entry point is not
    restartable on the same job: the native and registration effects might
    already have happened. A new job attempt must not consume those commands.
    """
    entered = monotonic() if report_phase is not None else None
    sequence = 0
    action = None
    fact = None
    published = None
    while True:
        # Until the exact receipt is written, do not move to a newer command.
        if fact is None or published == fact:
            try:
                wire = await client.read_command()
            except api_error:
                wire = None
            if wire is not None:
                try:
                    incoming, verb, _ = decode(wire)
                except (ValueError, TypeError, RecursionError):
                    pass
                else:
                    if incoming == sequence + 1:
                        sequence, action = incoming, verb
                        if action == "register" and report_phase is not None:
                            report_phase("wait_for_register", entered)
                        try:
                            result, identity = await asyncio.to_thread(runner.apply, action)
                        except (OSError, ValueError, subprocess.SubprocessError):
                            result, identity = "unknown", None
                        fact = encode(sequence, result, identity)
            if action in {"launch", "graceful", "force", "inspect", "fence"} and fact == published:
                try:
                    result, identity = await asyncio.to_thread(runner.inspect)
                except (OSError, ValueError, subprocess.SubprocessError):
                    result, identity = "unknown", None
                fact = encode(sequence, result, identity)
        if fact is not None and fact != published:
            try:
                await client.write_fact(fact)
            except api_error:
                pass
            else:
                published = fact
                if finish is not None and finish(action, result):
                    return
        await asyncio.sleep(interval)


def private_unix_runtime(root, archive, archive_sha, binary, binary_sha, account, *, target, clean_env=False):
    """Keep control and its process entirely outside the workload's user/group."""
    import pwd

    if clean_env and target[0] != "linux":
        raise ValueError("clean Unix workload environment requires Linux")
    user = pwd.getpwnam(account)
    os_name, arch = host_bundle.host_target()
    minimum_uid = 1000 if os_name == "linux" else 500
    if os.geteuid() != 0 or user.pw_uid < minimum_uid or user.pw_gid < 500:
        raise ValueError("expected root controller and a dedicated unprivileged Runner user")
    if os_name == "linux" and os.getgrouplist(account, user.pw_gid) != [user.pw_gid]:
        raise ValueError("Runner user has unexpected supplementary groups")
    if os_name not in {"macos", "linux"} or (os_name, arch) != target:
        raise ValueError("Unix bootstrap does not match its pinned host target")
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
        environment = (
            '/usr/bin/env -i "HOME=$HOME" "PATH=$PATH" "RUNNERMELD_ENVIRONMENT=${RUNNERMELD_ENVIRONMENT-}" "PYTHONPATH=${PYTHONPATH-}" '
            if clean_env else ""
        )
        launcher.write_text(
            "#!/bin/sh\n"
            f"export HOME={shlex.quote(str(home))}\n"
            f"umask 077\nexec /usr/bin/setpriv --reuid={user.pw_uid} --regid={user.pw_gid} "
            "--clear-groups --no-new-privs --bounding-set=-all --inh-caps=-all --ambient-caps=-all "
            f"{environment}{shlex.quote(str(pinned))} \"$@\"\n", encoding="ascii",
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
        raise ValueError("Hosted host bundle requires Windows x64")
    root = root.resolve(strict=True)
    credential = root / "private" / "account"
    work = root / "work"
    # These boundaries are provisioned by the Hosted Windows bootstrap. Never
    # accept a writable checkout or a missing account as an ordinary Local run.
    if not credential.is_file() or not work.is_dir() or not root.name.startswith("RunnerMeldHost-"):
        raise ValueError("Hosted Windows workload boundary was not prepared")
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
