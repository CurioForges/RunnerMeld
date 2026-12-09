"""Azure job entry point: fixed, signed commands on one Build, native host execution."""

from __future__ import annotations

import argparse
from contextlib import nullcontext
import asyncio
import base64
import json
import os
from pathlib import Path
import subprocess
import tempfile
from time import monotonic
from shutil import copyfile

from runnermeld_provider_base import host_bundle
from runnermeld_provider_base.host_runtime import HostRuntime, verified_runner
from runnermeld_provider_base.runner import parameters

from .client import AzureJobClient, AzurePipelinesApiError
from .control import read, sign
from runnermeld_provider_base.hosted_runtime import HostedRunner, private_unix_runtime, serve_hosted_runner


def _windows_startup_timing(phase, started):
    if os.name == "nt":
        try:
            print(f"RunnerMeld startup phase={phase} elapsed_ms={round((monotonic() - started) * 1000)}",
                  flush=True)
        except OSError:
            pass  # Diagnostics must not change native lifecycle outcomes.


async def serve(client, runner, key, scope, *, interval=2, report_phase=None):
    return await serve_hosted_runner(
        client, runner, interval=interval, api_error=AzurePipelinesApiError, report_phase=report_phase,
        decode=lambda wire: read(wire, key, **scope, lane="command"),
        encode=lambda sequence, action, identity: sign(
            key, **scope, lane="fact", sequence=sequence, action=action, registration_id=identity),
    )


def private_runtime(root, archive, archive_sha, binary, binary_sha, account):
    os_name, _ = host_bundle.host_target()
    return private_unix_runtime(root, archive, archive_sha, binary, binary_sha, account,
                                target=(os_name, "x64"))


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
            report = _windows_startup_timing if os.name == "nt" else None
            runner = HostedRunner(host, target, token, report_phase=report)
            asyncio.run(serve(client, runner, key, scope, report_phase=report))
    except (KeyError, OSError, TypeError, ValueError, subprocess.SubprocessError):
        # Secret values must not end up in Azure task logs, even on errors.
        parser.exit(1, "RunnerMeld Azure host could not start\n")


if __name__ == "__main__":
    main()
