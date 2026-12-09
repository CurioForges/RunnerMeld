"""CNB ordinary-build entry point for the shared hosted Runner."""
from __future__ import annotations

import argparse
import asyncio
import base64
import json
import os
import stat
import subprocess
import tempfile
import time
from pathlib import Path

from runnermeld_provider_base.host_control import read, sign
from runnermeld_provider_base.hosted_runtime import HostedRunner, private_unix_runtime, serve_hosted_runner
from runnermeld_provider_base.runner import parameters

from .bootstrap import Binding, unseal
from .build import EVENT, ownership_label
from .client import CnbClient, CnbApiError
from .state import API_BASE


class Mailbox:
    def __init__(self, client, binding):
        self.client = client
        self.binding = binding

    async def read(self, lane):
        b = self.binding
        return await self.client.read_mailbox(b.repo, b.revision, b.annotation(lane))

    async def write(self, lane, wire):
        b = self.binding
        await self.client.write_mailbox(b.repo, b.revision, b.annotation(lane), wire)

    async def read_command(self):
        return await self.read("command")

    async def write_fact(self, wire):
        await self.write("fact", wire)


async def receive_bootstrap(mailbox, file, public, target, *, deadline=90):
    """Never reuse a private key or accept a bootstrap for another run."""
    end = time.monotonic() + deadline
    fd = os.open(file, os.O_RDONLY | os.O_NOFOLLOW)
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(stream.fileno())
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
                or info.st_mode & 0o077 or info.st_nlink != 1 or not 1 <= info.st_size <= 4096):
            raise ValueError("Untrusted CNB bootstrap key file")
        pem = stream.read(4097)
    file.unlink()
    while time.monotonic() < end:
        try:
            wire = await mailbox.read("bootstrap")
        except CnbApiError as error:
            if not error.retryable:
                raise
            wire = None
        if wire is not None:
            return unseal(wire, pem, public, binding=mailbox.binding, target=target)
        await asyncio.sleep(2)
    raise TimeoutError("CNB bootstrap was not delivered")


def identity_from_env(env):
    if env.get("CNB_EVENT") != EVENT or env.get("CNB_IS_RETRY", "").lower() not in {"", "false"}:
        raise ValueError("Unexpected CNB build event or retry")
    binding = Binding(repo=env["CNB_REPO_SLUG"], revision=env["CNB_COMMIT"], build=env["CNB_BUILD_ID"],
                      pipeline=env["CNB_PIPELINE_ID"], resource=env["RM_RESOURCE_ID"],
                      operation=env["RM_OPERATION_ID"])
    target = parameters(json.loads(base64.b64decode(env["RM_TARGET"], validate=True)))
    binding.context(target)
    return binding, target


async def run(args):
    binding, target = identity_from_env(os.environ)
    public = bytes.fromhex(os.environ["RM_CONTROLLER_PUBLIC"])
    if len(public) != 32 or os.geteuid() != 0:
        raise ValueError("CNB requires its trusted root bootstrap")
    client = CnbClient(API_BASE, os.environ["CNB_TOKEN"], timeout=5)
    mailbox = Mailbox(client, binding)
    # All cloud auth stays in the controller process, never in spawned commands.
    private_key = Path.cwd() / ".runnermeld-bootstrap" / "key.pem"
    os.environ.clear()
    os.environ.update(PATH="/usr/local/bin:/usr/bin:/bin", LANG="C.UTF-8", HOME="/root")
    os.umask(0o077)
    token, key = await receive_bootstrap(mailbox, private_key, public, target)
    context = dict(run_id=binding.build, resource_id=binding.resource, operation_id=binding.operation)
    with tempfile.TemporaryDirectory(prefix="runnermeld-cnb-", dir="/var/tmp") as root:
        host = private_unix_runtime(Path(root), args.archive, args.archive_sha256, args.runner, args.runner_sha256,
                                    args.account, target=("linux", args.arch), clean_env=True)
        os.umask(0o022)
        native_target = {**target, "labels": [*target["labels"], ownership_label(binding.resource)]}
        await serve_hosted_runner(
            mailbox, HostedRunner(host, native_target, token), api_error=CnbApiError,
            decode=lambda wire: read(wire, key, **context, lane="command"),
            encode=lambda seq, value, rid: sign(key, **context, lane="fact", sequence=seq,
                                                 action=value, registration_id=rid),
            finish=lambda action, phase: (
                (action == "fence" and phase == "never_started")
                or (action in {"launch", "inspect", "graceful", "force"} and phase == "exited")),
        )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--arch", required=True, choices=("x64", "arm64"))
    parser.add_argument("--archive", required=True, type=Path)
    parser.add_argument("--archive-sha256", required=True)
    parser.add_argument("--runner", required=True, type=Path)
    parser.add_argument("--runner-sha256", required=True)
    parser.add_argument("--account", required=True)
    try:
        asyncio.run(run(parser.parse_args()))
    except (OSError, CnbApiError, ValueError, KeyError, subprocess.SubprocessError):
        parser.exit(1, "CNB RunnerMeld host could not complete\n")


if __name__ == "__main__":
    main()
