"""CircleCI macOS host: Gitea-backed transport, shared native Runner lifecycle."""
from __future__ import annotations

import argparse
import asyncio
import os
from pathlib import Path
import subprocess
import tempfile
from time import monotonic

from runnermeld_provider_base.host_control import read, sign
from runnermeld_provider_base.hosted_runtime import HostedRunner, private_unix_runtime, serve_hosted_runner

from .mailbox import GiteaMailbox, HostIdentity, MailboxError, derive_key, open_bootstrap


def host_identity(env):
    if env["RM_SOURCE_REVISION"] != env["CIRCLE_SHA1"]:
        raise ValueError("CircleCI checked out a different host revision")
    return HostIdentity(env["RM_PIPELINE_ID"], env["CIRCLE_WORKFLOW_ID"],
                        int(env["CIRCLE_BUILD_NUM"]), env["CIRCLE_SHA1"],
                        env["RM_RESOURCE_ID"], env["RM_OPERATION_ID"])


def ownership_label(resource):
    return "runnermeld-" + resource


async def bootstrap(mailbox, secret, *, deadline=90, interval=2):
    until = monotonic() + deadline
    while monotonic() < until:
        try:
            wire = await mailbox.read("bootstrap")
        except MailboxError:
            wire = None
        if wire is not None:
            return open_bootstrap(secret, mailbox.identity, wire)
        await asyncio.sleep(interval)
    raise TimeoutError("CircleCI host did not receive its bootstrap")


async def serve(mailbox, runtime, secret, *, interval=2):
    target, token = await bootstrap(mailbox, secret, interval=interval)
    identity = mailbox.identity
    key = derive_key(secret, identity, b"control")
    target["labels"] = [*target["labels"], ownership_label(identity.resource)]
    await serve_hosted_runner(
        mailbox, HostedRunner(runtime, target, token), api_error=MailboxError, interval=interval,
        decode=lambda wire: read(wire, key, **identity.scope(), lane="command"),
        encode=lambda sequence, action, native_id: sign(
            key, **identity.scope(), lane="fact", sequence=sequence,
            action=action, registration_id=native_id),
        finish=lambda action, phase: (action == "fence" and phase == "never_started")
                                    or (action != "register" and phase == "exited"),
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for argument in ("archive", "runner"):
        parser.add_argument(f"--{argument}", required=True, type=Path)
        parser.add_argument(f"--{argument}-sha256", required=True)
    parser.add_argument("--account", required=True)
    args = parser.parse_args()
    try:
        identity = host_identity(os.environ)
        token = os.environ["RM_MAILBOX_TOKEN"]
        mailbox = GiteaMailbox(os.environ["RM_MAILBOX_ORIGIN"], os.environ["RM_MAILBOX_REPO"],
                               os.environ["RM_MAILBOX_BRANCH"], token, identity)
        os.environ.clear()
        os.environ.update(PATH="/usr/local/bin:/usr/bin:/bin", LANG="en_US.UTF-8", HOME="/var/root")
        os.umask(0o077)
        # A retried entry point on this very same VM may not replay registration.
        Path(f"/var/tmp/runnermeld-circleci-claim-{identity.workflow}-{identity.job}").mkdir(mode=0o700)
        with tempfile.TemporaryDirectory(prefix="runnermeld-circleci-", dir="/var/tmp") as root:
            runtime = private_unix_runtime(Path(root), args.archive, args.archive_sha256,
                                           args.runner, args.runner_sha256, args.account,
                                           target=("macos", "arm64"))
            os.umask(0o022)
            asyncio.run(serve(mailbox, runtime, token))
    except (KeyError, OSError, TypeError, ValueError, subprocess.SubprocessError):
        parser.exit(1, "RunnerMeld CircleCI host could not start or verify its bootstrap\n")


if __name__ == "__main__":
    main()
