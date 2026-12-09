"""CircleCI macOS host session over the shared native Runner lifecycle."""
from __future__ import annotations

import asyncio
from time import monotonic

from runnermeld_provider_base.host_control import read, sign
from runnermeld_provider_base.hosted_runtime import HostedRunner, serve_hosted_runner

from .session import HostIdentity, HostChannelUnavailable, derive_key, open_bootstrap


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
        except HostChannelUnavailable:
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
        mailbox, HostedRunner(runtime, target, token), api_error=HostChannelUnavailable, interval=interval,
        decode=lambda wire: read(wire, key, **identity.scope(), lane="command"),
        encode=lambda sequence, action, native_id: sign(
            key, **identity.scope(), lane="fact", sequence=sequence,
            action=action, registration_id=native_id),
        finish=lambda action, phase: (action == "fence" and phase == "never_started")
                                    or (action != "register" and phase == "exited"),
    )
