"""One-shot CircleCI Context bootstrap and host facts using shared frame/runtime code."""
from __future__ import annotations

from base64 import b64decode, b64encode
import binascii
import json
from time import monotonic, sleep

from runnermeld_provider_base.host_control import sign, verify
from runnermeld_provider_base.hosted_runtime import HostedRunner
from .shapes import job_name
from .session import HostIdentity, _registration_token, _target

FACT_PREFIX = "RUNNERMELD_HOST_FACT_V1 "
MAX_GRANT = 8192


def encode_grant(identity, key, target, token):
    grant = sign(key, **identity.scope(), lane="command", sequence=1, action="launch")
    payload = [identity.context().decode("ascii"), key.hex(), _target(target),
               _registration_token(token), grant]
    wire = b64encode(json.dumps(payload, ensure_ascii=True, separators=(",", ":")).encode("ascii")).decode("ascii")
    if len(wire) > MAX_GRANT:
        raise ValueError("CircleCI Context grant too large")
    return wire


def decode_grant(wire, identity):
    if not isinstance(wire, str) or not 0 < len(wire) <= MAX_GRANT:
        raise ValueError("Missing or invalid CircleCI Context grant")
    try:
        scope, key, target, token, command = json.loads(b64decode(wire, validate=True))
        if scope != identity.context().decode("ascii"):
            raise ValueError("Grant belongs to a different job")
        key = bytes.fromhex(key)
        if verify(command, key, **identity.scope(), lane="command", sequence=1) != ("launch", None):
            raise ValueError("Incorrect CircleCI launch grant")
        return key, _target(target), _registration_token(token)
    except (ValueError, TypeError, KeyError, AttributeError, binascii.Error):
        raise ValueError("Invalid CircleCI Context grant") from None


def run_one_shot(runtime, identity, wire, *, publish=print, wait=sleep, now=monotonic):
    key, target, token = decode_grant(wire, identity)
    target["labels"] = [*target["labels"], ownership_label(identity.resource)]
    runner = HostedRunner(runtime, target, token)

    def report(sequence, phase, rid=None):
        publish(FACT_PREFIX + sign(key, **identity.scope(), lane="fact", sequence=sequence,
                                  action=phase, registration_id=rid))

    phase, rid = runner.apply("register")
    if phase != "registered" or rid is None:
        raise ValueError("Native Runner registration did not return an identity")
    report(1, "registered", rid)
    if runner.apply("prepare") != ("prepared", None):
        raise ValueError("Native Runner preparation failed")
    phase, _ = runner.apply("launch")
    startup_deadline = now() + 60
    running_seen = False
    while True:
        if phase == "running":
            if not running_seen:
                report(2, "running")
                running_seen = True
        elif phase == "exited":
            report(3, "exited")
            return
        elif phase in {"unknown", "never_started"} and not running_seen and now() >= startup_deadline:
            raise TimeoutError("Native Runner did not produce a launch witness")
        wait(2)
        phase, _ = runner.inspect()


def ownership_label(resource):
    return "runnermeld-" + resource


def host_identity(env, spec_id):
    if (env["RM_SOURCE_REVISION"] != env["CIRCLE_SHA1"]
            or (env.get("RM_SPEC") or "macos-arm64") != spec_id
            or env["CIRCLE_JOB"] not in {job_name(spec_id), "native-runner"}):
        raise ValueError("Wrong CircleCI template revision or job")
    return HostIdentity(env["RM_PIPELINE_ID"], env["CIRCLE_WORKFLOW_ID"],
                        1, env["CIRCLE_SHA1"],
                        env["RM_RESOURCE_ID"], env["RM_OPERATION_ID"])
