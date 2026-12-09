"""Authenticated bounded control frames shared by hosted Runners."""
from __future__ import annotations

import hashlib
import hmac
import json
import re

COMMANDS = frozenset({"register", "inspect", "prepare", "launch", "fence", "graceful", "force"})
FACTS = frozenset({"ready", "prepared", "registered", "running", "stopping", "exited", "never_started", "unknown"})


def _validate(key, run_id, resource_id, operation_id, lane, sequence, action, registration_id):
    if not isinstance(key, bytes) or len(key) != 32:
        raise ValueError("a per-run key is required")
    azure = (type(run_id) is int and 0 < run_id < 2**31
             and isinstance(resource_id, str) and re.fullmatch(r"azp-[0-9a-f]{32}", resource_id))
    cnb = (type(run_id) is str and re.fullmatch(r"[A-Za-z0-9_-]{1,200}", run_id)
           and isinstance(resource_id, str) and re.fullmatch(r"cnb-[0-9a-f]{32}", resource_id))
    circleci = (type(run_id) is str and re.fullmatch(
        r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", run_id)
        and isinstance(resource_id, str) and re.fullmatch(r"cci-[0-9a-f]{32}", resource_id))
    if (not (azure or cnb or circleci)
            or not isinstance(operation_id, str) or not 0 < len(operation_id) <= 160
            or type(sequence) is not int or not 0 < sequence < 2**31):
        raise ValueError("invalid hosted control identity")
    if lane == "command":
        if action not in COMMANDS or registration_id is not None:
            raise ValueError("unknown hosted command")
    elif lane == "fact":
        if action not in FACTS or (action == "registered") != (registration_id is not None):
            raise ValueError("unknown hosted fact")
        if registration_id is not None and (type(registration_id) is not int or not 0 < registration_id < 2**63):
            raise ValueError("invalid hosted identity fact")
    else:
        raise ValueError("unknown hosted control lane")


def _body(run_id, resource_id, operation_id, lane, sequence, action, registration_id):
    return json.dumps([1, run_id, resource_id, operation_id, lane, sequence, action, registration_id],
                      ensure_ascii=True, separators=(",", ":"))


def sign(key, *, run_id, resource_id, operation_id, lane, sequence, action, registration_id=None):
    _validate(key, run_id, resource_id, operation_id, lane, sequence, action, registration_id)
    body = _body(run_id, resource_id, operation_id, lane, sequence, action, registration_id)
    mac = hmac.digest(key, body.encode("ascii"), hashlib.sha256).hex()
    wire = mac + ":" + body
    if len(wire) > 1024:
        raise ValueError("hosted control message exceeds the size limit")
    return wire


def read(wire, key, *, run_id, resource_id, operation_id, lane):
    if type(wire) is not str or not 65 < len(wire) <= 1024:
        raise ValueError("invalid hosted control message")
    mac, separator, body = wire.partition(":")
    if not separator or not re.fullmatch(r"[0-9a-f]{64}", mac) or not body.isascii():
        raise ValueError("invalid hosted control signature")
    if not isinstance(key, bytes) or len(key) != 32 or not hmac.compare_digest(
            mac, hmac.digest(key, body.encode("ascii"), hashlib.sha256).hex()):
        raise ValueError("invalid hosted control signature")
    data = json.loads(body)
    if not isinstance(data, list) or len(data) != 8:
        raise ValueError("invalid hosted control message")
    version, actual_run, actual_resource, actual_op, actual_lane, actual_sequence, action, registration_id = data
    if type(action) is not str or type(version) is not int or version != 1:
        raise ValueError("invalid hosted control message")
    _validate(key, actual_run, actual_resource, actual_op, actual_lane, actual_sequence, action, registration_id)
    if (actual_run, actual_resource, actual_op, actual_lane) != (
            run_id, resource_id, operation_id, lane):
        raise ValueError("hosted control message belongs to another operation")
    return actual_sequence, action, registration_id


def verify(wire, key, *, run_id, resource_id, operation_id, lane, sequence):
    actual, action, registration_id = read(
        wire, key, run_id=run_id, resource_id=resource_id, operation_id=operation_id, lane=lane,
    )
    if actual != sequence:
        raise ValueError("hosted control sequence mismatch")
    return action, registration_id
