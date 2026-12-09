"""CircleCI run identity and local bootstrap encryption."""
from __future__ import annotations

import base64
import hmac
import json
import os
import re
from dataclasses import dataclass
from uuid import UUID

from runnermeld_provider_base.runner import parameters

WIRE_LIMIT = 4096


class HostChannelUnavailable(Exception):
    """The host session is unavailable."""


@dataclass(frozen=True)
class HostIdentity:
    pipeline: str
    workflow: str
    job: int
    revision: str
    resource: str
    operation: str

    def __post_init__(self):
        for value in (self.pipeline, self.workflow):
            try:
                if str(UUID(value)) != value:
                    raise ValueError
            except (ValueError, TypeError, AttributeError):
                raise ValueError("Expected canonical CircleCI run identifiers") from None
        if (type(self.job) is not int or not 0 < self.job < 2**53
                or not re.fullmatch(r"[0-9a-f]{40}", self.revision)
                or not re.fullmatch(r"cci-[0-9a-f]{32}", self.resource)
                or not isinstance(self.operation, str) or not 0 < len(self.operation) <= 160):
            raise ValueError("Invalid CircleCI job identity")

    def context(self):
        return json.dumps([self.pipeline, self.workflow, self.job, self.revision,
                           self.resource, self.operation], ensure_ascii=True,
                          separators=(",", ":")).encode("ascii")

    def scope(self):
        return {"run_id": self.workflow, "resource_id": self.resource, "operation_id": self.operation}


def derive_key(secret, identity, purpose):
    if not isinstance(secret, str) or not re.fullmatch(r"[A-Za-z0-9_.~-]{32,256}", secret):
        raise ValueError("Expected a valid CircleCI credential")
    if purpose not in {b"bootstrap", b"control"}:
        raise ValueError("Unknown host key purpose")
    return hmac.digest(secret.encode("ascii"), b"RunnerMeld CircleCI v1\0" + purpose + b"\0"
                       + identity.context(), "sha256")


def seal_bootstrap(secret, identity, target, registration_token):
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM

    target = _target(target)
    token = _registration_token(registration_token)
    clear = json.dumps([target, token], ensure_ascii=True, separators=(",", ":")).encode("ascii")
    nonce = os.urandom(12)
    wire = base64.b64encode(nonce + AESGCM(derive_key(secret, identity, b"bootstrap"))
                            .encrypt(nonce, clear, identity.context())).decode("ascii")
    if len(wire) > WIRE_LIMIT:
        raise ValueError("CircleCI bootstrap exceeds its size limit")
    return wire


def open_bootstrap(secret, identity, wire):
    from cryptography.exceptions import InvalidTag
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM

    if not isinstance(wire, str) or not 0 < len(wire) <= WIRE_LIMIT:
        raise ValueError("Invalid CircleCI bootstrap")
    try:
        raw = base64.b64decode(wire, validate=True)
        clear = AESGCM(derive_key(secret, identity, b"bootstrap")).decrypt(raw[:12], raw[12:], identity.context())
        target, token = json.loads(clear)
        return _target(target), _registration_token(token)
    except (InvalidTag, TypeError, ValueError, RecursionError):
        raise ValueError("Could not verify CircleCI bootstrap") from None


def _target(value):
    target = parameters(value)
    if not target["url"].startswith("https://"):
        raise ValueError("CircleCI requires a HTTPS Runner endpoint")
    return target


def _registration_token(value):
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9._~-]{1,256}", value):
        raise ValueError("Invalid Gitea registration credential")
    return value
