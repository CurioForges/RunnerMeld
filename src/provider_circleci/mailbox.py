"""Private Gitea transport for one CircleCI hosted job.

The mailbox account is scoped to a dedicated repository, not the Gitea instance
administrator. Git history contains encrypted bootstrap and authenticated
control frames, never a plaintext PAT or Runner registration credential.
"""
from __future__ import annotations

import asyncio
import base64
import hmac
import json
import os
import re
from dataclasses import dataclass
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode, urlsplit
from urllib.request import Request, build_opener
from uuid import UUID

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from runnermeld_provider_base.runner import NoRedirect, parameters

LANES = frozenset({"bootstrap", "command", "fact"})
WIRE_LIMIT = 4096


class MailboxError(Exception):
    """The mailbox operation or its outcome cannot be relied on."""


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

    def path(self, lane):
        if lane not in LANES:
            raise ValueError("Unknown mailbox lane")
        return f"circleci/{self.resource}/{self.workflow}/{self.job}/{lane}.txt"


def derive_key(secret, identity, purpose):
    if not isinstance(secret, str) or not re.fullmatch(r"[A-Za-z0-9_-]{32,256}", secret):
        raise ValueError("A dedicated high-entropy mailbox token is required")
    if purpose not in {b"bootstrap", b"control"}:
        raise ValueError("Unknown mailbox key purpose")
    return hmac.digest(secret.encode("ascii"), b"RunnerMeld CircleCI v1\0" + purpose + b"\0"
                       + identity.context(), "sha256")


def seal_bootstrap(secret, identity, target, registration_token):
    target = _target(target)
    token = _registration_token(registration_token)
    clear = json.dumps([target, token], ensure_ascii=True, separators=(",", ":")).encode("ascii")
    nonce = os.urandom(12)
    wire = base64.b64encode(nonce + AESGCM(derive_key(secret, identity, b"bootstrap"))
                            .encrypt(nonce, clear, identity.context())).decode("ascii")
    if len(wire) > WIRE_LIMIT:
        raise ValueError("CircleCI bootstrap exceeds mailbox size")
    return wire


def open_bootstrap(secret, identity, wire):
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


class GiteaMailbox:
    def __init__(self, origin, repository, branch, token, identity):
        parsed = urlsplit(origin)
        if (parsed.scheme != "https" or not parsed.hostname or parsed.username is not None
                or parsed.password is not None or parsed.path not in {"", "/"}
                or parsed.query or parsed.fragment
                or not re.fullmatch(r"[A-Za-z0-9_-][A-Za-z0-9_.-]*/[A-Za-z0-9_-][A-Za-z0-9_.-]*", repository)
                or not re.fullmatch(r"[A-Za-z0-9_-][A-Za-z0-9_.-]{0,127}", branch)
                or not isinstance(token, str) or not re.fullmatch(r"[A-Za-z0-9_-]{32,256}", token)):
            raise ValueError("Invalid private Gitea mailbox configuration")
        self.repo_url = f"{origin.rstrip('/')}/api/v1/repos/{repository}"
        self.base = self.repo_url + "/contents/"
        self.branch = branch
        self._token = token
        self.identity = identity
        self._opener = build_opener(NoRedirect())

    def _query(self, method, lane, body=None):
        url = self.repo_url if lane is None else self.base + quote(self.identity.path(lane), safe="/")
        payload = None
        if body is None:
            if lane is not None:
                url += "?" + urlencode({"ref": self.branch})
        else:
            payload = json.dumps({**body, "branch": self.branch}, separators=(",", ":")).encode("ascii")
        request = Request(url, data=payload, method=method, headers={
            "Authorization": f"token {self._token}", "Accept": "application/json",
            "Content-Type": "application/json",
        })
        try:
            with self._opener.open(request, timeout=5) as response:
                if method != "GET":
                    return None
                raw = response.read(16385)
                if len(raw) > 16384:
                    raise MailboxError("Oversized mailbox response")
                return json.loads(raw)
        except HTTPError as err:
            err.close()
            if method == "GET" and err.code == 404:
                return None
            raise MailboxError(f"Gitea mailbox HTTP {err.code}") from None
        except (OSError, URLError, ValueError, RecursionError):
            raise MailboxError("Gitea mailbox request unavailable") from None

    async def preflight(self):
        row = await asyncio.to_thread(self._query, "GET", None)
        if (not isinstance(row, dict) or row.get("private") is not True
                or row.get("archived") is not False
                or not isinstance(row.get("permissions"), dict)
                or row["permissions"].get("push") is not True):
            raise MailboxError("Mailbox repository must be private and writable")

    async def load(self, lane):
        row = await asyncio.to_thread(self._query, "GET", lane)
        if row is None:
            return None, None
        try:
            sha = row["sha"]
            if (row["type"] != "file" or row["encoding"] != "base64"
                    or row["path"] != self.identity.path(lane)
                    or not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", sha)
                    or not 0 < len(row["content"]) <= 6000):
                raise ValueError
            data = base64.b64decode(row["content"].replace("\n", "").replace("\r", ""), validate=True)
            if not 0 < len(data) <= WIRE_LIMIT:
                raise ValueError
            return data.decode("ascii"), sha
        except (KeyError, TypeError, ValueError):
            raise MailboxError("Invalid Gitea mailbox response") from None

    async def read(self, lane):
        wire, _ = await self.load(lane)
        return wire

    async def write(self, lane, wire, previous_sha):
        if not isinstance(wire, str) or not wire.isascii() or not 0 < len(wire) <= WIRE_LIMIT:
            raise ValueError("Invalid Gitea mailbox frame")
        body = {"content": base64.b64encode(wire.encode("ascii")).decode("ascii"),
                "message": f"Update RunnerMeld {lane}"}
        if previous_sha is not None:
            body["sha"] = previous_sha
        await asyncio.to_thread(self._query, "POST" if previous_sha is None else "PUT", lane, body)

    async def read_command(self):
        return await self.read("command")

    async def write_fact(self, wire):
        current, sha = await self.load("fact")
        if current != wire:
            await self.write("fact", wire, sha)

    async def delete(self, lane):
        _, sha = await self.load(lane)
        if sha is not None:
            await asyncio.to_thread(self._query, "DELETE", lane, {"sha": sha, "message": "Clear RunnerMeld mailbox"})
