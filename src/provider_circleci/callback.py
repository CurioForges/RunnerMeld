"""Opt-in, loopback CircleCI host endpoint backed by the existing Kernel store."""
from __future__ import annotations

import asyncio
from functools import lru_cache
import hashlib
import re

import jwt
from aiohttp import web

from runnermeld_provider_base.host_control import read
from runnermeld_provider_base.store import StorageReadError

from .client import _uuid
from .session import HostChannelUnavailable, HostIdentity, derive_key, open_bootstrap, WIRE_LIMIT

PATH = "/runnermeld/circleci/host"
CLAIM = "oidc.circleci.com/"
LANES = {"bootstrap", "command", "fact"}


@lru_cache(maxsize=8)
def keys(org):
    issuer = f"https://oidc.circleci.com/org/{org}"
    return jwt.PyJWKClient(f"{issuer}/.well-known/jwks-pub.json", timeout=4, lifespan=300)


def verify_oidc(oidc, org_id, receipt):
    org = _uuid(org_id)
    issuer = f"https://oidc.circleci.com/org/{org}"
    signing_key = keys(org).get_signing_key_from_jwt(oidc)
    claims = jwt.decode(oidc, signing_key.key, algorithms=["RS256"], issuer=issuer, audience=org,
                        options={"require": ["exp", "iat", "sub", "aud", "iss"]}, leeway=10)
    fixed = {
        "org-id": org, "project-id": receipt["project"], "pipeline-id": receipt["definition"],
        "run-id": receipt["pipeline"], "workflow-id": receipt["workflow"], "job-id": receipt["job_uuid"],
        "checkout-ref": f'refs/heads/{receipt["branch"]}', "config-ref": f'refs/heads/{receipt["branch"]}',
    }
    if any(claims.get(CLAIM + key) != value for key, value in fixed.items()):
        raise ValueError("CircleCI identity is not the selected host job")
    source = "github.com/" + receipt["repository"].casefold()
    for key in ("config-source", "checkout-source"):
        value = claims.get(CLAIM + key)
        if not isinstance(value, str) or value.casefold() != source:
            raise ValueError("CircleCI identity has a different source repository")
    if claims.get(CLAIM + "ssh-rerun") is not False:
        raise ValueError("SSH reruns do not receive a host session")


class StoredHostChannel:
    """Small Kernel-owned frames, never a repository or external secret store."""
    def __init__(self, store, identity):
        self.store, self.identity = store, identity

    def record(self, lane):
        if lane not in LANES:
            raise ValueError("Unknown host frame")
        return f"cci-host:{self.identity.resource}:{self.identity.workflow}:{self.identity.job}:{lane}"

    async def load(self, lane):
        try:
            row = await self.store.read_one(self.record(lane))
        except StorageReadError:
            raise HostChannelUnavailable() from None
        if not row or row.get("cleared") is True:
            return None, None
        wire = row.get("wire")
        if not isinstance(wire, str) or not 0 < len(wire) <= WIRE_LIMIT or not wire.isascii():
            raise HostChannelUnavailable()
        return wire, hashlib.sha256(wire.encode("ascii")).hexdigest()

    async def read(self, lane):
        wire, _ = await self.load(lane)
        return wire

    async def write(self, lane, wire, expected):
        if not isinstance(wire, str) or not 0 < len(wire) <= WIRE_LIMIT or not wire.isascii():
            raise ValueError("Invalid host frame")
        _, previous = await self.load(lane)
        if previous != expected:
            raise HostChannelUnavailable()
        await self.store.sdk.storage_insert(self.record(lane), "circleci_host_frame", {"wire": wire}, upsert=True)

    async def delete(self, lane):
        # Idempotent, and does not affect other allocations or kernel records.
        if await self.read(lane) is not None:
            await self.store.sdk.storage_delete(record_id=self.record(lane))


class Callback:
    def __init__(self, domain, verify=verify_oidc):
        self.domain, self.verify = domain, verify

    def channel(self, identity):
        return StoredHostChannel(self.domain.store, identity)

    def app(self):
        app = web.Application(client_max_size=8192)
        app.router.add_post(PATH, self.handle)
        return app

    async def handle(self, request):
        authorization = request.headers.get("Authorization", "")
        if not authorization.startswith("Bearer ") or not 100 < len(authorization) <= 7000:
            raise web.HTTPForbidden()
        try:
            data = await request.json()
            rid = data["resource_id"]
            action = data["action"]
            if (not isinstance(rid, str) or not re.fullmatch(r"cci-[0-9a-f]{32}", rid)
                    or action not in {"bootstrap", "command", "fact"}):
                raise ValueError
        except (KeyError, TypeError, ValueError):
            raise web.HTTPBadRequest() from None
        try:
            async with self.domain._runtime_lock(rid):
                result = await self.exchange(rid, action, data.get("frame"), authorization[7:])
            return web.json_response(result, headers={"Cache-Control": "no-store"})
        except (HostChannelUnavailable, StorageReadError):
            raise web.HTTPConflict() from None
        except (jwt.PyJWTError, ValueError, KeyError, TypeError):
            raise web.HTTPForbidden() from None

    async def exchange(self, rid, action, frame, oidc):
        config, _ = await self.domain.store.load_config(self.domain.default_config)
        row = await self.domain.store.load_resource(rid)
        receipt = (row or {}).get("circleci_run", {})
        if (not receipt.get("job_uuid") or receipt.get("submission") != "accepted"
                or row.get("state") == "released" or receipt.get("host_session_cleared")):
            raise HostChannelUnavailable()
        runtime = row["runner_runtime"]
        identity = HostIdentity(receipt["pipeline"], receipt["workflow"], receipt["job"], receipt["revision"],
                                rid, receipt["parameters"]["rm_operation_id"])
        await asyncio.to_thread(self.verify, oidc, receipt["org"], receipt)
        channel = self.channel(identity)
        secret = config["api_token"]
        key = derive_key(secret, identity, b"control")
        if action == "bootstrap":
            if (runtime["phase"] != "registering" or {"stop", "release"}.intersection(runtime["operations"])
                    or await channel.read("fact") is not None):
                raise ValueError("Host bootstrap already closed")
            sealed = await channel.read("bootstrap")
            if sealed is None:
                raise HostChannelUnavailable()
            target, token = open_bootstrap(secret, identity, sealed)
            # This response is only on the authenticated TLS path, never a Kernel RPC.
            return {"target": target, "registration": token, "key": key.hex()}
        if action == "command":
            return {"frame": await channel.read("command")}
        command = await channel.read("command")
        if command is None:
            raise ValueError("Fact has no authorized command")
        seq, _, _ = read(frame, key, **identity.scope(), lane="fact")
        allowed, _, _ = read(command, key, **identity.scope(), lane="command")
        if seq != allowed:
            raise ValueError("Fact is not for the current command")
        current, sha = await channel.load("fact")
        if current != frame:
            await channel.write("fact", frame, sha)
        return {"ok": True}
