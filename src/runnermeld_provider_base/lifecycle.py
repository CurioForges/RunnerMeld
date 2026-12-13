"""Managed Runner lifecycle. Only adapters touch hosts or external resources."""
from __future__ import annotations

from copy import deepcopy
from dataclasses import dataclass
from typing import Literal, Protocol

from .publication import utc_now
from .runner import parameters
from .store import fingerprint_payload

IDENTITY_ABSENT = object()  # Optional recovery hook proved authoritative absence.
VERSION = 1
TERMINAL = frozenset({"exited", "never_started"})
PRE_LAUNCH = frozenset({"reserved", "registering", "registration_unknown"})
STOP_MODES = frozenset({"graceful", "hard_limit"})


class ManagedError(Exception):
    def __init__(self, code: str):
        super().__init__(code)
        self.code = code


class AdapterUnavailable(Exception):
    """The result of an adapter operation is not known; do not infer success."""


class IdentityConflict(Exception):
    """An identity could not be verified exactly; do not guess or clean it up."""


@dataclass(frozen=True)
class RunnerFact:
    phase: Literal["running", "stopping", "exited", "never_started", "unknown"]
    diagnostic: str | None = None
    launched: bool = False


@dataclass(frozen=True)
class RegistrationFact:
    """Read-only vendor evidence bound to the original resource, target and start ID.

    accepted=True proves the original submission was received and still eligible.
    A runner_id additionally proves exact instance-level ephemeral identity,
    enabled and not busy, from the adapter's trusted observation channel.
    Unavailable reads raise AdapterUnavailable; conflicts raise IdentityConflict.
    This interface never submits or retries registration or stores caller tokens.
    """
    accepted: bool
    runner_id: int | None = None


class RuntimeResource(Protocol):
    """One stable resource, reconstructed from the persisted resource record.

    Asynchronous adapters may implement observe_registration(target, operation_id)
    -> RegistrationFact. Omit it for synchronous registration using the caller's
    admin token inside start; that credential is deliberately never persisted.
    """

    async def register(self, target: dict, token: str, operation_id: str) -> None: ...
    async def identity(self, target: dict) -> int | None: ...
    async def prepare_launch(self) -> None: ...
    async def launch(self, spec: dict, operation_id: str) -> None: ...
    async def inspect(self) -> RunnerFact: ...
    async def fence_launch(self) -> bool:
        """True only after preventing the previously authorized launch."""
        ...
    async def request_stop(self, mode: str, operation_id: str) -> None:
        """Apply or resume the same stop intent; acknowledgement is not exit."""
        ...
    async def finish_identity_cleanup(self) -> None: ...


class RuntimeAdapter(Protocol):
    def open_resource(self, config: dict, resource: dict) -> RuntimeResource: ...

    async def release_compute(self, config: dict, resource: dict, operation_id: str) -> bool:
        """Retry/observe by stable operation ID. True only for confirmed release."""
        ...

    async def lookup_runner(self, target: dict, admin: str, runner_id: int) -> dict | None:
        """Return the exact verified instance identity, or None for confirmed absence."""
        ...
    async def delete_runner(self, target: dict, admin: str, runner_id: int) -> None: ...


class ResourceStore(Protocol):
    async def save_resource(self, resource: dict) -> None: ...


def result(res: dict) -> dict:
    return {key: res[key] for key in ("resource_id", "client_ref", "spec_id", "state", "runner_contract", "runner_runtime")}


def match_operation(data: dict, res: dict, action: str, body: dict) -> bool:
    if data.get("client_ref") != res.get("client_ref") or data.get("runner_contract") != VERSION:
        raise ManagedError("identity_conflict")
    op = data.get("operation_id")
    if not isinstance(op, str) or not op.strip() or len(op) > 160:
        raise ManagedError("invalid_request")
    operations = res["runner_runtime"].setdefault("operations", {})
    fingerprint = fingerprint_payload(action, body)
    prior = operations.get(action)
    if prior is not None:
        if prior != {"id": op, "fingerprint": fingerprint}:
            raise ManagedError("operation_conflict")
        return False
    if any(x["id"] == op for x in operations.values()):
        raise ManagedError("operation_conflict")
    operations[action] = {"id": op, "fingerprint": fingerprint}
    return True


async def refresh(res: dict, resource: RuntimeResource, *, fence: bool = False) -> None:
    runtime = res["runner_runtime"]
    if runtime["phase"] in TERMINAL | PRE_LAUNCH:
        return
    fact = await resource.inspect()
    if fact.launched or fact.phase == "running":
        runtime["launch_confirmed"] = True
    if fact.phase in TERMINAL:
        runtime["phase"] = fact.phase
        runtime.pop("diagnostic", None)
    elif fence and fact.phase == "unknown" and await resource.fence_launch() is True:
        runtime["phase"] = "never_started"
    elif fact.phase == "stopping":
        runtime["phase"] = "stopping"
        if fact.diagnostic:
            runtime["diagnostic"] = fact.diagnostic
    elif fact.phase == "running" and runtime["phase"] != "stopping":
        runtime["phase"] = "running"
        if res["state"] in {"creating", "starting"}:
            res["state"] = "ready"
        runtime.pop("diagnostic", None)
    elif fact.phase == "unknown":
        runtime["diagnostic"] = "runner_exit_unverified"


class ManagedRunner:
    """One durable progression; its caller serializes operations per resource."""

    def __init__(self, store: ResourceStore, adapter: RuntimeAdapter):
        self.store = store
        self.adapter = adapter

    async def start(self, data: dict, res: dict, cfg: dict, spec: dict) -> dict:
        try:
            target = parameters(data.get("runner"))
        except (ValueError, TypeError, AttributeError):
            raise ManagedError("invalid_request") from None
        token, admin = data.get("registration_token"), data.get("admin_api_token")
        if not isinstance(token, str) or not token.strip() or not isinstance(admin, str) or not admin.strip():
            raise ManagedError("invalid_request")
        runtime = res["runner_runtime"]
        first = match_operation(data, res, "start", target)
        if (runtime["phase"] in TERMINAL or res["state"] == "released"
            or {"stop", "release"}.intersection(runtime["operations"])):
            if not first:
                return result(res)
            raise ManagedError("already_stopped")
        try:
            resource = self.adapter.open_resource(cfg, res)
        except AdapterUnavailable:
            raise ManagedError("runner_runtime_unavailable") from None
        if first:
            runtime.update({"target": target, "phase": "registering", "cleanup": "pending"})
            await self.store.save_resource(res)
        unsent = getattr(resource, "registration_unsent", None)
        if first or (runtime["phase"] == "registering" and unsent is not None and unsent()):
            try:
                await resource.register(target, token, data["operation_id"])
            except AdapterUnavailable:
                # The original submission may have committed; only observe it.
                pass
            except IdentityConflict as exc:
                self._registration_unknown(runtime)
                if str(exc):
                    runtime['diagnostic'] = str(exc)
                await self.store.save_resource(res)
                return result(res)
        if runtime["phase"] in {"registering", "registration_unknown"}:
            observe_registration = getattr(resource, "observe_registration", None)
            if observe_registration is not None:
                if runtime["phase"] == "registering":
                    await self._advance_registration(res, resource, spec, observe_registration)
                # registration_unknown is not permission to retry an async submission.
            else:
                try:
                    rid = await resource.identity(target)
                    if type(rid) is not int or rid <= 0:
                        raise IdentityConflict()
                    row = await self.adapter.lookup_runner(target, admin, rid)
                    if not row or row.get("busy") is not False or row.get("disabled", False) is not False:
                        raise IdentityConflict()
                    runtime["gitea_runner_id"] = rid
                    await resource.prepare_launch()
                except (AdapterUnavailable, IdentityConflict):
                    self._registration_unknown(runtime)
                else:
                    await self._launch(res, resource, spec, rid)
        else:
            # Observe/fence the original authorization; do not launch a replacement.
            await refresh(res, resource, fence=True)
        await self.store.save_resource(res)
        return result(res)

    @staticmethod
    def _registration_unknown(runtime: dict) -> None:
        runtime.update({"phase": "registration_unknown", "diagnostic": "registration_unverified"})
        runtime.pop("registration_accepted", None)

    async def _advance_registration(self, res, resource, spec, observe_registration):
        runtime = res["runner_runtime"]
        op = runtime["operations"]["start"]["id"]
        try:
            prepare = getattr(resource, "prepare_gated_launch", None)
            if prepare is not None and spec is not None:
                if await prepare(runtime["target"], op):
                    await self._launch(res, resource, spec, None)
                else:
                    pending = await observe_registration(runtime["target"], op)
                    if pending.accepted:
                        runtime["registration_accepted"] = True
                return
            fact = await observe_registration(runtime["target"], op)
            if not isinstance(fact, RegistrationFact) or fact.accepted is not True:
                self._registration_unknown(runtime)
                return
            runtime["registration_accepted"] = True
            runtime.pop("diagnostic", None)
            rid = fact.runner_id
            if rid is None or spec is None:
                return
            if type(rid) is not int or rid <= 0:
                raise IdentityConflict()
            pinned = runtime.get("verified_registration_id")
            if pinned is not None and pinned != rid:
                raise IdentityConflict()
            if pinned is None:
                # Retain exact cleanup identity even if compute disappears
                # before preparation finishes. Not proof of a launched Runner.
                runtime["verified_registration_id"] = rid
                await self.store.save_resource(res)
            await resource.prepare_launch()
        except AdapterUnavailable:
            if runtime.get("registration_accepted") is not True:
                self._registration_unknown(runtime)
            return
        except IdentityConflict:
            self._registration_unknown(runtime)
            return
        await self._launch(res, resource, spec, rid)

    async def _launch(self, res, resource, spec, rid):
        runtime = res["runner_runtime"]
        runtime["phase"] = "start_authorized"
        if rid is not None:
            runtime["gitea_runner_id"] = rid
        runtime.pop("verified_registration_id", None)
        runtime.pop("registration_accepted", None)
        runtime.pop("diagnostic", None)
        await self.store.save_resource(res)
        try:
            await resource.launch(spec, runtime["operations"]["start"]["id"])
        except AdapterUnavailable:
            await refresh(res, resource, fence=True)

    async def stop(self, data: dict, res: dict, cfg: dict) -> dict:
        mode = data.get("mode")
        if not isinstance(mode, str) or mode not in STOP_MODES:
            raise ManagedError("invalid_request")
        runtime = res["runner_runtime"]
        match_operation(data, res, "stop", {"mode": mode})
        runtime["stop_mode"] = mode
        if runtime["phase"] in PRE_LAUNCH:
            # No durable start authorization exists, so a Runner cannot start.
            runtime["phase"] = "never_started"
            runtime.pop("registration_accepted", None)
        if runtime["phase"] not in TERMINAL:
            runtime["phase"] = "stopping"
            await self.store.save_resource(res)
            try:
                resource = self.adapter.open_resource(cfg, res)
                await refresh(res, resource, fence=True)
                if runtime["phase"] not in TERMINAL:
                    await resource.request_stop(mode, data["operation_id"])
            except AdapterUnavailable:
                runtime["diagnostic"] = "runner_stop_unverified"
        await self.store.save_resource(res)
        return result(res)

    async def observe(self, res: dict, cfg: dict, *, recover: bool = False, spec: dict | None = None) -> bool:
        if res.get("runner_contract") != VERSION or res.get("state") == "released":
            return False
        runtime = res["runner_runtime"]
        before = res["state"], deepcopy(runtime)
        was_registering = runtime["phase"] == "registering"
        if was_registering and not {"stop", "release"}.intersection(runtime["operations"]):
            try:
                resource = self.adapter.open_resource(cfg, res)
                read = getattr(resource, "observe_registration", None)
                if read is not None:
                    await self._advance_registration(res, resource, spec, read)
                elif recover:
                    self._registration_unknown(runtime)
            except AdapterUnavailable:
                if runtime.get("registration_accepted") is not True:
                    self._registration_unknown(runtime)
        try:
            if not was_registering and runtime["phase"] not in PRE_LAUNCH | TERMINAL:
                resource = self.adapter.open_resource(cfg, res)
                await refresh(res, resource, fence=recover)
                stop = runtime.get("operations", {}).get("stop")
                if (recover and runtime["phase"] == "stopping"
                    and runtime.get("stop_mode") in STOP_MODES and stop):
                    await resource.request_stop(runtime["stop_mode"], stop["id"])
        except AdapterUnavailable:
            runtime["diagnostic"] = "runner_exit_unverified"
        if before != (res["state"], runtime):
            await self.store.save_resource(res)
            return True
        return False

    async def release(self, data: dict, res: dict, cfg: dict) -> dict:
        runtime = res["runner_runtime"]
        match_operation(data, res, "release", {})
        await self.observe(res, cfg, recover=True)
        if runtime["phase"] == "reserved":
            runtime["phase"] = "never_started"
        if res["state"] != "released":
            # Pin the release operation even if the external call or its reply
            # is interrupted. A pending release stays occupied.
            await self.store.save_resource(res)
            if runtime["phase"] not in TERMINAL:
                return result(res)
            try:
                if await self.adapter.release_compute(cfg, res, data["operation_id"]) is not True:
                    return result(res)
            except AdapterUnavailable:
                return result(res)
            res["state"] = "released"
            res["release_confirmed_at"] = utc_now()
            await self.store.save_resource(res)
        if runtime["phase"] not in TERMINAL or runtime["cleanup"] != "pending":
            return result(res)
        admin = data.get("admin_api_token")
        if not isinstance(admin, str) or not admin.strip():
            return result(res)
        target = runtime["target"]
        try:
            resource = self.adapter.open_resource(cfg, res)
            rid = runtime.get("gitea_runner_id", runtime.get("verified_registration_id"))
            exact = await resource.identity(target)
            recover_identity = getattr(self.adapter, "recover_identity", None)
            if rid is None and exact is None and recover_identity is not None:
                exact = await recover_identity(cfg, res, target, admin)
                if exact is IDENTITY_ABSENT:
                    await resource.finish_identity_cleanup()
                    runtime["cleanup"] = "complete"
                    runtime.pop("diagnostic", None)
                    await self.store.save_resource(res)
                    return result(res)
            if any(value is not None and (type(value) is not int or value <= 0)
                   for value in (rid, exact)):
                raise IdentityConflict()
            if exact and rid and rid != exact:
                raise IdentityConflict()
            rid = rid or exact
            if not rid:
                return result(res)
            runtime["gitea_runner_id"] = rid
            await self.store.save_resource(res)
            row = await self.adapter.lookup_runner(target, admin, rid)
            if row is not None:
                if row.get("busy") is not False or row.get("status") != "offline":
                    return result(res)
                await self.adapter.delete_runner(target, admin, rid)
            if exact:
                await resource.finish_identity_cleanup()
            runtime["cleanup"] = "complete"
            runtime.pop("verified_registration_id", None)
        except IdentityConflict:
            runtime["diagnostic"] = "runner_cleanup_identity_conflict"
        except AdapterUnavailable:
            runtime["diagnostic"] = "runner_cleanup_unverified"
        await self.store.save_resource(res)
        return result(res)
