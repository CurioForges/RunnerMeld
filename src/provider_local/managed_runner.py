"""Managed Runner control on Local's existing resource records."""
from __future__ import annotations

import asyncio
from copy import deepcopy
from pathlib import Path
import subprocess
import tempfile

from runnermeld_provider_base.store import fingerprint_payload
from .runtime import HostRuntime, TERMINAL, VERSION, gitea_runner, parameters


class ManagedError(Exception):
    def __init__(self, code: str):
        super().__init__(code)
        self.code = code


def runtime_root(config: dict) -> Path:
    root = config.get("workspace_root") or str(Path(tempfile.gettempdir()) / "runnermeld-local")
    return Path(root).resolve() / "managed-v1"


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


def refresh(runtime: dict, host: HostRuntime, *, fence: bool = False) -> None:
    if runtime["phase"] in TERMINAL or runtime["phase"] in {"reserved", "registering", "registration_unknown"}:
        return
    fact = host.control("inspect")
    if fact in TERMINAL:
        runtime["phase"] = fact
        runtime.pop("diagnostic", None)
    elif fence and fact == "unverified" and host.control("fence") == "true":
        runtime["phase"] = "never_started"
    elif fact.startswith("runner_graceful"):
        runtime["phase"] = "stopping"
        runtime["diagnostic"] = fact
    elif fact == "running" and runtime["phase"] != "stopping":
        runtime["phase"] = "running"
        runtime.pop("diagnostic", None)
    elif fact == "unverified":
        runtime["diagnostic"] = "runner_exit_unverified"


class ManagedRunner:
    def __init__(self, store):
        self.store = store

    def host(self, config: dict, res: dict) -> HostRuntime:
        return HostRuntime(config, runtime_root(config), res["resource_id"])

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
        if runtime["phase"] in TERMINAL or res["state"] == "released" or "stop" in runtime["operations"]:
            if not first:
                return result(res)
            raise ManagedError("already_stopped")
        # Before any external side effect, pin endpoint, name and registration intent.
        try:
            host = self.host(cfg, res)
        except (OSError, ValueError, KeyError):
            raise ManagedError("runner_runtime_unavailable") from None
        if first:
            runtime.update({"target": target, "phase": "registering", "cleanup": "pending"})
            await self.store.save_resource(res)
            try:
                await asyncio.to_thread(host.register, target, token)
            except (OSError, subprocess.SubprocessError, ValueError):
                # Registration may already have committed. Never retry blind.
                runtime["phase"] = "registration_unknown"
        if runtime["phase"] in {"registering", "registration_unknown"}:
            try:
                rid = await asyncio.to_thread(host.identity, target)
                row = await asyncio.to_thread(gitea_runner, target, admin, rid) if rid else None
                if not row or row["busy"] or row.get("disabled", False) is not False:
                    raise ValueError("registration identity unavailable")
                runtime.update({"gitea_runner_id": rid, "phase": "start_authorized"})
                await asyncio.to_thread(host.control, "prepare")
            except (OSError, subprocess.SubprocessError, ValueError, TypeError):
                runtime.update({"phase": "registration_unknown", "diagnostic": "registration_unverified"})
                await self.store.save_resource(res)
                return result(res)
            await self.store.save_resource(res)
            try:
                child = await asyncio.to_thread(host.spawn, spec["os"], spec["arch"])
                # Popen's own wait tracks the exact helper; persist only its child's
                # independent lock/exit evidence. Retain no PID as proof.
                asyncio.create_task(asyncio.to_thread(child.wait))
            except (OSError, subprocess.SubprocessError, ValueError):
                await asyncio.to_thread(refresh, runtime, host, fence=True)
            await self.store.save_resource(res)
        else:
            # If the process died between durable authorization and helper spawn,
            # fence the old authorization rather than starting a replacement.
            await asyncio.to_thread(refresh, runtime, host, fence=True)
            await self.store.save_resource(res)
        return result(res)

    async def stop(self, data: dict, res: dict, cfg: dict) -> dict:
        mode = data.get("mode")
        if not isinstance(mode, str) or mode not in {"graceful", "hard_limit"}:
            raise ManagedError("invalid_request")
        runtime = res["runner_runtime"]
        match_operation(data, res, "stop", {"mode": mode})
        runtime["stop_mode"] = mode
        if runtime["phase"] in {"reserved", "registering", "registration_unknown"}:
            # No durable start authorization exists, so a daemon cannot start.
            runtime["phase"] = "never_started"
        if runtime["phase"] not in TERMINAL:
            runtime["phase"] = "stopping"
            await self.store.save_resource(res)
            try:
                host = self.host(cfg, res)
                await asyncio.to_thread(refresh, runtime, host, fence=True)
                if runtime["phase"] not in TERMINAL:
                    await asyncio.to_thread(host.control, "force" if mode == "hard_limit" else "graceful")
            except (OSError, subprocess.SubprocessError, ValueError, KeyError):
                runtime["diagnostic"] = "runner_stop_unverified"
        await self.store.save_resource(res)
        return result(res)

    async def observe(self, res: dict, cfg: dict, *, recover: bool = False) -> bool:
        if res.get("runner_contract") != VERSION or res.get("state") == "released":
            return False
        runtime = res["runner_runtime"]
        before = deepcopy(runtime)
        if recover and runtime["phase"] == "registering":
            # Provider was interrupted before authorizing native spawn. The
            # remote registration may finish later; keep the cleanup obligation.
            runtime.update({"phase":"registration_unknown", "diagnostic":"registration_unverified"})
        try:
            if runtime["phase"] not in {"reserved", "registering", "registration_unknown", *TERMINAL}:
                host = self.host(cfg, res)
                await asyncio.to_thread(refresh, runtime, host, fence=recover)
                if recover and runtime["phase"] == "stopping" and runtime.get("stop_mode") in {"graceful", "hard_limit"}:
                    await asyncio.to_thread(host.control, "force" if runtime["stop_mode"] == "hard_limit" else "graceful")
        except (OSError, subprocess.SubprocessError, ValueError, KeyError):
            runtime["diagnostic"] = "runner_exit_unverified"
        if before != runtime:
            await self.store.save_resource(res)
            return True
        return False

    async def release(self, data: dict, res: dict, cfg: dict) -> dict:
        runtime = res["runner_runtime"]
        match_operation(data, res, "release", {})
        await self.observe(res, cfg, recover=True)
        if runtime["phase"] == "reserved":
            runtime["phase"] = "never_started"
        if runtime["phase"] not in TERMINAL:
            await self.store.save_resource(res)
            return result(res)
        # Slot accounting is independent of remote task terminality.
        res["state"] = "released"
        await self.store.save_resource(res)
        if runtime["cleanup"] != "pending":
            return result(res)
        admin = data.get("admin_api_token")
        if not isinstance(admin, str) or not admin.strip():
            return result(res)
        target = runtime["target"]
        try:
            host = self.host(cfg, res)
            rid = runtime.get("gitea_runner_id")
            exact = await asyncio.to_thread(host.identity, target)
            if exact and rid and rid != exact:
                raise ValueError("Runner identity conflict")
            rid = rid or exact
            if not rid:
                return result(res)
            runtime["gitea_runner_id"] = rid
            await self.store.save_resource(res)
            row = await asyncio.to_thread(gitea_runner, target, admin, rid)
            if row:
                if row["busy"] or row["status"] != "offline":
                    return result(res)
                await asyncio.to_thread(gitea_runner, target, admin, rid, "DELETE")
            if exact:
                (host.work / ".runner").unlink(missing_ok=True)
            runtime["cleanup"] = "complete"
        except ValueError:
            runtime["diagnostic"] = "runner_cleanup_identity_conflict"
        except (OSError, subprocess.SubprocessError, KeyError, TypeError):
            runtime["diagnostic"] = "runner_cleanup_unverified"
        await self.store.save_resource(res)
        return result(res)
