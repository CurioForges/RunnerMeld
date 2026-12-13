"""Translate Local host operations into the common Runner lifecycle contract."""
from __future__ import annotations

import asyncio
from pathlib import Path
import re
import subprocess
import tempfile
import uuid

from runnermeld_provider_base.lifecycle import AdapterUnavailable, IDENTITY_ABSENT, IdentityConflict, RunnerFact
from runnermeld_provider_base.reservation import ReservationIdentity
from runnermeld_provider_base.runner import gitea_owned_runner, gitea_runner

from .resident import ResidentLease

from runnermeld_provider_base.host_runtime import HostRuntime, native_fact, require_idle_runner


def reservation_identity(spec: dict) -> ReservationIdentity:
    host = spec.get("host", "localhost")
    ref = f"resident:{host}" if spec.get("resident") else host
    return ReservationIdentity(f"loc-{uuid.uuid4().hex}", ref)


def runtime_root(config: dict) -> Path:
    root = config.get("workspace_root") or str(Path(tempfile.gettempdir()) / "runnermeld-local")
    return Path(root).resolve() / "managed-v1"


async def _host_call(action, *args):
    try:
        return await asyncio.to_thread(action, *args)
    except (OSError, subprocess.SubprocessError, ValueError, KeyError, TypeError):
        raise AdapterUnavailable() from None


class LocalRuntimeResource:
    def __init__(self, host):
        self.host = host

    async def register(self, target, token, operation_id):
        await _host_call(require_idle_runner, self.host.runner)
        await _host_call(self.host.register, target, token)

    async def identity(self, target):
        host = self.host
        try:
            return await asyncio.to_thread(host.identity, target)
        except ValueError:
            raise IdentityConflict() from None
        except (OSError, TypeError):
            raise AdapterUnavailable() from None

    async def prepare_launch(self):
        await _host_call(self.host.control, "prepare")

    async def launch(self, spec, operation_id):
        child = await _host_call(self.host.spawn, spec["os"], spec["arch"])
        # Wait on the exact child without retaining a PID as durable evidence.
        asyncio.create_task(asyncio.to_thread(child.wait))

    async def inspect(self):
        fact = await _host_call(self.host.control, "inspect")
        phase, diagnostic = native_fact(fact)
        # Only a successfully spawned native child can write this exit witness.
        return RunnerFact(phase, diagnostic, launched=phase == "exited")

    async def fence_launch(self):
        return await _host_call(self.host.control, "fence") == "true"

    async def request_stop(self, mode, operation_id):
        await _host_call(self.host.control, "force" if mode == "hard_limit" else "graceful")

    async def finish_identity_cleanup(self):
        await _host_call(self.host.cleanup_identity)


class LocalRunnerAdapter:
    channel = None

    def host(self, config, res):
        rid = res["resource_id"]
        if not re.fullmatch(r"loc-[0-9a-f]{8,32}", rid):
            raise ValueError("invalid Local resource identity")
        root = runtime_root(config)
        return HostRuntime(root / "work" / rid, root / "control" / rid,
                           Path(config["runner_supervisor"]), Path(config["runner_binary"]))

    def open_resource(self, config, resource):
        ref = resource.get("provider_instance_ref", "localhost")
        if ref.startswith("resident:"):
            if not self.channel or ref != f"resident:{self.channel.peer.host}":
                raise AdapterUnavailable()
            return ResidentLease(self.channel, resource["resource_id"])
        return LocalRuntimeResource(self._open_host(config, resource))

    def _open_host(self, config, resource):
        try:
            return self.host(config, resource)
        except (OSError, ValueError, KeyError):
            raise AdapterUnavailable() from None

    async def recover_identity(self, config, resource, target, admin):
        if not resource.get("provider_instance_ref", "").startswith("resident:"):
            return None
        try:
            rid = await asyncio.to_thread(gitea_owned_runner, target, admin, resource["resource_id"])
            return IDENTITY_ABSENT if rid is None else rid
        except (OSError, TypeError, KeyError):
            raise AdapterUnavailable() from None
        except ValueError:
            raise IdentityConflict() from None

    async def release_compute(self, config, resource, operation_id):
        if resource.get("provider_instance_ref", "").startswith("resident:"):
            lease = self.open_resource(config, resource)
            fact = await lease.channel.command("fence", lease.slot)
            return fact.get("phase") in {"never_started", "exited"}
        # The direct Local host has no external compute lease to cancel.
        return True

    async def lookup_runner(self, target, admin, runner_id):
        return await self._gitea(target, admin, runner_id, "GET")

    async def delete_runner(self, target, admin, runner_id):
        await self._gitea(target, admin, runner_id, "DELETE")

    async def _gitea(self, target, admin, runner_id, method):
        try:
            return await asyncio.to_thread(gitea_runner, target, admin, runner_id, method)
        except ValueError:
            raise IdentityConflict() from None
        except (OSError, KeyError, TypeError):
            raise AdapterUnavailable() from None


def legacy_access_descriptor(config: dict, res: dict, res_id: str) -> dict:
    host = str(res.get("provider_instance_ref") or "localhost")
    root = str(config.get("workspace_root") or "").strip() or str(Path(tempfile.gettempdir()) / "runnermeld-local")
    is_local = host in ("localhost", "127.0.0.1")
    return {
        "protocol": "host" if is_local else "ssh",
        "host": host,
        "workspace_dir": str(Path(root) / res_id),
    }
