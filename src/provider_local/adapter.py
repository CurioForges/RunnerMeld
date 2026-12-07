"""Translate Local host operations into the common Runner lifecycle contract."""
from __future__ import annotations

import asyncio
from pathlib import Path
import subprocess
import tempfile
import uuid

from runnermeld_provider_base.lifecycle import AdapterUnavailable, IdentityConflict, RunnerFact
from runnermeld_provider_base.runner import gitea_runner

from .runtime import HostRuntime


def reservation_identity(spec: dict) -> tuple[str, str]:
    return f"loc-{uuid.uuid4().hex}", spec.get("host", "localhost")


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
        if fact == "exited":
            return RunnerFact("exited")
        if fact == "never_started":
            return RunnerFact("never_started")
        if fact == "running":
            return RunnerFact("running")
        if fact.startswith("runner_graceful"):
            return RunnerFact("stopping", fact)
        return RunnerFact("unknown")

    async def fence_launch(self):
        return await _host_call(self.host.control, "fence") == "true"

    async def request_stop(self, mode, operation_id):
        await _host_call(self.host.control, "force" if mode == "hard_limit" else "graceful")

    async def finish_identity_cleanup(self):
        await _host_call(lambda: (self.host.work / ".runner").unlink(missing_ok=True))


class LocalRunnerAdapter:
    def host(self, config, res):
        return HostRuntime(config, runtime_root(config), res["resource_id"])

    def open_resource(self, config, resource):
        return LocalRuntimeResource(self._open_host(config, resource))

    def _open_host(self, config, resource):
        try:
            return self.host(config, resource)
        except (OSError, ValueError, KeyError):
            raise AdapterUnavailable() from None

    async def release_compute(self, config, resource, operation_id):
        # Local's only compute lease is the authoritative slot row, which
        # the lifecycle can now close; there is no external lease to cancel.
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
