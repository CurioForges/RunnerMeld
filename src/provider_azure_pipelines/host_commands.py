"""Apply only fixed Azure control operations to the shared native host runtime."""
from __future__ import annotations

from runnermeld_provider_base.host_bundle import host_target
from runnermeld_provider_base.host_runtime import native_fact


def apply_host_command(host, action: str) -> str:
    """The transport must verify the original Build, allocation and sequence first.

    The host passed here owns one already authenticated, bundle pinned to its actual OS and architecture.
    A successful request or process spawn is not evidence of Runner readiness.
    """
    if action == "prepare":
        host.control("prepare")
        return "prepared"
    if action == "launch":
        host.spawn(*host_target())
    elif action in {"fence", "graceful", "force"}:
        host.control(action)
    elif action != "inspect":
        raise ValueError("unknown Azure host operation")
    return native_fact(host.control("inspect"))[0]
