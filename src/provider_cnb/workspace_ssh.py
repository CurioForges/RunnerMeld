"""CNB's SSH access boundary; never execute the vendor's command as shell source."""
from __future__ import annotations

import re
import shlex
from dataclasses import dataclass, field

# The public fingerprint published by CNB for its Workspace SSH service.
CNB_WORKSPACE_HOST_KEY = "SHA256:fnWZvpqd+VAIRJxaZdV1KVMFfDgcCjYrP2VSWQ68T/E"
_AUTHORITY = re.compile(r"([A-Za-z0-9._+%-]{1,256})@([a-zA-Z0-9.-]{1,253})")
_PORT = re.compile(r"[1-9][0-9]{0,4}")


@dataclass(frozen=True)
class WorkspaceSshEndpoint:
    host: str
    port: int
    # CNB may embed temporary access material in its SSH username.
    user: str = field(repr=False)


def parse_workspace_login(command: str) -> WorkspaceSshEndpoint:
    if not isinstance(command, str) or len(command) > 4096:
        raise ValueError("Invalid CNB SSH descriptor")
    try:
        args = shlex.split(command)
    except ValueError:
        raise ValueError("Invalid CNB SSH descriptor") from None
    if not args or args[0] != "ssh":
        raise ValueError("Invalid CNB SSH descriptor")
    # Read only a standalone target and a port. Never reuse options, proxy
    # settings, remote commands, environment, or shell expressions from CNB.
    targets = [m for arg in args[1:] if (m := _AUTHORITY.fullmatch(arg))]
    ports = [args[i + 1] if i + 1 < len(args) else "" for i, x in enumerate(args) if x == "-p"]
    if len(targets) != 1 or len(ports) > 1 or (ports and not _PORT.fullmatch(ports[0])):
        raise ValueError("Invalid CNB SSH descriptor")
    user, host = targets[0].groups()
    host = host.lower()
    port = int(ports[0]) if ports else 22
    if (user.startswith("-") or not 1 <= port <= 65535 or not
            any(host.endswith(suffix) for suffix in (".cnb.space", ".cnb.cool", ".cnb.build"))):
        raise ValueError("Untrusted CNB SSH authority")
    return WorkspaceSshEndpoint(host, port, user)
