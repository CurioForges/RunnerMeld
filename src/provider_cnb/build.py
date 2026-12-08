"""CNB ordinary-build rendering and terminal evidence (no NPC dependency)."""

from __future__ import annotations

import re

EVENT = "api_trigger_runnermeld"
DEFAULT_CPU_CORES = 3
TAGS = {"x64": ("cnb:arch:amd64", 64), "arm64": ("cnb:arch:arm64:v8", 16)}
TERMINAL = frozenset({"success", "failed", "failure", "error", "cancel", "canceled", "cancelled", "timeout", "stopped"})


def render(branch: str, arch: str, cpus: int = DEFAULT_CPU_CORES) -> str:
    """Run the caller's explicit bootstrap, never a Workspace or NPC event."""
    if not isinstance(branch, str) or not re.fullmatch(r"(?![./-])[a-zA-Z0-9._/-]{1,180}", branch):
        raise ValueError("CNB build branch is invalid")
    if arch not in TAGS or type(cpus) is not int or not 1 <= cpus <= TAGS[arch][1]:
        raise ValueError("CNB build architecture or CPU count is invalid")
    tag, _ = TAGS[arch]
    return f"""'{branch}':
  {EVENT}:
    - runner:
        tags: {tag}
        cpus: {cpus}
      docker:
        image: python:3.12-trixie
      stages:
        - name: bootstrap
          script: |
            set -eu
            umask 077
            script=$(mktemp)
            printf '%s' "$RM_BOOTSTRAP_B64" | base64 -d > "$script"
            unset RM_BOOTSTRAP_B64
            exec bash "$script"
"""


def terminal(build: dict) -> bool:
    """A transient top-level error before a pipeline exists isn't a receipt."""
    status = build.get("status")
    pipelines = build.get("pipelinesStatus")
    return (isinstance(status, str) and status in TERMINAL
            and isinstance(pipelines, dict) and bool(pipelines)
            and all(isinstance(row, dict) and isinstance(row.get("status"), str)
                    and row["status"] in TERMINAL | {"skipped"} for row in pipelines.values()))
