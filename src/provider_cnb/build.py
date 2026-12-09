"""CNB ordinary-build rendering and terminal evidence (no NPC dependency)."""

from __future__ import annotations

import base64
import re

EVENT = "api_trigger_runnermeld"
DEFAULT_CPU_CORES = 3
KEY_TIMEOUT_SECONDS = 120
MAX_JOB_SECONDS = 12 * 60 * 60
TAGS = {"x64": ("cnb:arch:amd64", 64), "arm64": ("cnb:arch:arm64:v8", 16)}
TERMINAL = frozenset({"success", "failed", "failure", "error", "cancel", "canceled", "cancelled", "timeout", "stopped"})


def validate_branch(branch: str) -> None:
    if not isinstance(branch, str) or not re.fullmatch(r"(?![./-])[a-zA-Z0-9._/-]{1,180}", branch):
        raise ValueError("CNB build branch is invalid")
    if any(not part or part in {".", ".."} or part.endswith(".lock") for part in branch.split("/")):
        raise ValueError("CNB build branch is invalid")


def render(branch: str, arch: str, cpus: int = DEFAULT_CPU_CORES, *, host_seconds: int = MAX_JOB_SECONDS) -> str:
    """Render an ordinary Build; the controller supplies the pinned bootstrap."""
    validate_branch(branch)
    if arch not in TAGS or type(cpus) is not int or not 1 <= cpus <= TAGS[arch][1]:
        raise ValueError("CNB build architecture or CPU count is invalid")
    if type(host_seconds) is not int or not 1 <= host_seconds <= MAX_JOB_SECONDS:
        raise ValueError("Invalid CNB host job timeout")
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
          timeout: {host_seconds}s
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


def compute_usage(build: dict, pipeline_id: str | None) -> dict | None:
    """CNB OpenAPI PipelineStatus.metricDuration is billing duration in milliseconds."""
    if not terminal(build):
        return None
    pipelines = build["pipelinesStatus"]
    if pipeline_id is None:
        if len(pipelines) != 1:
            return None
        pipeline_id = next(iter(pipelines))
    pipeline = pipelines.get(pipeline_id)
    if pipeline is None:
        return None
    value = pipeline.get("metricDuration")
    if type(value) not in (int, float) or not 0 <= value <= 2**53 - 1:
        return None
    return {"source": "cnb_pipeline_metric_duration", "duration_ms": round(value)}


KEY_STAGE = "publish-key"
_KEY = re.compile(r"(?:^|\s)RM_EPHEMERAL_KEY=([A-Za-z0-9+/]{392})$")


def render_managed(branch: str, arch: str, *, host_seconds: int = MAX_JOB_SECONDS) -> str:
    """Use a completed key stage; CNB may buffer output of a running stage."""
    return render(branch, arch, host_seconds=host_seconds).replace("        - name: bootstrap", f"""        - name: publish-key
          timeout: {KEY_TIMEOUT_SECONDS}s
          script: |
            set -eu
            umask 077
            mkdir -- .runnermeld-bootstrap
            openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:2048 -out .runnermeld-bootstrap/key.pem 2>/dev/null
            public_key=$(openssl pkey -in .runnermeld-bootstrap/key.pem -pubout -outform DER | base64 -w0)
            test -n "$public_key"
            printf 'RM_EPHEMERAL_KEY=%s\\n' "$public_key"
        - name: bootstrap""", 1)


def key_stage(build: dict) -> tuple[str, str] | None:
    """Select only a single completed key stage from the accepted build."""
    if terminal(build):
        return None
    pipelines = build.get("pipelinesStatus")
    if not isinstance(pipelines, dict):
        return None
    candidates = []
    for pipeline_id, row in pipelines.items():
        stages = row.get("stages") if isinstance(row, dict) else None
        if not isinstance(stages, list):
            continue
        for stage in stages:
            if isinstance(stage, dict) and stage.get("name") == KEY_STAGE:
                candidates.append((pipeline_id, stage.get("id"), stage.get("status")))
    if len(candidates) != 1:
        return None
    pipeline, stage, status = candidates[0]
    if status != "success" or not all(isinstance(x, str) and x for x in (pipeline, stage)):
        return None
    return pipeline, stage


def public_key(lines: list[str]) -> bytes:
    """Accept one well-formed public-key marker, never arbitrary log text."""
    if not isinstance(lines, list) or len(lines) > 256 or any(
            not isinstance(line, str) or len(line) > 2048 for line in lines):
        raise ValueError("invalid CNB key-stage log")
    keys = []
    for line in lines:
        # CNB may prefix transport metadata, but the marker must end the line.
        match = _KEY.search(line.rstrip("\r\n"))
        if match:
            keys.append(match[1])
    if len(keys) != 1:
        raise ValueError("CNB key stage did not emit exactly one key")
    try:
        der = base64.b64decode(keys[0], validate=True)
    except ValueError:
        raise ValueError("invalid CNB public key encoding") from None
    if len(der) != 294:
        raise ValueError("invalid CNB public key size")
    return der


def ownership_label(resource: str) -> str:
    if not re.fullmatch(r"cnb-[0-9a-f]{32}", resource):
        raise ValueError("Invalid CNB allocation identity")
    return "runnermeld-owner-" + resource[4:]
