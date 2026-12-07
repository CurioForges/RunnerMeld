"""Host execution for a Provider-owned one-shot Runner, not capacity policy.

The caller persists slot and operation intent before invoking this module.
Native filesystem evidence is kept under the Provider-owned workspace.
"""
from __future__ import annotations

import json
import os
import re
import subprocess
import sys
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import urlsplit, urlunsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener


from runnermeld_provider_base import runner_environment


VERSION = 1
TERMINAL = frozenset({"exited", "never_started"})
FLAGS = subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0


def endpoint(value: str) -> str:
    parts = urlsplit(value.strip())
    if parts.scheme not in {"http", "https"} or not parts.hostname or parts.username or parts.password or parts.query or parts.fragment:
        raise ValueError("invalid Gitea endpoint")
    port = parts.port
    host = parts.hostname
    if ":" in host:
        host = f"[{host}]"
    if port and (parts.scheme, port) not in {("http", 80), ("https", 443)}:
        host += f":{port}"
    return urlunsplit((parts.scheme, host, parts.path.rstrip("/"), "", ""))


def parameters(data: object) -> dict:
    if not isinstance(data, dict) or data.get("mode") != "ephemeral":
        raise ValueError("expected ephemeral Runner parameters")
    url, name, labels = (data.get(key) for key in ("url", "name", "labels"))
    if not isinstance(url, str) or not isinstance(name, str) or not re.fullmatch(r"[a-zA-Z0-9_-]{1,96}", name):
        raise ValueError("invalid Runner target or name")
    if not isinstance(labels, list) or not 1 <= len(labels) <= 32 or any(
        not isinstance(x, str) or not re.fullmatch(r"[a-zA-Z0-9_.-]{1,64}(:host)?", x) for x in labels
    ):
        raise ValueError("invalid host-mode labels")
    return {"url": endpoint(url), "name": name, "labels": labels, "mode": "ephemeral"}


class HostRuntime:
    def __init__(self, cfg: dict, root: Path, resource_id: str):
        if not re.fullmatch(r"loc-[0-9a-f]{8,32}", resource_id):
            raise ValueError("invalid Local resource identity")
        self.work = root / "work" / resource_id
        self.witness = root / "control" / resource_id
        self.cfg = self.work / "config.yaml"
        self.helper = Path(cfg["runner_supervisor"]).resolve(strict=True)
        self.runner = Path(cfg["runner_binary"]).resolve(strict=True)

    def control(self, action: str) -> str:
        return subprocess.run(
            [str(self.helper), action, str(self.witness)], stdin=subprocess.DEVNULL,
            capture_output=True, text=True, timeout=10, check=True, creationflags=FLAGS,
        ).stdout.strip()

    def register(self, target: dict, token: str) -> None:
        self.work.mkdir(parents=True, exist_ok=True)
        labels = [label if ":" in label else f"{label}:host" for label in target["labels"]]
        self.cfg.write_text(
            "log:\n  level: info\nrunner:\n  file: .runner\n  capacity: 1\n"
            "  fetch_interval: 10s\n  fetch_timeout: 15s\n  shutdown_timeout: 10800s\n  labels:\n"
            + "".join(f'    - "{label}"\n' for label in labels)
            + "cache:\n  enabled: false\n",
            encoding="utf-8",
        )
        # Do not preserve native registration output: it may contain credentials.
        subprocess.run(
            [str(self.runner), "register", "--no-interactive", "--ephemeral",
             "--instance", target["url"], "--token", token, "--name", target["name"],
             "--labels", ",".join(labels), "-c", str(self.cfg)],
            cwd=self.work, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            timeout=60, check=True, creationflags=FLAGS,
        )

    def identity(self, target: dict) -> int | None:
        try:
            doc = json.loads((self.work / ".runner").read_text(encoding="utf-8"))
        except (FileNotFoundError, json.JSONDecodeError):
            return None
        if not isinstance(doc, dict):
            raise ValueError("invalid Runner identity")
        rid = doc.get("id")
        if type(rid) is not int or rid <= 0 or doc.get("name") != target["name"] or endpoint(doc.get("address", "")) != target["url"]:
            raise ValueError("Runner identity conflict")
        return rid

    def spawn(self, os_name: str, arch: str) -> subprocess.Popen:
        preparation = subprocess.run(
            [sys.executable, str(Path(runner_environment.__file__).resolve()), "prepare",
             os_name, arch, str(self.work / "environment")],
            cwd=self.work, stdin=subprocess.DEVNULL, capture_output=True, text=True,
            timeout=240, check=True, creationflags=FLAGS,
        )
        env_spec = json.loads(preparation.stdout)
        env = {**os.environ, "PATH": env_spec["path"], "RUNNERMELD_ENVIRONMENT": env_spec["profile"]}
        if env_spec.get("pythonpath"):
            env["PYTHONPATH"] = env_spec["pythonpath"]
        # A persistent file, not an inherited pipe that breaks on Provider restart.
        with (self.work / "daemon.log").open("ab") as log:
            return subprocess.Popen(
                [str(self.helper), "run", str(self.witness), str(self.runner), str(self.cfg)],
                cwd=self.work, stdin=subprocess.DEVNULL, stdout=log, stderr=log,
                env=env, creationflags=FLAGS, start_new_session=(os.name != "nt"),
            )


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def gitea_runner(target: dict, admin: str, rid: int, method: str = "GET") -> dict | None:
    req = Request(f"{target['url']}/api/v1/admin/actions/runners/{rid}", method=method,
                  headers={"Authorization": f"token {admin}", "Accept": "application/json"})
    try:
        with build_opener(NoRedirect()).open(req, timeout=10) as reply:
            if method == "DELETE":
                if reply.status != 204:
                    raise ValueError("Runner delete not confirmed")
                return None
            row = json.loads(reply.read(65536))
    except HTTPError as exc:
        if exc.code == 404:
            return None
        raise
    if not isinstance(row, dict) or row.get("id") != rid or row.get("name") != target["name"] or row.get("ephemeral") is not True:
        raise ValueError("Gitea Runner identity conflict")
    if not isinstance(row.get("busy"), bool) or not isinstance(row.get("status"), str):
        raise ValueError("unverifiable Gitea Runner state")
    return row
