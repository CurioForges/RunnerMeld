"""Async HTTP client for CNB Open API (https://api.cnb.cool).

Implements the exact Swagger endpoints for Cloud-Native Dev workspaces and
organization monthly quota/usage queries with the shared Atelier provider HTTP package.
"""

from __future__ import annotations

import re
import urllib.parse
from typing import Any

from atelier_provider_http import HttpRequestError, request_json


class CnbApiError(HttpRequestError):
    """Error raised when CNB Open API returns a non-2xx status or network error."""


def parse_ssh_command(ssh_cmd: str, remote_ssh: str = "", workspace_dir: str = "/workspace") -> dict[str, Any]:
    """Parse CNB's `ssh` login string (e.g. `ssh user@host -p 2222`) into structured access fields."""
    text = (ssh_cmd or "").strip()
    user = "root"
    host = ""
    port = 22

    # Match optional `-p <port>`
    port_match = re.search(r"-p\s+(\d+)", text)
    if port_match:
        port = int(port_match.group(1))

    # Match `user@host`
    target_match = re.search(r"([A-Za-z0-9._+-]+)@([A-Za-z0-9.-]+)", text)
    if target_match:
        user = target_match.group(1)
        host = target_match.group(2)
    elif remote_ssh:
        # Fallback: parse `ssh://user@host:port/...`
        parsed = urllib.parse.urlparse(remote_ssh if "://" in remote_ssh else f"ssh://{remote_ssh}")
        if parsed.username:
            user = parsed.username
        if parsed.hostname:
            host = parsed.hostname
        if parsed.port:
            port = parsed.port

    return {
        "protocol": "ssh",
        "host": host,
        "port": port,
        "user": user,
        "workspace_dir": workspace_dir or "/workspace",
        "ssh_command": text,
    }


class CnbClient:
    """Thin async wrapper around CNB Open API endpoints."""

    def __init__(self, api_base: str, api_token: str, timeout: float = 15.0) -> None:
        self.api_base = api_base.rstrip("/")
        self.api_token = api_token
        self.timeout = timeout

    async def _request(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        body: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        url = f"{self.api_base}{path}"
        if params:
            qs = urllib.parse.urlencode({k: v for k, v in params.items() if v is not None and v != ""})
            if qs:
                url = f"{url}?{qs}"

        headers = {
            "Authorization": f"Bearer {self.api_token}",
            "Accept": "application/vnd.cnb.api+json, application/json",
            "User-Agent": "RunnerMeld-ProviderCNB/0.1",
        }
        result = await request_json(
            method, url, headers=headers, body=body, timeout=self.timeout,
            operation=f"CNB API {method} {path}", error_type=CnbApiError,
        )
        return result if isinstance(result, dict) else {"items": result}

    async def get_charge_quota(self, org_slug: str) -> dict[str, Any]:
        slug = org_slug.strip("/")
        return await self._request("GET", f"/{slug}/-/charge/quota")

    async def get_charge_volume(self, org_slug: str, month: str | None = None) -> dict[str, Any]:
        slug = org_slug.strip("/")
        return await self._request("GET", f"/{slug}/-/charge/volume", params={"month": month})

    async def list_workspaces(
        self,
        *,
        slug: str | None = None,
        status: str | None = None,
        page_size: int = 100,
    ) -> list[dict[str, Any]]:
        resp = await self._request(
            "GET",
            "/workspace/list",
            params={"slug": slug, "status": status, "page": 1, "page_size": page_size},
        )
        items = resp.get("list")
        return items if isinstance(items, list) else []

    async def start_workspace(self, repo_slug: str, branch: str = "main") -> dict[str, Any]:
        repo = repo_slug.strip("/")
        return await self._request(
            "POST",
            f"/{repo}/-/workspace/start",
            body={"branch": branch, "ref": f"refs/heads/{branch}"},
        )

    async def get_workspace_detail(self, repo_slug: str, sn: str) -> dict[str, Any]:
        repo = repo_slug.strip("/")
        return await self._request("GET", f"/{repo}/-/workspace/detail/{urllib.parse.quote(sn, safe='')}")

    async def stop_workspace(self, sn: str) -> dict[str, Any]:
        return await self._request("POST", "/workspace/stop", body={"sn": sn})

    async def delete_workspace(self, sn: str) -> dict[str, Any]:
        return await self._request("POST", "/workspace/delete", body={"sn": sn})

    async def start_build(
        self,
        repo_slug: str,
        *,
        branch: str = "main",
        event: str = "api_trigger_runnermeld",
        title: str = "Ephemeral compute",
        config_yaml: str = "",
        env: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        repo = repo_slug.strip("/")
        body: dict[str, Any] = {
            "branch": branch,
            "event": event,
            "title": title,
            "sync": "false",
        }
        if config_yaml:
            body["config"] = config_yaml
        if env:
            body["env"] = {str(k): str(v) for k, v in env.items()}
        return await self._request("POST", f"/{repo}/-/build/start", body=body)

    async def get_build_status(self, repo_slug: str, sn: str) -> dict[str, Any]:
        """Query CNB cloud-native build status (`GET /{repo}/-/build/status/{sn}`)."""
        repo = repo_slug.strip("/")
        return await self._request("GET", f"/{repo}/-/build/status/{sn}")

    async def stop_build(self, repo_slug: str, sn: str) -> dict[str, Any]:
        repo = repo_slug.strip("/")
        return await self._request("POST", f"/{repo}/-/build/stop/{urllib.parse.quote(sn, safe='')}")
