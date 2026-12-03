"""Async HTTP client for Codemagic REST API (`https://api.codemagic.io`).

Uses Python stdlib (`urllib.request` + `asyncio.to_thread`) with `x-auth-token`
authentication.
"""

from __future__ import annotations

import asyncio
import json
import urllib.error
import urllib.parse
import urllib.request
from typing import Any


class CodemagicApiError(Exception):
    """Error raised when Codemagic API returns a non-2xx status or network error."""

    def __init__(self, message: str, *, status_code: int | None = None, retryable: bool = False) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.retryable = retryable


class CodemagicClient:
    """Thin async wrapper around Codemagic Apps & Builds REST endpoints."""

    def __init__(self, api_base: str, api_token: str, timeout: float = 20.0) -> None:
        self.api_base = api_base.rstrip("/")
        self.api_token = api_token
        self.timeout = timeout

    def _request_sync(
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
            "x-auth-token": self.api_token,
            "Accept": "application/json",
            "User-Agent": "RunnerMeld-ProviderCodemagic/0.1",
        }
        data: bytes | None = None
        if body is not None:
            data = json.dumps(body).encode("utf-8")
            headers["Content-Type"] = "application/json"

        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                raw = resp.read().decode("utf-8", errors="replace").strip()
                if not raw:
                    return {}
                parsed = json.loads(raw)
                return parsed if isinstance(parsed, dict) else {"items": parsed}
        except urllib.error.HTTPError as exc:
            err_body = ""
            try:
                err_body = exc.read().decode("utf-8", errors="replace").strip()[:300]
            except Exception:  # noqa: BLE001
                pass
            retryable = exc.code >= 500 or exc.code == 429
            raise CodemagicApiError(
                f"Codemagic API {method} {path} returned HTTP {exc.code}: {err_body or exc.reason}",
                status_code=exc.code,
                retryable=retryable,
            ) from exc
        except urllib.error.URLError as exc:
            raise CodemagicApiError(f"Codemagic API network error on {path}: {exc.reason}", retryable=True) from exc
        except TimeoutError as exc:
            raise CodemagicApiError(f"Codemagic API timeout on {path}", retryable=True) from exc

    async def _request(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        body: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        return await asyncio.to_thread(self._request_sync, method, path, params=params, body=body)

    async def list_apps(self) -> list[dict[str, Any]]:
        resp = await self._request("GET", "/apps")
        apps = resp.get("applications") or resp.get("apps") or resp.get("items")
        return apps if isinstance(apps, list) else []

    async def list_builds(self, *, app_id: str | None = None) -> list[dict[str, Any]]:
        resp = await self._request("GET", "/builds", params={"appId": app_id})
        builds = resp.get("builds") or resp.get("items")
        return builds if isinstance(builds, list) else []

    async def start_build(
        self,
        app_id: str,
        workflow_id: str,
        *,
        branch: str = "main",
        environment: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {
            "appId": app_id,
            "workflowId": workflow_id,
            "branch": branch,
        }
        if environment:
            body["environment"] = environment
        return await self._request("POST", "/builds", body=body)

    async def get_build(self, build_id: str) -> dict[str, Any]:
        bid = urllib.parse.quote(build_id.strip(), safe="")
        resp = await self._request("GET", f"/builds/{bid}")
        return resp.get("build") if isinstance(resp.get("build"), dict) else resp

    async def cancel_build(self, build_id: str) -> dict[str, Any]:
        bid = urllib.parse.quote(build_id.strip(), safe="")
        return await self._request("POST", f"/builds/{bid}/cancel")
