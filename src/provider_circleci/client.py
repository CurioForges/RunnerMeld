"""Async HTTP client for CircleCI API v2 (`https://circleci.com/api/v2`).

Uses Python stdlib (`urllib.request` + `asyncio.to_thread`) with `Circle-Token`
header authentication.
"""

from __future__ import annotations

import asyncio
import json
import urllib.error
import urllib.parse
import urllib.request
from typing import Any


class CircleCiApiError(Exception):
    """Error raised when CircleCI API v2 returns a non-2xx status or network error."""

    def __init__(self, message: str, *, status_code: int | None = None, retryable: bool = False) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.retryable = retryable


class CircleCiClient:
    """Thin async wrapper around CircleCI v2 Insights & Pipeline endpoints."""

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
            "Circle-Token": self.api_token,
            "Accept": "application/json",
            "User-Agent": "RunnerMeld-ProviderCircleCI/0.1",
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
            raise CircleCiApiError(
                f"CircleCI API {method} {path} returned HTTP {exc.code}: {err_body or exc.reason}",
                status_code=exc.code,
                retryable=retryable,
            ) from exc
        except urllib.error.URLError as exc:
            raise CircleCiApiError(f"CircleCI API network error on {path}: {exc.reason}", retryable=True) from exc
        except TimeoutError as exc:
            raise CircleCiApiError(f"CircleCI API timeout on {path}", retryable=True) from exc

    async def _request(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        body: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        return await asyncio.to_thread(self._request_sync, method, path, params=params, body=body)

    async def list_collaborations(self) -> list[dict[str, Any]]:
        resp = await self._request("GET", "/me/collaborations")
        items = resp.get("items")
        return items if isinstance(items, list) else []

    async def get_org_summary(self, org_slug: str, *, window: str = "last-30-days") -> dict[str, Any]:
        slug = org_slug.strip("/")
        return await self._request("GET", f"/insights/{slug}/summary", params={"reporting-window": window})

    async def get_project(self, project_slug: str) -> dict[str, Any]:
        slug = project_slug.strip("/")
        return await self._request("GET", f"/project/{slug}")

    async def list_pipeline_definitions(self, project_id: str) -> list[dict[str, Any]]:
        pid = urllib.parse.quote(project_id.strip(), safe="")
        resp = await self._request("GET", f"/projects/{pid}/pipeline-definitions")
        items = resp.get("pipeline_definitions") or resp.get("items")
        return items if isinstance(items, list) else []

    async def trigger_pipeline(
        self,
        project_slug: str,
        *,
        branch: str = "main",
        parameters: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        slug = project_slug.strip("/")
        if slug.startswith("circleci/"):
            proj = await self.get_project(slug)
            project_id = str(proj.get("id") or "").strip()
            if not project_id:
                raise CircleCiApiError(f"CircleCI project '{slug}' did not return a project UUID")
            defs = await self.list_pipeline_definitions(project_id)
            if not defs or not defs[0].get("id"):
                raise CircleCiApiError(f"CircleCI project '{slug}' has no pipeline definitions configured")
            def_id = str(defs[0]["id"]).strip()
            run_body: dict[str, Any] = {
                "definition_id": def_id,
                "config": {"branch": branch},
                "checkout": {"branch": branch},
            }
            if parameters:
                run_body["parameters"] = parameters
            try:
                return await self._request("POST", f"/project/{slug}/pipeline/run", body=run_body)
            except CircleCiApiError as exc:
                if (exc.status_code == 400 and parameters and "Unexpected argument" in str(exc)
                        and "rm_bootstrap_00" not in parameters):
                    run_body.pop("parameters", None)
                    return await self._request("POST", f"/project/{slug}/pipeline/run", body=run_body)
                raise

        body: dict[str, Any] = {"branch": branch}
        if parameters:
            body["parameters"] = parameters
        return await self._request("POST", f"/project/{slug}/pipeline", body=body)

    async def list_pipeline_workflows(self, pipeline_id: str) -> list[dict[str, Any]]:
        pid = urllib.parse.quote(pipeline_id.strip(), safe="")
        resp = await self._request("GET", f"/pipeline/{pid}/workflow")
        items = resp.get("items")
        return items if isinstance(items, list) else []

    async def cancel_workflow(self, workflow_id: str) -> dict[str, Any]:
        wid = urllib.parse.quote(workflow_id.strip(), safe="")
        return await self._request("POST", f"/workflow/{wid}/cancel")
