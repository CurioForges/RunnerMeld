"""Async HTTP client for CircleCI API v2 (`https://circleci.com/api/v2`).

Uses the shared Atelier HTTP package with `Circle-Token`
header authentication.
"""

from __future__ import annotations

import urllib.parse
from typing import Any

from atelier_provider_http import HttpRequestError, request_json


class CircleCiApiError(HttpRequestError):
    """Error raised when CircleCI API v2 returns a non-2xx status or network error."""


class CircleCiClient:
    """Thin async wrapper around CircleCI v2 Insights & Pipeline endpoints."""

    def __init__(self, api_base: str, api_token: str, timeout: float = 20.0) -> None:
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
            "Circle-Token": self.api_token,
            "Accept": "application/json",
            "User-Agent": "RunnerMeld-ProviderCircleCI/0.1",
        }
        result = await request_json(
            method, url, headers=headers, body=body, timeout=self.timeout,
            operation=f"CircleCI API {method} {path}", error_type=CircleCiApiError,
        )
        return result if isinstance(result, dict) else {"items": result}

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
