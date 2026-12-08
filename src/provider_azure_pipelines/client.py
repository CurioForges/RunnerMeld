"""Async HTTP client for Azure DevOps Pipelines REST API 7.1 (`https://dev.azure.com`).

Uses the shared Atelier HTTP package with Basic PAT
authentication (`Authorization: Basic base64(":<PAT>")`).
"""

from __future__ import annotations

import base64
import urllib.parse
from typing import Any

from atelier_provider_http import HttpRequestError, request_json


class AzurePipelinesApiError(HttpRequestError):
    """Error raised when Azure DevOps REST API returns a non-2xx status or network error."""


class AzurePipelinesClient:
    """Thin async wrapper around Azure DevOps Pipelines & Build REST API 7.1."""

    def __init__(self, api_base: str, organization: str, api_token: str, timeout: float = 20.0) -> None:
        self.api_base = api_base.rstrip("/")
        self.organization = organization.strip("/")
        self.api_token = api_token
        self.timeout = timeout

    def _auth_header(self) -> str:
        raw = f":{self.api_token}".encode("utf-8")
        return "Basic " + base64.b64encode(raw).decode("ascii")

    async def _request(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        body: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        url = f"{self.api_base}/{urllib.parse.quote(self.organization, safe='')}{path}"
        merged_params = {"api-version": "7.1"}
        if params:
            merged_params.update({k: v for k, v in params.items() if v is not None and v != ""})
        url = f"{url}?{urllib.parse.urlencode(merged_params)}"

        headers = {
            "Authorization": self._auth_header(),
            "Accept": "application/json",
            "User-Agent": "RunnerMeld-ProviderAzurePipelines/0.1",
        }
        result = await request_json(
            method, url, headers=headers, body=body, timeout=self.timeout,
            operation=f"Azure DevOps API {method} {path}", error_type=AzurePipelinesApiError,
        )
        return result if isinstance(result, dict) else {"value": result}

    async def list_pipelines(self, project: str) -> list[dict[str, Any]]:
        proj = urllib.parse.quote(project.strip("/"), safe="")
        resp = await self._request("GET", f"/{proj}/_apis/pipelines")
        vals = resp.get("value")
        return vals if isinstance(vals, list) else []

    async def list_builds(self, project: str, *, min_time: str | None = None) -> list[dict[str, Any]]:
        proj = urllib.parse.quote(project.strip("/"), safe="")
        resp = await self._request("GET", f"/{proj}/_apis/build/builds", params={"minTime": min_time})
        vals = resp.get("value")
        if not isinstance(vals, list) or any(not isinstance(build, dict) for build in vals):
            raise AzurePipelinesApiError("Azure build list returned an invalid envelope")
        return vals

    async def run_pipeline(
        self,
        project: str,
        pipeline_id: int | str,
        *,
        branch: str = "main",
        revision: str | None = None,
        template_parameters: dict[str, Any] | None = None,
        variables: dict[str, dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        proj = urllib.parse.quote(project.strip("/"), safe="")
        ref_name = branch if branch.startswith("refs/") else f"refs/heads/{branch}"
        source = {"refName": ref_name}
        if revision is not None:
            source["version"] = revision
        body: dict[str, Any] = {"resources": {"repositories": {"self": source}}}
        if template_parameters:
            body["templateParameters"] = template_parameters
        if variables:
            body["variables"] = variables
        return await self._request("POST", f"/{proj}/_apis/pipelines/{pipeline_id}/runs", body=body)

    async def list_runs(self, project: str, pipeline_id: int) -> list[dict[str, Any]]:
        proj = urllib.parse.quote(project.strip("/"), safe="")
        response = await self._request("GET", f"/{proj}/_apis/pipelines/{pipeline_id}/runs")
        rows = response.get("value")
        if not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows):
            raise AzurePipelinesApiError("Azure run list returned an invalid envelope")
        return rows

    async def get_run(self, project: str, pipeline_id: int | str, run_id: int | str) -> dict[str, Any]:
        proj = urllib.parse.quote(project.strip("/"), safe="")
        return await self._request("GET", f"/{proj}/_apis/pipelines/{pipeline_id}/runs/{run_id}")

    async def get_build(self, project: str, build_id: int | str) -> dict[str, Any]:
        proj = urllib.parse.quote(project.strip("/"), safe="")
        return await self._request("GET", f"/{proj}/_apis/build/builds/{build_id}")

    async def get_build_timeline(self, project: str, build_id: int | str) -> list[dict[str, Any]]:
        proj = urllib.parse.quote(project.strip("/"), safe="")
        if not str(build_id).isascii() or not str(build_id).isdecimal() or int(build_id) <= 0:
            raise ValueError("invalid Azure build ID")
        timeline = await self._request("GET", f"/{proj}/_apis/build/builds/{build_id}/timeline")
        records = timeline.get("records")
        if not isinstance(records, list) or any(not isinstance(row, dict) for row in records):
            raise AzurePipelinesApiError("Azure build timeline returned an invalid envelope")
        return records

    async def cancel_build(self, project: str, build_id: int | str) -> dict[str, Any]:
        proj = urllib.parse.quote(project.strip("/"), safe="")
        return await self._request("PATCH", f"/{proj}/_apis/build/builds/{build_id}", body={"status": "cancelling"})
