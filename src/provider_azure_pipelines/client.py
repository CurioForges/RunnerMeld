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
        body: dict[str, Any] | list[dict[str, Any]] | None = None,
        content_type: str | None = None,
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
        if content_type is not None:
            headers["Content-Type"] = content_type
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
        template_parameters: dict[str, Any] | None = None,
        variables: dict[str, dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        proj = urllib.parse.quote(project.strip("/"), safe="")
        ref_name = branch if branch.startswith("refs/") else f"refs/heads/{branch}"
        body: dict[str, Any] = {
            "resources": {"repositories": {"self": {"refName": ref_name}}},
        }
        if template_parameters:
            body["templateParameters"] = template_parameters
        if variables:
            body["variables"] = variables
        return await self._request("POST", f"/{proj}/_apis/pipelines/{pipeline_id}/runs", body=body)

    async def get_run(self, project: str, pipeline_id: int | str, run_id: int | str) -> dict[str, Any]:
        proj = urllib.parse.quote(project.strip("/"), safe="")
        return await self._request("GET", f"/{proj}/_apis/pipelines/{pipeline_id}/runs/{run_id}")

    async def get_build(self, project: str, build_id: int | str) -> dict[str, Any]:
        proj = urllib.parse.quote(project.strip("/"), safe="")
        return await self._request("GET", f"/{proj}/_apis/build/builds/{build_id}")

    async def cancel_build(self, project: str, build_id: int | str) -> dict[str, Any]:
        proj = urllib.parse.quote(project.strip("/"), safe="")
        return await self._request("PATCH", f"/{proj}/_apis/build/builds/{build_id}", body={"status": "cancelling"})


    @staticmethod
    def _control_property(lane: str) -> str:
        if lane not in {"command", "fact"}:
            raise ValueError("unknown hosted control lane")
        return f"runnermeld-host-v1-{lane}"

    def _control_path(self, project: str, build_id: int) -> str:
        if self.api_base != "https://dev.azure.com" or type(build_id) is not int or not 0 < build_id < 2**31:
            raise ValueError("invalid Azure hosted control target")
        project = urllib.parse.quote(project.strip("/"), safe="")
        return f"/{project}/_apis/build/builds/{build_id}/properties"

    async def get_control_property(self, project: str, build_id: int, lane: str) -> str | None:
        key = self._control_property(lane)
        data = await self._request("GET", self._control_path(project, build_id), params={"filter": key})
        value = data.get(key)
        if value is not None and (type(value) is not str or len(value) > 1024):
            raise AzurePipelinesApiError("invalid Azure hosted control property")
        return value

    async def put_host_command(self, project: str, build_id: int, signed_command: str) -> None:
        key = self._control_property("command")
        if type(signed_command) is not str or not signed_command or len(signed_command) > 1024:
            raise ValueError("invalid Azure hosted command size")
        await self._request("PATCH", self._control_path(project, build_id),
                            body=[{"op": "add", "path": "/" + key, "value": signed_command}],
                            content_type="application/json-patch+json")
