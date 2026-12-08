"""Async HTTP client for Azure DevOps Pipelines REST API 7.1 (`https://dev.azure.com`).

Uses the shared Atelier HTTP package with Basic PAT
authentication (`Authorization: Basic base64(":<PAT>")`).
"""

from __future__ import annotations

import asyncio
import base64
import http.client
import json
import re
import urllib.parse
from typing import Any

from atelier_provider_http import HttpRequestError, request_json


class AzurePipelinesApiError(HttpRequestError):
    """Error raised when Azure DevOps REST API returns a non-2xx status or network error."""


def _scoped_json(method, target, headers, payload, timeout):
    """Do not forward hosted credentials across an HTTP redirect."""
    connection = http.client.HTTPSConnection("dev.azure.com", timeout=timeout)
    try:
        connection.request(method, target, body=payload, headers=headers)
        response = connection.getresponse()
        if not 200 <= response.status < 300:
            raise AzurePipelinesApiError(
                f"Azure hosted API returned HTTP {response.status}", status_code=response.status,
                outcome_unknown=method != "GET" and (response.status >= 500 or response.status == 408),
            )
        data = response.read(2 * 1024 * 1024 + 1)
        if len(data) > 2 * 1024 * 1024:
            raise ValueError("oversized JSON")
        return json.loads(data) if data else {}
    except (OSError, http.client.HTTPException, ValueError):
        raise AzurePipelinesApiError("Azure hosted API did not return a valid response",
                                     outcome_unknown=method != "GET") from None
    finally:
        connection.close()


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
        private = path.endswith("/properties") or (
            method == "POST" and path.endswith("/runs") and isinstance(body, dict) and body.get("variables")
        )
        if private:
            if self.api_base != "https://dev.azure.com":
                raise AzurePipelinesApiError("Azure hosted operations require dev.azure.com")
            target = url.removeprefix(self.api_base)
            payload = json.dumps(body).encode() if body is not None else None
            if payload is not None:
                headers.setdefault("Content-Type", "application/json")
            result = await asyncio.to_thread(_scoped_json, method, target, headers, payload, self.timeout)
        else:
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
        revision: str | None = None,
    ) -> dict[str, Any]:
        proj = urllib.parse.quote(project.strip("/"), safe="")
        ref_name = branch if branch.startswith("refs/") else f"refs/heads/{branch}"
        body: dict[str, Any] = {
            "resources": {"repositories": {"self": {"refName": ref_name}}},
        }
        if revision is not None:
            if not re.fullmatch(r"[0-9a-f]{40}", revision):
                raise ValueError("expected a pinned Azure pipeline commit")
            body["resources"]["repositories"]["self"]["version"] = revision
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

    async def build_has_jobs(self, project: str, build_id: int) -> bool:
        path = self._control_path(project, build_id).removesuffix("/properties")
        data = await self._request("GET", path + "/timeline")
        records = data.get("records")
        if not isinstance(records, list) or any(
                not isinstance(row, dict) or not isinstance(row.get("type"), str) for row in records):
            raise AzurePipelinesApiError("invalid Azure Build timeline")
        return any(row["type"].lower() == "job" for row in records)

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
        await self._put_control_property(project, build_id, "command", signed_command)

    async def _put_control_property(self, project: str, build_id: int, lane: str, wire: str) -> None:
        key = self._control_property(lane)
        if type(wire) is not str or not wire or len(wire) > 1024:
            raise ValueError("invalid Azure hosted control message size")
        await self._request("PATCH", self._control_path(project, build_id),
                            body=[{"op": "add", "path": "/" + key, "value": wire}],
                            content_type="application/json-patch+json")


class AzureJobClient(AzurePipelinesClient):
    """Bearer access to the current Build; ever only writes the fact lane."""

    def __init__(self, collection: str, project: str, build_id: int, job_token: str):
        match = re.fullmatch(r"https://dev\.azure\.com/([a-zA-Z0-9-]+)/?", collection)
        if (match is None or not re.fullmatch(
                r"[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}", project)
                or not job_token or job_token.startswith("$(")
                or any(ch.isspace() for ch in job_token)):
            raise ValueError("invalid Azure job scope")
        super().__init__("https://dev.azure.com", match[1], job_token, timeout=10)
        self.project, self.build_id = project, build_id
        self._control_path(project, build_id)

    def _auth_header(self) -> str:
        return "Bearer " + self.api_token

    async def read_command(self) -> str | None:
        return await self.get_control_property(self.project, self.build_id, "command")

    async def write_fact(self, wire: str) -> None:
        await self._put_control_property(self.project, self.build_id, "fact", wire)
