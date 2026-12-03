"""Async HTTP client for Azure DevOps Pipelines REST API 7.1 (`https://dev.azure.com`).

Uses Python stdlib (`urllib.request` + `asyncio.to_thread`) with Basic PAT
authentication (`Authorization: Basic base64(":<PAT>")`).
"""

from __future__ import annotations

import asyncio
import base64
import json
import urllib.error
import urllib.parse
import urllib.request
from typing import Any


class AzurePipelinesApiError(Exception):
    """Error raised when Azure DevOps REST API returns a non-2xx status or network error."""

    def __init__(self, message: str, *, status_code: int | None = None, retryable: bool = False) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.retryable = retryable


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

    def _request_sync(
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
                return parsed if isinstance(parsed, dict) else {"value": parsed}
        except urllib.error.HTTPError as exc:
            err_body = ""
            try:
                err_body = exc.read().decode("utf-8", errors="replace").strip()[:300]
            except Exception:  # noqa: BLE001
                pass
            retryable = exc.code >= 500 or exc.code == 429
            raise AzurePipelinesApiError(
                f"Azure DevOps API {method} {path} returned HTTP {exc.code}: {err_body or exc.reason}",
                status_code=exc.code,
                retryable=retryable,
            ) from exc
        except urllib.error.URLError as exc:
            raise AzurePipelinesApiError(f"Azure DevOps API network error on {path}: {exc.reason}", retryable=True) from exc
        except TimeoutError as exc:
            raise AzurePipelinesApiError(f"Azure DevOps API timeout on {path}", retryable=True) from exc

    async def _request(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        body: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        return await asyncio.to_thread(self._request_sync, method, path, params=params, body=body)

    async def list_pipelines(self, project: str) -> list[dict[str, Any]]:
        proj = urllib.parse.quote(project.strip("/"), safe="")
        resp = await self._request("GET", f"/{proj}/_apis/pipelines")
        vals = resp.get("value")
        return vals if isinstance(vals, list) else []

    async def list_builds(self, project: str, *, min_time: str | None = None) -> list[dict[str, Any]]:
        proj = urllib.parse.quote(project.strip("/"), safe="")
        resp = await self._request("GET", f"/{proj}/_apis/build/builds", params={"minTime": min_time})
        vals = resp.get("value")
        return vals if isinstance(vals, list) else []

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

    async def cancel_build(self, project: str, build_id: int | str) -> dict[str, Any]:
        proj = urllib.parse.quote(project.strip("/"), safe="")
        return await self._request("PATCH", f"/{proj}/_apis/build/builds/{build_id}", body={"status": "cancelling"})
