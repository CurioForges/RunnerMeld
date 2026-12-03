"""Async HTTP client for dispatching and tracking Blacksmith runners via GitHub Actions REST API.

Uses Python stdlib (`urllib.request` + `asyncio.to_thread`) with Bearer token authentication.
"""

from __future__ import annotations

import asyncio
import http.client
import json
import ssl
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any


class BlacksmithApiError(Exception):
    """Error raised when GitHub Actions API returns a non-2xx status or network error."""

    def __init__(self, message: str, *, status_code: int | None = None, retryable: bool = False) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.retryable = retryable


class BlacksmithClient:
    """Thin async GitHub Actions REST client for Blacksmith-hosted workflow runs."""

    def __init__(
        self,
        *,
        api_base: str = "https://api.github.com",
        github_token: str = "",
        timeout: float = 20.0,
    ) -> None:
        self.api_base = api_base.rstrip("/")
        self.github_token = github_token
        self.timeout = timeout

    def _request_sync(
        self,
        method: str,
        path: str,
        *,
        body: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        url = f"{self.api_base}{path}"
        headers = {
            "Authorization": f"Bearer {self.github_token}",
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28",
            "User-Agent": "RunnerMeld-ProviderBlacksmith/0.1",
            "Connection": "close",
        }
        data: bytes | None = None
        if body is not None:
            data = json.dumps(body).encode("utf-8")
            headers["Content-Type"] = "application/json"

        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        last_exc: Exception | None = None
        for attempt in range(4):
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
                if retryable and attempt < 3:
                    time.sleep(0.5 * (2**attempt))
                    continue
                raise BlacksmithApiError(
                    f"GitHub Actions API {method} {path} returned HTTP {exc.code}: {err_body or exc.reason}",
                    status_code=exc.code,
                    retryable=retryable,
                ) from exc
            except (
                urllib.error.URLError,
                ssl.SSLError,
                TimeoutError,
                ConnectionResetError,
                http.client.HTTPException,
                OSError,
            ) as exc:
                last_exc = exc
                if attempt < 3:
                    time.sleep(0.5 * (2**attempt))
                    continue
                raise BlacksmithApiError(f"GitHub Actions API network error on {path}: {exc}", retryable=True) from exc
        raise BlacksmithApiError(f"GitHub Actions API network error on {path}: {last_exc}", retryable=True)

    async def get_repo(self, repo_slug: str) -> dict[str, Any]:
        owner, repo = _split_repo(repo_slug)
        return await asyncio.to_thread(self._request_sync, "GET", f"/repos/{owner}/{repo}")

    async def dispatch_workflow(
        self,
        repo_slug: str,
        workflow_file: str,
        *,
        ref: str = "main",
        inputs: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        owner, repo = _split_repo(repo_slug)
        wf = urllib.parse.quote(workflow_file.strip(), safe="")
        payload: dict[str, Any] = {"ref": ref}
        if inputs:
            payload["inputs"] = inputs
        return await asyncio.to_thread(
            self._request_sync,
            "POST",
            f"/repos/{owner}/{repo}/actions/workflows/{wf}/dispatches",
            body=payload,
        )

    async def list_workflow_runs(
        self,
        repo_slug: str,
        workflow_file: str,
        *,
        per_page: int = 50,
    ) -> list[dict[str, Any]]:
        owner, repo = _split_repo(repo_slug)
        wf = urllib.parse.quote(workflow_file.strip(), safe="")
        resp = await asyncio.to_thread(
            self._request_sync,
            "GET",
            f"/repos/{owner}/{repo}/actions/workflows/{wf}/runs?per_page={per_page}",
        )
        runs = resp.get("workflow_runs")
        return runs if isinstance(runs, list) else []

    async def get_workflow_run(self, repo_slug: str, run_id: str | int) -> dict[str, Any]:
        owner, repo = _split_repo(repo_slug)
        return await asyncio.to_thread(
            self._request_sync,
            "GET",
            f"/repos/{owner}/{repo}/actions/runs/{run_id}",
        )

    async def list_run_jobs(self, repo_slug: str, run_id: str | int) -> list[dict[str, Any]]:
        owner, repo = _split_repo(repo_slug)
        resp = await asyncio.to_thread(
            self._request_sync,
            "GET",
            f"/repos/{owner}/{repo}/actions/runs/{run_id}/jobs?per_page=20",
        )
        jobs = resp.get("jobs")
        return jobs if isinstance(jobs, list) else []

    async def cancel_workflow_run(self, repo_slug: str, run_id: str | int) -> dict[str, Any]:
        owner, repo = _split_repo(repo_slug)
        return await asyncio.to_thread(
            self._request_sync,
            "POST",
            f"/repos/{owner}/{repo}/actions/runs/{run_id}/cancel",
        )


def _split_repo(repo_slug: str) -> tuple[str, str]:
    parts = [p.strip() for p in repo_slug.strip().strip("/").split("/") if p.strip()]
    if len(parts) != 2:
        raise BlacksmithApiError(f"无效的 GitHub 仓库标识 '{repo_slug}'，期望格式 owner/repo")
    return urllib.parse.quote(parts[0], safe=""), urllib.parse.quote(parts[1], safe="")
