"""Async HTTP client for GetMac Usage API (`https://usage.getmac.io/v1`) and Cloud API (`https://api.getmac.io/v1`).

Uses Python stdlib (`urllib.request` + `asyncio.to_thread`) with Bearer token
authentication.
"""

from __future__ import annotations

import asyncio
import json
import urllib.error
import urllib.parse
import urllib.request
from typing import Any


class GetMacApiError(Exception):
    """Error raised when GetMac API returns a non-2xx status or network error."""

    def __init__(self, message: str, *, status_code: int | None = None, retryable: bool = False) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.retryable = retryable


class GetMacClient:
    """Thin async wrapper around GetMac Usage API and Cloud Control Plane API."""

    def __init__(
        self,
        *,
        usage_base: str = "https://usage.getmac.io/v1",
        api_base: str = "https://api.getmac.io/v1",
        usage_token: str = "",
        cloud_api_key: str = "",
        timeout: float = 20.0,
    ) -> None:
        self.usage_base = usage_base.rstrip("/")
        self.api_base = api_base.rstrip("/")
        self.usage_token = usage_token
        self.cloud_api_key = cloud_api_key
        self.timeout = timeout

    def _request_sync(
        self,
        base: str,
        token: str,
        method: str,
        path: str,
        *,
        body: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        url = f"{base}{path}"
        headers = {
            "Authorization": f"Bearer {token}",
            "Accept": "application/json",
            "User-Agent": "RunnerMeld-ProviderGetMac/0.1",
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
            raise GetMacApiError(
                f"GetMac API {method} {path} returned HTTP {exc.code}: {err_body or exc.reason}",
                status_code=exc.code,
                retryable=retryable,
            ) from exc
        except urllib.error.URLError as exc:
            raise GetMacApiError(f"GetMac API network error on {path}: {exc.reason}", retryable=True) from exc
        except TimeoutError as exc:
            raise GetMacApiError(f"GetMac API timeout on {path}", retryable=True) from exc

    async def get_usage(self) -> dict[str, Any]:
        token = self.usage_token or self.cloud_api_key
        return await asyncio.to_thread(self._request_sync, self.usage_base, token, "GET", "/usage")

    async def create_instance(self, project_id: str, *, image: str = "macos-15", name: str = "") -> dict[str, Any]:
        token = self.cloud_api_key or self.usage_token
        body: dict[str, Any] = {"project_id": project_id, "image": image}
        if name:
            body["name"] = name
        return await asyncio.to_thread(self._request_sync, self.api_base, token, "POST", "/instances", body=body)

    async def get_instance(self, instance_id: str) -> dict[str, Any]:
        token = self.cloud_api_key or self.usage_token
        iid = urllib.parse.quote(instance_id.strip(), safe="")
        return await asyncio.to_thread(self._request_sync, self.api_base, token, "GET", f"/instances/{iid}")

    async def delete_instance(self, instance_id: str) -> dict[str, Any]:
        token = self.cloud_api_key or self.usage_token
        iid = urllib.parse.quote(instance_id.strip(), safe="")
        return await asyncio.to_thread(self._request_sync, self.api_base, token, "DELETE", f"/instances/{iid}")
