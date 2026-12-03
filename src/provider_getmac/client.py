"""Async HTTP client for GetMac Usage API (`https://usage.getmac.io/v1`) and Cloud API (`https://api.getmac.io/v1`).

Uses Python stdlib (`urllib.request` + `asyncio.to_thread`) with Bearer token
authentication.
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
        extra_headers: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        url = f"{base}{path}"
        headers = {
            "Authorization": f"Bearer {token}",
            "Accept": "application/json",
            "Connection": "close",
            "User-Agent": "RunnerMeld-ProviderGetMac/0.1",
        }
        if extra_headers:
            headers.update(extra_headers)
        data: bytes | None = None
        if body is not None:
            data = json.dumps(body).encode("utf-8")
            headers["Content-Type"] = "application/json"

        ctx = ssl.create_default_context()
        if hasattr(ssl, "OP_IGNORE_UNEXPECTED_EOF"):
            ctx.options |= ssl.OP_IGNORE_UNEXPECTED_EOF

        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        last_exc: Exception | None = None
        for attempt in range(4):
            try:
                with urllib.request.urlopen(req, timeout=self.timeout, context=ctx) as resp:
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
                raise GetMacApiError(
                    f"GetMac API {method} {path} returned HTTP {exc.code}: {err_body or exc.reason}",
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
                raise GetMacApiError(f"GetMac API network error on {path}: {exc}", retryable=True) from exc
        raise GetMacApiError(f"GetMac API network error on {path}: {last_exc}", retryable=True)

    async def get_usage(self) -> dict[str, Any]:
        token = self.usage_token or self.cloud_api_key
        return await asyncio.to_thread(self._request_sync, self.usage_base, token, "GET", "/usage")

    async def create_instance(
        self,
        project_id: str,
        *,
        image: str = "macos-sequoia",
        name: str = "",
        region: str = "eu-central-ltu-1",
        machine_type: str = "mac-m4-c4-m8",
    ) -> dict[str, Any]:
        token = self.cloud_api_key or self.usage_token
        img = "macos-sequoia" if image in ("", "macos-15") else image
        body: dict[str, Any] = {
            "name": name or "runnermeld-vm",
            "image": img,
            "region": region or "eu-central-ltu-1",
            "type": machine_type or "mac-m4-c4-m8",
        }
        pid = urllib.parse.quote(project_id.strip(), safe="")
        path = f"/instances?project_id={pid}" if pid else "/instances"
        return await asyncio.to_thread(
            self._request_sync, self.api_base, token, "POST", path, body=body
        )

    async def get_instance(self, instance_id: str, *, project_id: str = "") -> dict[str, Any]:
        token = self.cloud_api_key or self.usage_token
        iid = urllib.parse.quote(instance_id.strip(), safe="")
        pid = urllib.parse.quote(project_id.strip(), safe="")
        path = f"/instances/{iid}?project_id={pid}" if pid else f"/instances/{iid}"
        return await asyncio.to_thread(
            self._request_sync, self.api_base, token, "GET", path
        )

    async def delete_instance(self, instance_id: str, *, project_id: str = "") -> dict[str, Any]:
        token = self.cloud_api_key or self.usage_token
        iid = urllib.parse.quote(instance_id.strip(), safe="")
        pid = urllib.parse.quote(project_id.strip(), safe="")
        path = f"/instances/{iid}?project_id={pid}" if pid else f"/instances/{iid}"
        return await asyncio.to_thread(
            self._request_sync, self.api_base, token, "DELETE", path
        )
