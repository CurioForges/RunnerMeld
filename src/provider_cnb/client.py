"""Async boundary around the official Python CNB SDK."""

from __future__ import annotations

import asyncio
import re
import urllib.parse
from typing import Any

from cnb import CNBClient
from cnb.exceptions import CNBAPIError
from cnb.models import dto, openapi


from .workspace_ssh import parse_workspace_login

class CnbApiError(Exception):
    """Sanitized status and retry semantics; never expose provider response bodies."""

    def __init__(self, message, *, status_code=None, retryable=False, outcome_unknown=False):
        super().__init__(message)
        self.status_code = status_code
        self.retryable = retryable
        self.outcome_unknown = outcome_unknown


def _reject_redirect(response, *args, **kwargs):
    # Do not follow a provider redirect: a 307/308 could replay a mutating call.
    if 300 <= response.status_code < 400:
        raise CNBAPIError(status_code=response.status_code)
    return response


def parse_ssh_command(ssh_cmd: str, remote_ssh: str = "", workspace_dir: str = "/workspace") -> dict[str, Any]:
    """Parse CNB's `ssh` login string (e.g. `ssh user@host -p 2222`) into structured access fields."""
    text = (ssh_cmd or "").strip()
    user = "root"
    host = ""
    port = 22

    if text:
        try:
            endpoint = parse_workspace_login(text)
            host, port, user = endpoint.host, endpoint.port, endpoint.user
        except ValueError:
            raise CnbApiError("CNB workspace SSH descriptor is untrusted", retryable=True) from None
    elif remote_ssh:
        try:
            parsed = urllib.parse.urlparse(remote_ssh if "://" in remote_ssh else f"ssh://{remote_ssh}")
            if parsed.scheme != "ssh" or parsed.password or not parsed.hostname or not parsed.username:
                raise ValueError()
            endpoint = parse_workspace_login(f"ssh -p {parsed.port or 22} {parsed.username}@{parsed.hostname}")
            host, port, user = endpoint.host, endpoint.port, endpoint.user
        except ValueError:
            raise CnbApiError("CNB workspace SSH descriptor is untrusted", retryable=True) from None

    return {
        "protocol": "ssh",
        "host": host,
        "port": port,
        "user": user,
        "workspace_dir": workspace_dir or "/workspace",
        "ssh_command": text,
    }



class CnbClient:
    """Keep the existing domain-facing interface; SDK services own the wire format."""

    def __init__(self, api_base: str, api_token: str, timeout: int = 15) -> None:
        self.api_base = api_base.rstrip("/")
        self.api_token = api_token
        self.timeout = timeout

    def _invoke(self, service, method, args, kwargs):
        sdk = CNBClient(base_url=self.api_base, api_key=self.api_token, timeout=self.timeout, max_retries=0)
        with sdk.session:
            sdk.session.hooks["response"].append(_reject_redirect)
            if (service, method) == ("build", "get_build_status"):
                # python-cnb 1.29.15 models live labels/metrics too narrowly.
                # Keep its authenticated HTTP path and retain the provider's
                # exact status facts instead of silently losing the response.
                repo, run = args
                value = sdk.request(method="GET", endpoint=f"/{repo}/-/build/status/{run}")
                if not isinstance(value, dict) or not isinstance(value.get("status"), str):
                    raise CNBAPIError()
                return value
            model = getattr(getattr(sdk.cnb, service), method)(*args, **kwargs)
            if (service, method) in {("git", "put_commit_annotations"), ("git", "delete_commit_annotation")}:
                return {}
            if (service, method) == ("git", "get_commit_annotations"):
                if not isinstance(model, list) or len(model) > 1000 or any(x is None for x in model):
                    raise CNBAPIError()
                return {"annotations": [row.model_dump(by_alias=True, include={"key", "value"}) for row in model]}
            if model is None:
                raise CNBAPIError()
            return model.model_dump(by_alias=True, exclude_none=True)

    async def _call(self, service, method, *args, write=False, **kwargs):
        # Retry reads once on transport/server failure; never replay a cloud mutation.
        for attempt in range(1 if write else 2):
            try:
                return await asyncio.to_thread(self._invoke, service, method, args, kwargs)
            except CNBAPIError as exc:
                code = exc.status_code
                retryable = code is None or code in (408, 429) or code >= 500
                unknown = write and (code is None or code == 408 or 300 <= code < 400 or code >= 500)
                message = f"CNB {service}.{method}: HTTP {code}" if code else f"CNB {service}.{method}: no valid response"
                if code == 422 and method == "stop_build" and "STOP_FAIL_WRONG_STATUS" in (exc.errmsg or ""):
                    message += " (STOP_FAIL_WRONG_STATUS)"
                if write or attempt or not retryable:
                    raise CnbApiError(message, status_code=code, retryable=retryable, outcome_unknown=unknown) from None
                await asyncio.sleep(0.5)

    @staticmethod
    def _slug(value):
        return "/".join(urllib.parse.quote(part, safe="") for part in value.strip("/").split("/"))

    async def get_charge_quota(self, org_slug: str) -> dict[str, Any]:
        return await self._call("charge", "get_quota", self._slug(org_slug))

    async def get_charge_volume(self, org_slug: str, month: str | None = None) -> dict[str, Any]:
        return await self._call("charge", "get_volume", self._slug(org_slug), month=month)

    async def list_workspaces(self, *, slug=None, status=None, page_size=100) -> list[dict[str, Any]]:
        resp = await self._call("workspace", "list_workspaces", slug=slug, status=status, page=1, page_size=page_size)
        return resp.get("list") or []

    async def get_branch(self, repo_slug: str, branch: str) -> dict[str, Any]:
        return await self._call("git", "get_branch", self._slug(repo_slug), urllib.parse.quote(branch, safe=""))

    async def start_workspace(self, repo_slug: str, branch: str = "main") -> dict[str, Any]:
        return await self._call("workspace", "start_workspace", self._slug(repo_slug),
                                dto.StartWorkspaceReq(branch=branch, ref=f"refs/heads/{branch}"), write=True)

    async def get_workspace_detail(self, repo_slug: str, sn: str) -> dict[str, Any]:
        return await self._call("workspace", "get_workspace_detail", self._slug(repo_slug),
                                urllib.parse.quote(sn, safe=""))

    async def stop_workspace(self, sn: str) -> dict[str, Any]:
        return await self._call("workspace", "workspace_stop", dto.WorkspaceStopReq(sn=sn), write=True)

    async def delete_workspace(self, sn: str) -> dict[str, Any]:
        return await self._call("workspace", "delete_workspace", dto.WorkspaceDeleteReq(sn=sn), write=True)

    async def workspace_inventory(self, repo_slug: str, branch: str) -> list[dict[str, Any]]:
        rows = []
        for page in range(1, 21):
            response = await self._call("workspace", "list_workspaces", slug=repo_slug, branch=branch,
                                        page=page, page_size=100)
            items = response.get("list")
            more = response.get("hasMore")
            if not isinstance(items, list) or type(more) is not bool:
                break
            rows.extend(items)
            if not more:
                return rows
        raise CnbApiError("CNB workspace inventory incomplete", retryable=True)

    async def release_workspace(self, repo_slug: str, branch: str, sn: str) -> bool:
        """Apply stop/delete only to the owned CNB receipt; true requires observed removal."""
        def match(rows):
            exact = [r for r in rows if r.get("sn") == sn]
            if len(exact) > 1 or (exact and
                                 (exact[0].get("branch") != branch or exact[0].get("slug") != repo_slug.strip("/"))):
                raise CnbApiError("CNB workspace ownership could not be confirmed")
            return exact[0] if exact else None

        row = match(await self.workspace_inventory(repo_slug, branch))
        if row is None:
            info = await self.get_build_status(repo_slug, sn)
            return info.get("status") in {"success", "failed", "error", "cancel", "canceled", "timeout"}
        if row.get("status") == "running":
            await self.stop_workspace(sn)
            return False
        pipeline_id = row.get("pipeline_id")
        if row.get("status") != "closed" or not isinstance(pipeline_id, str) or not pipeline_id:
            return False
        result = await self._call("workspace", "delete_workspace",
                                  dto.WorkspaceDeleteReq(pipelineId=pipeline_id), write=True)
        if result.get("code") != 0:
            raise CnbApiError("CNB did not acknowledge workspace deletion", retryable=True)
        return match(await self.workspace_inventory(repo_slug, branch)) is None

    async def start_build(self, repo_slug: str, *, branch="main", event="api_trigger_runnermeld",
                          title="Ephemeral compute", config_yaml="", env=None, sha=None) -> dict[str, Any]:
        body = dto.StartBuildReq(branch=branch, sha=sha, event=event, title=title, sync="false",
                                 config=config_yaml or None,
                                 env={str(k): str(v) for k, v in env.items()} if env else None)
        return await self._call("build", "start_build", self._slug(repo_slug), body, write=True)

    async def get_build_status(self, repo_slug: str, sn: str) -> dict[str, Any]:
        return await self._call("build", "get_build_status", self._slug(repo_slug), urllib.parse.quote(sn, safe=""))

    async def stop_build(self, repo_slug: str, sn: str) -> dict[str, Any]:
        return await self._call("build", "stop_build", self._slug(repo_slug), urllib.parse.quote(sn, safe=""), write=True)

    @staticmethod
    def _commit_sha(value):
        if not isinstance(value, str) or not re.fullmatch(r"[0-9a-f]{40}", value):
            raise ValueError("CNB annotation needs an exact commit")
        return value

    @staticmethod
    def _annotation_key(value):
        if not isinstance(value, str) or not re.fullmatch(r"rm-[0-9a-f]{32}-(?:command|fact)", value):
            raise ValueError("CNB annotation needs an exact mailbox key")
        return value

    async def read_mailbox(self, repo_slug: str, sha: str, key: str) -> str | None:
        sha, key = self._commit_sha(sha), self._annotation_key(key)
        out = await self._call("git", "get_commit_annotations", self._slug(repo_slug), sha)
        matches = [x.get("value") for x in out["annotations"] if x.get("key") == key]
        if len(matches) > 1 or (matches and (not isinstance(matches[0], str) or not 0 < len(matches[0]) <= 1024)):
            raise CnbApiError("Unverifiable CNB mailbox value")
        return matches[0] if matches else None

    async def write_mailbox(self, repo_slug: str, sha: str, key: str, value: str) -> None:
        sha, key = self._commit_sha(sha), self._annotation_key(key)
        if not isinstance(value, str) or not 0 < len(value) <= 1024:
            raise ValueError("Invalid CNB mailbox value")
        body = openapi.PutCommitAnnotationsForm(annotations=[openapi.PutCommitAnnotation(key=key, value=value)])
        await self._call("git", "put_commit_annotations", self._slug(repo_slug), sha, body, write=True)

    async def delete_mailbox(self, repo_slug: str, sha: str, key: str) -> None:
        sha, key = self._commit_sha(sha), self._annotation_key(key)
        await self._call("git", "delete_commit_annotation", self._slug(repo_slug), sha, key, write=True)
