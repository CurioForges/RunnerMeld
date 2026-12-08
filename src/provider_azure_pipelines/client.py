"""Python adapter for the official Microsoft Azure DevOps Node SDK."""

from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
import re
import subprocess
from typing import Any

from atelier_provider_http import HttpRequestError


_SHA = re.compile(r"[0-9a-f]{40}")
_REPO = re.compile(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+")


class AzurePipelinesApiError(HttpRequestError):
    """A sanitized SDK failure with the original write-outcome semantics."""


_WRITE_OPERATIONS = {"runPipeline", "cancelBuild", "writeProperty"}
_BRIDGE = Path(__file__).with_name("sdk_bridge.cjs")


def _branch_ref(value):
    if not isinstance(value, str) or not value.startswith("refs/heads/"):
        return False
    # Git ref syntax, not a naming convention such as main/master.
    return (not value.endswith(".") and ".." not in value and "@{" not in value
            and not re.search(r"[\x00-\x20\x7f~^:?*\[\\]", value)
            and all(part and not part.startswith(".") and not part.endswith(".lock")
                    for part in value.split("/")))


def _positive_id(value: int | str) -> int:
    if type(value) not in (int, str) or not re.fullmatch(r"[1-9][0-9]{0,9}", str(value)):
        raise ValueError("invalid Azure identifier")
    number = int(value)
    if number >= 2**31:
        raise ValueError("invalid Azure identifier")
    return number


async def _github_head(repo: str, timeout: float) -> tuple[str, str]:
    env = {**os.environ, "GIT_TERMINAL_PROMPT": "0", "GCM_INTERACTIVE": "Never"}
    try:
        proc = await asyncio.create_subprocess_exec(
            "git", "ls-remote", "--symref", "--exit-code", f"https://github.com/{repo}.git", "HEAD",
            env=env, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        )
        try:
            output, _ = await asyncio.wait_for(proc.communicate(), timeout)
        except (TimeoutError, asyncio.CancelledError):
            if proc.returncode is None:
                proc.kill()
            await proc.wait()
            raise
        lines = output.decode("utf-8").splitlines()
        if proc.returncode != 0 or len(lines) != 2:
            raise ValueError
        branch = re.fullmatch(r"ref: (refs/heads/[^\t]+)\tHEAD", lines[0])
        commit = re.fullmatch(r"([0-9a-f]{40})\tHEAD", lines[1])
        if not branch or not commit:
            raise ValueError
        return branch[1], commit[1]
    except (OSError, TimeoutError, ValueError):
        raise AzurePipelinesApiError("Cannot read HEAD of the bound GitHub repository") from None


class AzurePipelinesClient:
    """Keeps the provider's async API while all Azure I/O runs in the official SDK."""

    def __init__(self, api_base: str, organization: str, api_token: str, timeout: float = 20.0) -> None:
        self.api_base = api_base.rstrip("/")
        self.organization = organization.strip("/")
        self.api_token = api_token
        self.timeout = timeout
        self._mode = "pat"

    async def _call(self, operation: str, **args):
        if (self.api_base != "https://dev.azure.com"
                or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9-]{0,49}", self.organization)
                or not self.api_token or any(c.isspace() for c in self.api_token)):
            raise AzurePipelinesApiError("invalid Azure DevOps SDK connection configuration")
        request = json.dumps({"organization": self.organization, "auth": self._mode, "token": self.api_token,
                              "timeoutMs": round(self.timeout * 1000), "operation": operation, "args": args})
        write = operation in _WRITE_OPERATIONS
        try:
            process = await asyncio.create_subprocess_exec(
                os.environ.get("RUNNERMELD_AZURE_NODE", "node"), str(_BRIDGE),
                stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.DEVNULL,
                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
            )
        except OSError:
            raise AzurePipelinesApiError("Azure DevOps SDK runtime is unavailable") from None
        try:
            response, _ = await asyncio.wait_for(process.communicate(request.encode()), self.timeout + 5)
        except (TimeoutError, asyncio.CancelledError) as error:
            if process.returncode is None:
                try:
                    process.kill()
                except ProcessLookupError:
                    pass
            await process.wait()
            if isinstance(error, asyncio.CancelledError):
                raise
            raise AzurePipelinesApiError("Azure DevOps SDK timed out", outcome_unknown=write) from None
        try:
            result = json.loads(response)
            if process.returncode or not isinstance(result, dict) or type(result.get("ok")) is not bool:
                raise ValueError
        except (UnicodeError, ValueError):
            raise AzurePipelinesApiError("Azure DevOps SDK did not return a response", outcome_unknown=write) from None
        if not result["ok"]:
            status = result.get("status")
            status = status if type(status) is int else None
            name = "Azure DevOps SDK runtime is unavailable" if result.get("unavailable") else (
                f"Azure DevOps SDK returned HTTP {status}" if status else "Azure DevOps SDK call failed")
            raise AzurePipelinesApiError(
                name, status_code=status,
                outcome_unknown=write and not result.get("unavailable") and
                (status is None or status >= 500 or status in (408, 409)),
            )
        return result.get("value")

    async def organization_hosted_license(self) -> dict[str, Any]:
        return await self._call("organizationHostedLicense")

    async def hosted_pool_occupancy(self, project: str) -> dict[str, Any]:
        return await self._call("hostedPoolOccupancy", project=project)

    async def list_pipelines(self, project: str) -> list[dict[str, Any]]:
        return await self._call("listPipelines", project=project)

    async def pipeline_source(self, project: str, pipeline_id: int | str) -> tuple[str, str, int]:
        source = await self._call("pipelineSource", project=project, pipelineId=_positive_id(pipeline_id))
        if not isinstance(source, dict) or type(source.get("pipelineVersion")) is not int:
            raise AzurePipelinesApiError("Azure pipeline source is unavailable")
        branch, commit = source.get("branch"), source.get("commit")
        if "githubRepository" in source:
            repo = source["githubRepository"]
            if not isinstance(repo, str) or not _REPO.fullmatch(repo) or any(
                part in {".", ".."} for part in repo.split("/")
            ):
                raise AzurePipelinesApiError("Invalid bound GitHub repository")
            # Use the bound Git repository's own HEAD, not the pipeline's
            # potentially stale manual-build branch setting. Never pass its Azure PAT.
            branch, commit = await _github_head(repo, self.timeout)
        if (not _branch_ref(branch)
                or not isinstance(commit, str) or not _SHA.fullmatch(commit)):
            raise AzurePipelinesApiError("Azure pipeline source branch or revision is unavailable")
        return branch, commit, _positive_id(source["pipelineVersion"])

    async def preview_standard_host(self, project, pipeline_id, *, branch, revision, pipeline_version,
                                    template_parameters):
        result = await self._call(
            "previewStandardHost", project=project, pipelineId=_positive_id(pipeline_id),
            pipelineVersion=_positive_id(pipeline_version), body={
                "previewRun": True,
                "resources": {"repositories": {"self": {"refName": branch, "version": revision}}},
                "templateParameters": template_parameters,
            },
        )
        if result is not True:
            raise AzurePipelinesApiError("Pipeline preview did not select one standard Azure Pipelines host")

    async def run_pipeline(
        self,
        project: str,
        pipeline_id: int | str,
        *,
        branch: str | None = None,
        template_parameters: dict[str, Any] | None = None,
        variables: dict[str, dict[str, Any]] | None = None,
        revision: str | None = None,
        pipeline_version: int | None = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {}
        if branch is not None:
            ref_name = branch if branch.startswith("refs/") else f"refs/heads/{branch}"
            if not _branch_ref(ref_name):
                raise ValueError("invalid Azure pipeline branch")
            body["resources"] = {"repositories": {"self": {"refName": ref_name}}}
        if revision is not None:
            if branch is None or not _SHA.fullmatch(revision):
                raise ValueError("expected a pinned Azure pipeline commit and branch")
            body["resources"]["repositories"]["self"]["version"] = revision
        if template_parameters:
            body["templateParameters"] = template_parameters
        if variables:
            body["variables"] = variables
        return await self._call("runPipeline", project=project, pipelineId=_positive_id(pipeline_id), body=body,
                                pipelineVersion=_positive_id(pipeline_version) if pipeline_version else None)

    async def get_run(self, project: str, pipeline_id: int | str, run_id: int | str) -> dict[str, Any]:
        return await self._call("getRun", project=project, pipelineId=_positive_id(pipeline_id),
                                runId=_positive_id(run_id))

    async def find_accepted_build(self, project: str, pipeline_id: int | str, *, branch: str,
                                  revision: str, resource_id: str, operation_id: str,
                                  target_digest: str, from_time: str, until: str) -> int | None:
        value = await self._call("findAcceptedBuild", project=project, pipelineId=_positive_id(pipeline_id),
                                 branch=branch, revision=revision, resourceId=resource_id, operationId=operation_id,
                                 targetDigest=target_digest, **{"from": from_time, "until": until})
        if value is None:
            return None
        if type(value) is not int or not 0 < value < 2**31:
            raise AzurePipelinesApiError("invalid recovered Azure Build identity")
        return value


    async def get_build(self, project: str, build_id: int | str) -> dict[str, Any]:
        return await self._call("getBuild", project=project, buildId=_positive_id(build_id))

    async def build_has_jobs(self, project: str, build_id: int) -> bool:
        records = await self._call("getTimeline", project=project, buildId=_positive_id(build_id))
        if not isinstance(records, list) or any(
                not isinstance(row, dict) or not isinstance(row.get("type"), str) for row in records):
            raise AzurePipelinesApiError("invalid Azure Build timeline")
        return any(row["type"].lower() == "job" for row in records)

    async def cancel_build(self, project: str, build_id: int | str) -> dict[str, Any]:
        return await self._call("cancelBuild", project=project, buildId=_positive_id(build_id))

    @staticmethod
    def _control_property(lane: str) -> str:
        if lane not in {"command", "fact"}:
            raise ValueError("unknown hosted control lane")
        return f"runnermeld-host-v1-{lane}"

    async def read_host_mailbox(self, project: str, build_id: int) -> dict[str, Any]:
        value = await self._call("readMailbox", project=project, buildId=_positive_id(build_id))
        if (not isinstance(value, dict) or not isinstance(value.get("build"), dict)
                or any(lane not in value or (value[lane] is not None and
                       (type(value[lane]) is not str or len(value[lane]) > 1024))
                       for lane in ("command", "fact"))):
            raise AzurePipelinesApiError("invalid Azure hosted mailbox")
        return value

    async def get_control_property(self, project: str, build_id: int, lane: str) -> str | None:
        value = await self._call("readProperty", project=project, buildId=_positive_id(build_id),
                                 key=self._control_property(lane))
        if value is not None and (type(value) is not str or len(value) > 1024):
            raise AzurePipelinesApiError("invalid Azure hosted control property")
        return value

    async def put_host_command(self, project: str, build_id: int, signed_command: str) -> None:
        await self._put_control_property(project, build_id, "command", signed_command)

    async def _put_control_property(self, project: str, build_id: int, lane: str, wire: str) -> None:
        if type(wire) is not str or not wire or len(wire) > 1024:
            raise ValueError("invalid Azure hosted control message size")
        await self._call("writeProperty", project=project, buildId=_positive_id(build_id),
                         key=self._control_property(lane), wire=wire)


async def read_organization_hosted_license(organization: str, pat: str) -> dict[str, Any]:
    return await AzurePipelinesClient("https://dev.azure.com", organization, pat).organization_hosted_license()


class AzureJobClient(AzurePipelinesClient):
    """Job bearer access to the current Build; only the fact lane can be written."""

    def __init__(self, collection: str, project: str, build_id: int, job_token: str):
        match = re.fullmatch(r"https://dev\.azure\.com/([a-zA-Z0-9-]+)/?", collection)
        if (match is None or not re.fullmatch(
                r"[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}", project)
                or not job_token or job_token.startswith("$(")
                or any(ch.isspace() for ch in job_token)):
            raise ValueError("invalid Azure job scope")
        super().__init__("https://dev.azure.com", match[1], job_token, timeout=10)
        self._mode = "bearer"
        self.project, self.build_id = project, _positive_id(build_id)

    async def read_command(self) -> str | None:
        return await self.get_control_property(self.project, self.build_id, "command")

    async def write_fact(self, wire: str) -> None:
        await self._put_control_property(self.project, self.build_id, "fact", wire)
