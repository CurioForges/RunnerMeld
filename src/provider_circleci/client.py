"""Async HTTP client for CircleCI API v2 (`https://circleci.com/api/v2`).

Uses the shared Atelier HTTP package with `Circle-Token`
header authentication.
"""

from __future__ import annotations

import re
import asyncio
import urllib.parse
from dataclasses import dataclass
from uuid import UUID
from typing import Any

from atelier_provider_http import HttpRequestError, request_json
from urllib.error import URLError
from urllib.request import Request, build_opener
from runnermeld_provider_base.runner import NoRedirect


class CircleCiApiError(HttpRequestError):
    """Error raised when CircleCI API v2 returns a non-2xx status or network error."""


@dataclass(frozen=True)
class PipelineBinding:
    """A verified GitHub App config and checkout source, not the project's first pipeline."""

    project_slug: str
    project_id: str
    definition_id: str
    repository: str
    branch: str


def _uuid(value: Any) -> str:
    try:
        return str(UUID(value))
    except (TypeError, AttributeError, ValueError):
        raise CircleCiApiError("CircleCI did not provide a valid resource UUID") from None


def _slug(value: str, size: int) -> str:
    if (not isinstance(value, str) or len(value.split("/")) != size
            or any(not re.fullmatch(r"[A-Za-z0-9_-][A-Za-z0-9_.-]*", item)
                   for item in value.split("/"))):
        raise CircleCiApiError("Invalid CircleCI slug")
    return value


def _branch(value: str) -> str:
    if (not isinstance(value, str) or len(value) > 255 or ".." in value
            or any(not re.fullmatch(r"[A-Za-z0-9_-][A-Za-z0-9_.-]*", item)
                   or item.endswith((".", ".lock")) for item in value.split("/"))):
        raise CircleCiApiError("An explicit CircleCI host branch is required")
    return value


SUBMISSION_FIELDS = ("rm_resource_id", "rm_operation_id", "rm_source_revision", "rm_spec")


def submission_fingerprint(resource_id, operation_id, revision, spec):
    """Non-secret parameters shared by trigger receipts and exact run recovery."""
    return dict(zip(SUBMISSION_FIELDS, (resource_id, operation_id, revision, spec), strict=True))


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
        api_base: str | None = None,
    ) -> dict[str, Any]:
        url = f"{api_base or self.api_base}{path}"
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

    async def get_project(self, project_slug: str) -> dict[str, Any]:
        slug = project_slug.strip("/")
        return await self._request("GET", f"/project/{slug}")

    async def list_pipeline_definitions(self, project_id: str) -> list[dict[str, Any]]:
        pid = urllib.parse.quote(project_id.strip(), safe="")
        resp = await self._request("GET", f"/projects/{pid}/pipeline-definitions")
        items = resp.get("pipeline_definitions") or resp.get("items")
        return items if isinstance(items, list) else []

    async def resolve_host_binding(
        self, project_slug: str, *, org_slug: str, repository: str,
        definition_id: str, branch: str,
    ) -> PipelineBinding:
        project_slug, org_slug = _slug(project_slug, 3), _slug(org_slug, 2)
        repository, branch = _slug(repository, 2), _branch(branch)
        definition_id = _uuid(definition_id)
        if project_slug.rsplit("/", 1)[0] != org_slug:
            raise CircleCiApiError("CircleCI project is not in the configured organization")
        project = await self.get_project(project_slug)
        if project.get("slug") != project_slug:
            raise CircleCiApiError("CircleCI returned a different project")
        project_id = _uuid(project.get("id"))
        definitions = await self.list_pipeline_definitions(project_id)
        selected = [row for row in definitions if isinstance(row, dict) and row.get("id") == definition_id]
        if len(selected) != 1:
            raise CircleCiApiError("Configured CircleCI pipeline definition was not found uniquely")
        for key in ("config_source", "checkout_source"):
            source = selected[0].get(key)
            repo = source.get("repo") if isinstance(source, dict) else None
            if (not isinstance(repo, dict) or source.get("provider") != "github_app"
                    or repo.get("full_name") != repository):
                raise CircleCiApiError("CircleCI pipeline definition points to a different repository")
        if selected[0]["config_source"].get("file_path") != ".circleci/config.yml":
            raise CircleCiApiError("CircleCI host config path does not match the managed template")
        return PipelineBinding(project_slug, project_id, definition_id, repository, branch)

    async def trigger_bound_pipeline(
        self, binding: PipelineBinding, *, parameters: dict[str, Any],
    ) -> dict[str, Any]:
        """One POST: never discard managed parameters or retry an uncertain submission."""
        slug, branch = _slug(binding.project_slug, 3), _branch(binding.branch)
        return await self._request("POST", f"/project/{slug}/pipeline/run", body={
            "definition_id": _uuid(binding.definition_id),
            "config": {"branch": branch},
            "checkout": {"branch": branch},
            "parameters": parameters,
        })

    async def get_resource_classes(self) -> dict[str, dict[str, Any]]:
        """Cloud catalog facts (hardware/images/rate), not organization entitlement."""
        response = await self._request(
            "GET", "/catalog/resource-classes", api_base="https://circleci.com/api/v3",
        )
        rows = response.get("data")
        if not isinstance(rows, list) or not rows:
            raise CircleCiApiError("Unavailable CircleCI resource catalog")
        classes = {}
        for row in rows:
            attributes = row.get("attributes") if isinstance(row, dict) else None
            executor = attributes.get("executor") if isinstance(attributes, dict) else None
            items = attributes.get("resource_classes") if isinstance(attributes, dict) else None
            if not isinstance(executor, str) or not executor or executor in classes or not isinstance(items, dict):
                raise CircleCiApiError("Invalid CircleCI resource catalog")
            classes[executor] = items
        return classes

    async def create_usage_export(self, org_id, start, end):
        org_id = _uuid(org_id)
        result = await self._request("POST", "/usage/exports", api_base="https://circleci.com/api/v3",
                                     body={"data": {"attributes": {"from": start.isoformat(), "to": end.isoformat()},
                                                    "references": {"parent_org": {"id": org_id}}}})
        row = result.get("data")
        return _uuid(row.get("id") if isinstance(row, dict) else None)

    async def get_usage_export(self, org_id, export_id):
        result = await self._request("GET", f"/usage/exports/{_uuid(export_id)}",
                                     params={"filter[org_id]": _uuid(org_id)}, api_base="https://circleci.com/api/v3")
        row = result.get("data")
        if not isinstance(row, dict) or row.get("id") != export_id or not isinstance(row.get("attributes"), dict):
            raise CircleCiApiError("Invalid CircleCI usage export response")
        return row["attributes"]

    async def get_pipeline_values(self, pipeline_id: str) -> dict[str, Any]:
        return await self._request("GET", f"/pipeline/{_uuid(pipeline_id)}/values")

    async def get_run(self, pipeline_id: str) -> dict[str, Any]:
        result = await self._request("GET", f"/runs/{_uuid(pipeline_id)}",
                                     api_base="https://circleci.com/api/v3")
        row = result.get("data")
        if not isinstance(row, dict) or row.get("id") != pipeline_id:
            raise CircleCiApiError("Unverifiable CircleCI run")
        return row

    async def search_submitted_pipeline(self, project_id, parameters):
        fields = SUBMISSION_FIELDS
        if (set(parameters) != set(fields) or any(
                not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9_.:-]{1,160}", value)
                for value in parameters.values())):
            raise CircleCiApiError("Invalid CircleCI submission fingerprint")
        predicate = " and ".join(f'pipeline.parameters.{key} == "{parameters[key]}"' for key in fields)
        result = await self._request("POST", "/runs/search", api_base="https://circleci.com/api/v3", body={
            "scope": {"project_ids": [_uuid(project_id)]}, "filter": predicate, "page": {"limit": 2},
        })
        items = result.get("data")
        if not isinstance(items, list) or any(not isinstance(row, dict) for row in items):
            raise CircleCiApiError("Invalid CircleCI submission search")
        page = result.get("page")
        if len(items) != 1 or page not in (None, {}):
            return None  # A zero, ambiguous or possibly paginated search is not proof of absence.
        return _uuid(items[0].get("id"))

    async def list_pipeline_workflows(self, pipeline_id: str) -> list[dict[str, Any]]:
        pid = _uuid(pipeline_id)
        return await self._inventory(f"/pipeline/{pid}/workflow", "pipeline_id", pid)

    async def list_workflow_jobs(self, workflow_id: str, project_slug: str) -> list[dict[str, Any]]:
        return await self._inventory(f"/workflow/{_uuid(workflow_id)}/job", "project_slug", _slug(project_slug, 3))

    async def _inventory(self, path, binding_key, binding_value):
        rows: list[dict[str, Any]] = []
        cursor = None
        seen: set[str] = set()
        identities: set[str] = set()
        for _ in range(100):
            response = await self._request("GET", path, params={"page-token": cursor})
            items = response.get("items")
            if not isinstance(items, list):
                raise CircleCiApiError("Incomplete CircleCI workflow inventory")
            for row in items:
                if not isinstance(row, dict) or row.get(binding_key) != binding_value:
                    raise CircleCiApiError("CircleCI inventory item has a different binding")
                identity = _uuid(row.get("id"))
                if identity in identities:
                    raise CircleCiApiError("Duplicate item in CircleCI inventory")
                identities.add(identity)
                rows.append(row)
            cursor = response.get("next_page_token")  # Omitted on the live API's final page.
            if cursor is None:
                return rows
            if not isinstance(cursor, str) or not cursor or cursor in seen:
                raise CircleCiApiError("Invalid CircleCI workflow page token")
            seen.add(cursor)
        raise CircleCiApiError("CircleCI workflow inventory exceeded the pagination bound")

    async def cancel_workflow(self, workflow_id: str) -> dict[str, Any]:
        wid = urllib.parse.quote(workflow_id.strip(), safe="")
        return await self._request("POST", f"/workflow/{wid}/cancel")


    async def create_host_context(self, org_id: str, name: str) -> str:
        if not re.fullmatch(r"runnermeld-ci-[0-9a-f]{32}", name):
            raise CircleCiApiError("Invalid CircleCI host Context name")
        result = await self._request("POST", "/context", body={
            "name": name, "owner": {"id": _uuid(org_id), "type": "organization"},
        })
        if result.get("name") != name:
            raise CircleCiApiError("Unverifiable CircleCI Context creation")
        return _uuid(result.get("id"))

    async def find_host_context(self, org_id: str, name: str) -> str | None:
        if not re.fullmatch(r"runnermeld-ci-[0-9a-f]{32}", name):
            raise CircleCiApiError("Invalid CircleCI host Context name")
        result = await self._request("GET", "/contexts", api_base="https://circleci.com/api/v3",
                                     params={"filter[org_id]": _uuid(org_id), "filter[name]": name})
        rows = result.get("data")
        if not isinstance(rows, list) or len(rows) > 1 or result.get("page") not in (None, {}):
            raise CircleCiApiError("Incomplete CircleCI Context inventory")
        if not rows:
            return None
        if rows[0].get("attributes", {}).get("name") != name:
            raise CircleCiApiError("Unverifiable CircleCI Context name")
        return _uuid(rows[0].get("id"))

    async def bind_host_context(self, context_id: str, project_id: str, run_id: str, branch: str, *, org_id: str | None = None):
        """Install and read back exact project/run restrictions before accepting a secret."""
        base = f"/context/{_uuid(context_id)}/restrictions"
        desired = {
            ("project", _uuid(project_id)),
            ("expression", f'pipeline.id == "{_uuid(run_id)}" and pipeline.git.branch == "{_branch(branch)}" and not job.ssh.enabled'),
        }

        async def inventory():
            snapshot = await self._request("GET", base)
            rows = snapshot.get("items")
            if not isinstance(rows, list) or snapshot.get("next_page_token") is not None:
                raise CircleCiApiError("Incomplete CircleCI Context restrictions")
            return {(r.get("restriction_type"), r.get("restriction_value")) for r in rows}

        # CircleCI creates a default org-wide "All members" group on new Contexts.
        # It may restrict who triggers a workflow, never replace the two required policies.
        default_group = {("group", _uuid(org_id))} if org_id else set()
        saved = await inventory()
        if saved - desired - default_group:
            raise CircleCiApiError("CircleCI Context contains unexpected restrictions")
        for kind, value in sorted(desired - saved):
            try:
                await self._request("POST", base, body={"restriction_type": kind, "restriction_value": value})
            except CircleCiApiError as e:
                if e.status_code != 409:
                    raise
        verified = await inventory()
        if not desired <= verified or verified - desired - default_group:
            raise CircleCiApiError("CircleCI Context restrictions were not verified")

    async def set_host_context_secret(self, context_id: str, bootstrap: str):
        if not isinstance(bootstrap, str) or not 0 < len(bootstrap) <= 8192:
            raise CircleCiApiError("Invalid CircleCI host bootstrap length")
        try:
            await self._request("PUT", f"/context/{_uuid(context_id)}/environment-variable/RM_HOST_BOOTSTRAP",
                                body={"value": bootstrap})
        except CircleCiApiError as exc:
            # The vendor error may echo request content. Do not propagate its body.
            raise CircleCiApiError("CircleCI Context secret write failed",
                                   status_code=exc.status_code, outcome_unknown=exc.outcome_unknown) from None

    async def approve_host_job(self, workflow_id: str, approval_request_id: str):
        await self._request("POST", f"/workflow/{_uuid(workflow_id)}/approve/{_uuid(approval_request_id)}")

    async def remove_host_context(self, org_id: str, name: str, context_id: str):
        context_id = _uuid(context_id)
        found = await self.find_host_context(org_id, name)
        if found is None:
            return
        if found != context_id:
            raise CircleCiApiError("Refusing to delete a different CircleCI Context")
        try:
            await self._request("DELETE", f"/context/{context_id}")
        except CircleCiApiError as exc:
            if exc.status_code not in (403, 404):
                raise
        if await self.find_host_context(org_id, name) is not None:
            raise CircleCiApiError("CircleCI host Context still exists")


    async def get_host_log(self, job_id: str, step_name: str) -> str:
        job_id = _uuid(job_id)
        api = "https://circleci.com/api/v3"
        row = await self._request("GET", f"/jobs/{job_id}", api_base=api)
        data = row.get("data", {})
        if data.get("id") != job_id:
            raise CircleCiApiError("Unverifiable CircleCI host job")
        executions = data.get("attributes", {}).get("parallel_executions")
        if not executions:
            return ""
        if len(executions) != 1:
            raise CircleCiApiError("Expected one CircleCI host execution")
        steps = [x for x in executions[0].get("steps", []) if x.get("name") == step_name and x.get("type") == "run"]
        if not steps:
            return ""
        if len(steps) != 1 or type(steps[0].get("num")) is not int:
            raise CircleCiApiError("Unverifiable CircleCI host step")
        query = urllib.parse.urlencode({"filter[step_num]": steps[0]["num"], "filter[execution]": 0})
        req = Request(f"{api}/jobs/{job_id}/stdout?{query}", headers={"Authorization": "Bearer " + self.api_token})
        def fetch():
            try:
                with build_opener(NoRedirect()).open(req, timeout=self.timeout) as stream:
                    payload = stream.read(131073)
            except (OSError, URLError):
                raise CircleCiApiError("CircleCI host stdout unavailable") from None
            if len(payload) > 131072:
                raise CircleCiApiError("CircleCI host stdout exceeded the bounded transfer")
            return payload.decode("utf-8", errors="replace")
        return await asyncio.to_thread(fetch)
