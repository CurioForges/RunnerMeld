"""Azure Run identity and once-only queue request on the existing resource row."""

from __future__ import annotations

from dataclasses import dataclass
from hashlib import sha256
import json
import re

from runnermeld_provider_base.lifecycle import VERSION, AdapterUnavailable, IdentityConflict

from .client import AzurePipelinesApiError


def azure_id(value):
    # Azure Run/Build IDs are positive int32 values; bool is not an ID.
    return value if type(value) is int and 0 < value < 2**31 else None


@dataclass(frozen=True)
class RunTarget:
    organization: str
    project: str
    pipeline_id: int
    branch: str
    revision: str
    vm_image: str

    def __post_init__(self):
        if (not azure_id(self.pipeline_id)
                or not all(isinstance(x, str) and x and x == x.strip()
                           for x in (self.organization, self.project, self.branch, self.vm_image))
                or not self.branch.startswith("refs/heads/")
                or not isinstance(self.revision, str)
                or not re.fullmatch(r"[0-9a-f]{40}", self.revision)):
            raise ValueError("invalid Azure run target")

    def key(self):
        return [self.organization, self.project, self.pipeline_id,
                self.branch, self.revision, self.vm_image]


@dataclass(frozen=True)
class RunEvidence:
    run_id: int
    state: str | None


class RunProvisioner:
    """Called under the public per-resource lock, after the shared start intent.

    No queue retry there or here: a durable attempt with no conclusively bound
    ID can only be observed. This row is not another lifecycle state machine.
    """

    def __init__(self, store, client, target: RunTarget):
        self.store, self.client, self.target = store, client, target
        if client.api_base.rstrip("/") != "https://dev.azure.com" or client.organization != target.organization:
            raise ValueError("Azure client does not match the target")

    def _identity(self, resource, operation_id):
        runtime = resource.get("runner_runtime", {})
        prior_start = runtime.get("operations", {}).get("start", {})
        if (type(resource.get("runner_contract")) is not int or resource["runner_contract"] != VERSION
                or prior_start.get("id") != operation_id
                or not isinstance(operation_id, str) or not operation_id
                or not isinstance(resource.get("resource_id"), str) or not resource["resource_id"]):
            raise IdentityConflict()
        values = [self.target.key(), resource["resource_id"], operation_id]
        marker = "rm-" + sha256(json.dumps(values, separators=(",", ":")).encode()).hexdigest()
        return runtime, marker

    def _attempt(self, resource, operation_id):
        _, marker = self._identity(resource, operation_id)
        prior = resource.get("azure_run")
        if (not isinstance(prior, dict) or prior.get("operation_id") != operation_id
                or prior.get("marker") != marker or prior.get("target") != self.target.key()):
            raise IdentityConflict()
        if "candidate_id" in prior and azure_id(prior["candidate_id"]) is None:
            raise IdentityConflict()
        if prior.get("rejected") is True and "candidate_id" in prior:
            raise IdentityConflict()
        return prior

    def submission_rejected(self, resource, operation_id):
        return self._attempt(resource, operation_id).get("rejected") is True

    async def submit(self, resource, operation_id):
        runtime, marker = self._identity(resource, operation_id)
        if runtime.get("phase") != "registering" or {"stop", "release"} & runtime["operations"].keys():
            raise IdentityConflict()
        if "azure_run" in resource:
            return await self.observe(resource, operation_id)

        pending = {"operation_id": operation_id, "marker": marker, "target": self.target.key()}
        resource["azure_run"] = pending
        await self.store.save_resource(resource)
        try:
            receipt = await self.client.run_pipeline(
                self.target.project, self.target.pipeline_id, branch=self.target.branch,
                revision=self.target.revision, template_parameters={
                    "vmImage": self.target.vm_image, "rmInstanceName": marker,
                },
            )
        except AzurePipelinesApiError as exc:
            # Only explicit admission rejections are conclusive. A transport
            # failure, throttling or server failure can hide a committed run.
            if not exc.outcome_unknown and exc.status_code in {400, 401, 403, 422}:
                pending["rejected"] = True
                await self.store.save_resource(resource)
            return None
        candidate_id = azure_id(receipt.get("id"))
        if candidate_id is not None:
            pending["candidate_id"] = candidate_id
            await self.store.save_resource(resource)
        return await self.observe(resource, operation_id)

    def _matches(self, run, marker, expected_id=None):
        params = run.get("templateParameters")
        pipeline = run.get("pipeline")
        resources = run.get("resources")
        repositories = resources.get("repositories") if isinstance(resources, dict) else None
        source = repositories.get("self") if isinstance(repositories, dict) else None
        rid = azure_id(run.get("id"))
        return (rid is not None and (expected_id is None or rid == expected_id)
                and isinstance(pipeline, dict) and azure_id(pipeline.get("id")) == self.target.pipeline_id
                and isinstance(params, dict) and params.get("rmInstanceName") == marker
                and params.get("vmImage") == self.target.vm_image
                and isinstance(source, dict) and source.get("refName") == self.target.branch
                and source.get("version") == self.target.revision)

    async def observe(self, resource, operation_id):
        if "azure_run" not in resource:
            self._identity(resource, operation_id)
            return None
        attempt = self._attempt(resource, operation_id)
        if attempt.get("rejected") is True:
            return None
        marker = attempt["marker"]
        try:
            candidate_id = attempt.get("candidate_id")
            if candidate_id is None:
                rows = await self.client.list_runs(self.target.project, self.target.pipeline_id)
                candidates = [
                    row for row in rows if isinstance(row.get("templateParameters"), dict)
                    and row["templateParameters"].get("rmInstanceName") == marker
                ]
                if len(candidates) != 1:
                    return None
                # List does not include self repository resources on the real
                # service; only the exact Get may authenticate branch + SHA.
                candidate_id = azure_id(candidates[0].get("id"))
                pipeline = candidates[0].get("pipeline")
                if candidate_id is None or not isinstance(pipeline, dict) or (
                        azure_id(pipeline.get("id")) != self.target.pipeline_id):
                    return None
            confirmed = await self.client.get_run(self.target.project, self.target.pipeline_id, candidate_id)
        except AzurePipelinesApiError as exc:
            raise AdapterUnavailable() from exc
        if not self._matches(confirmed, marker, expected_id=candidate_id):
            # Never replace a candidate response with a different job.
            return None
        if attempt.get("candidate_id") is None:
            attempt["candidate_id"] = candidate_id
            await self.store.save_resource(resource)
        state = confirmed.get("state")
        return RunEvidence(candidate_id, state if isinstance(state, str) else None)

    async def compute_ended(self, evidence: RunEvidence):
        # Consult the Build + Job, not the cancellation receipt. A terminal
        # Azure job says nothing about how the native Runner exited earlier.
        if str(evidence.state).lower() != "completed":
            return False
        try:
            build = await self.client.get_build(self.target.project, evidence.run_id)
            definition = build.get("definition")
            if (azure_id(build.get("id")) != evidence.run_id
                    or not isinstance(definition, dict)
                    or azure_id(definition.get("id")) != self.target.pipeline_id
                    or str(build.get("status")).lower() != "completed"
                    or str(build.get("result")).lower() not in
                    {"succeeded", "partiallysucceeded", "failed", "canceled", "cancelled"}):
                return False
            records = await self.client.get_build_timeline(self.target.project, evidence.run_id)
        except AzurePipelinesApiError as exc:
            raise AdapterUnavailable() from exc
        jobs = [row for row in records if str(row.get("type")).lower() == "job"]
        if not jobs and str(build.get("result")).lower() in {"failed", "canceled", "cancelled"}:
            # Observed on a canceled Build: startTime can be populated even
            # when the terminal Timeline contains no host Job. This releases
            # Azure compute only, not Runner exit or identity cleanup.
            return True
        # A hosted run with jobs must match the single-Job contract.
        return (len(jobs) == 1 and str(jobs[0].get("state")).lower() == "completed"
                and str(jobs[0].get("result")).lower() in
                {"succeeded", "succeededwithissues", "failed", "canceled", "cancelled", "skipped", "abandoned"})
