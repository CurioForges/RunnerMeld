"""CircleCI native Context transport for the shared ephemeral Runner lifecycle."""
from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from http.client import HTTPException
from math import ceil
import re

from runnermeld_provider_base.host_control import read
from runnermeld_provider_base.lifecycle import (
    IDENTITY_ABSENT, AdapterUnavailable, IdentityConflict, RegistrationFact, RunnerFact,
)
from runnermeld_provider_base.runner import gitea_owned_runner, gitea_runner

from .client import CircleCiApiError, _uuid, submission_fingerprint
from .native_host import FACT_PREFIX, encode_grant, ownership_label
from .quota import iso_time
from .session import HostIdentity, derive_key, open_bootstrap, seal_bootstrap
from .shapes import job_name

BOOTSTRAP_STAGING = "00000000-0000-0000-0000-000000000000"
WORKFLOW = "runnermeld-hosted"
GATE = "allow-runner"
STEP = "Run native ephemeral Runner"
COLOR = re.compile(r"\x1b\[[0-9;]*m")
TERMINAL_WORKFLOW = {"success", "failed", "error", "canceled", "unauthorized", "not_run"}


class CircleCiAdapter:
    def __init__(self, domain, client, registration_binding):
        self.domain, self.client, self.registration_binding = domain, client, registration_binding

    def open_resource(self, config, row):
        return CircleCiResource(self, self.client(config), config, row)

    async def release_compute(self, config, row, _operation):
        try:
            return await self.open_resource(config, row).release()
        except IdentityConflict:
            raise AdapterUnavailable() from None

    async def lookup_runner(self, target, admin, identity):
        return await self._gitea(gitea_runner, target, admin, identity, "GET")

    async def delete_runner(self, target, admin, identity):
        await self._gitea(gitea_runner, target, admin, identity, "DELETE")

    async def recover_identity(self, _config, row, target, admin):
        receipt = row.get("circleci_run") or {}
        if receipt.get("registration_sent") is not True:
            return IDENTITY_ABSENT
        found = await self._gitea(gitea_owned_runner, target, admin, ownership_label(row["resource_id"]))
        return IDENTITY_ABSENT if found is None else found

    @staticmethod
    async def _gitea(method, *args):
        try:
            return await asyncio.to_thread(method, *args)
        except ValueError:
            raise IdentityConflict() from None
        except (OSError, HTTPException, KeyError, TypeError):
            raise AdapterUnavailable() from None


class CircleCiResource:
    def __init__(self, adapter, client, config, row):
        self.adapter, self.client, self.config, self.row = adapter, client, config, row
        self.store = adapter.domain.store
        self.runtime = row["runner_runtime"]
        self.resource = row["resource_id"]
        self.operation = self.runtime["operations"].get("start", {}).get("id")

    def receipt(self):
        receipt = self.row.get("circleci_run")
        if receipt and receipt["parameters"]["rm_operation_id"] != self.operation:
            raise IdentityConflict()
        return receipt

    async def get(self, method, *args, **kwargs):
        try:
            return await method(*args, **kwargs)
        except CircleCiApiError:
            raise AdapterUnavailable() from None

    async def inventory(self, receipt):
        run_id = receipt["pipeline"]
        run, values = await asyncio.gather(
            self.get(self.client.get_run, run_id), self.get(self.client.get_pipeline_values, run_id))
        refs = run.get("references", {})
        if (refs.get("project", {}).get("id") != receipt["project"]
                or refs.get("pipeline", {}).get("id") != receipt["definition"]
                or values.get("pipeline.definition.id") != receipt["definition"]
                or values.get("pipeline.project.slug") != receipt["slug"]):
            raise IdentityConflict()
        exact = (values.get("pipeline.git.branch") == receipt["branch"]
                 and values.get("pipeline.git.revision") == receipt["revision"]
                 and values.get("pipeline.config.sha") == receipt["revision"]
                 and values.get("pipeline.config.file_path") == ".circleci/config.yml")
        workflows = await self.get(self.client.list_pipeline_workflows, run_id)
        ended = (run.get("attributes", {}).get("phase") == "ended"
                 and all(w.get("status") in TERMINAL_WORKFLOW for w in workflows))
        return workflows, ended, exact

    def registration_unsent(self):
        # A vendor submit always follows the durable transfer to circleci_run.
        return "circleci_reservation" in self.row and "circleci_run" not in self.row

    async def register(self, target, token, operation_id):
        if operation_id != self.operation or self.receipt() is not None:
            raise IdentityConflict()
        hold = self.row.get("circleci_reservation")
        if not hold:
            raise IdentityConflict("circleci_allocation_not_reserved")
        spec_id = self.row["spec_id"]
        revision = self.config["host_revision"]
        if not re.fullmatch(r"[0-9a-f]{40}", revision) or not re.fullmatch(r"[A-Za-z0-9_.:-]{1,160}", operation_id):
            raise IdentityConflict()
        name = "runnermeld-ci-" + self.resource.removeprefix("cci-")
        params = submission_fingerprint(self.resource, operation_id, revision, spec_id)
        staging = HostIdentity(BOOTSTRAP_STAGING, BOOTSTRAP_STAGING, 1, revision, self.resource, operation_id)
        try:
            encrypted = seal_bootstrap(self.config["api_token"], staging, target, token)
        except ValueError:
            raise IdentityConflict("invalid_circleci_bootstrap") from None
        binding = await self.adapter.registration_binding(self.config, hold["org"])
        receipt = {**hold, "project": binding.project_id, "slug": binding.project_slug,
                   "definition": binding.definition_id, "branch": binding.branch, "revision": revision,
                   "parameters": params, "context_name": name, "transport": "native_context",
                   "submission": "pending", "bootstrap_staging": encrypted}
        # Transfer the debit in the same row write as the submission intent.
        self.row["circleci_run"] = receipt
        del self.row["circleci_reservation"]
        await self.store.save_resource(self.row)
        try:
            response = await self.client.trigger_bound_pipeline(binding, parameters={**params, "rm_host_context": name})
            pid = _uuid(response.get("id"))
        except CircleCiApiError as e:
            if not e.outcome_unknown and e.status_code in {400, 401, 403, 404, 422, 429}:
                receipt.update(submission="rejected")
                receipt.pop("bootstrap_staging", None)
                await self.store.save_resource(self.row)
                raise IdentityConflict("circleci_submission_rejected") from None
            raise AdapterUnavailable() from None
        receipt.update(submission="accepted", pipeline=pid)
        await self.store.save_resource(self.row)

    async def held_or_host(self, receipt):
        workflows, ended, exact = await self.inventory(receipt)
        if not exact or len(workflows) > 1:
            raise IdentityConflict()
        if not workflows:
            return None, None, None, ended
        row = workflows[0]
        if row.get("name") != WORKFLOW or receipt.get("workflow", row["id"]) != row["id"]:
            raise IdentityConflict()
        jobs = await self.get(self.client.list_workflow_jobs, row["id"], receipt["slug"])
        gates = [x for x in jobs if x.get("name") == GATE and x.get("type") == "approval"]
        hosts = [x for x in jobs if x.get("name") == job_name(self.row["spec_id"]) and x.get("type") == "build"]
        if len(gates) > 1 or len(hosts) > 1 or len(gates) + len(hosts) != len(jobs):
            raise IdentityConflict()
        return row, (gates or [None])[0], (hosts or [None])[0], ended

    def binding(self, receipt, workflow):
        return HostIdentity(receipt["pipeline"], workflow, 1, receipt["revision"], self.resource, self.operation)

    async def recover_submission(self, receipt):
        if receipt["submission"] == "pending":
            found = await self.get(self.client.search_submitted_pipeline, receipt["project"], receipt["parameters"])
            if found:
                receipt.update(submission="accepted", pipeline=found)
                await self.store.save_resource(self.row)
        return receipt["submission"] == "accepted"

    async def prepare_gated_launch(self, target, operation):
        if target != self.runtime["target"] or operation != self.operation:
            raise IdentityConflict()
        receipt = self.receipt()
        if not receipt or receipt["submission"] == "rejected":
            raise IdentityConflict()
        try:
            if not await self.recover_submission(receipt):
                return False
            workflow, gate, host, ended = await self.held_or_host(receipt)
        except AdapterUnavailable:
            return False
        if ended or (gate and gate.get("status") not in ("queued", "on_hold", "blocked")):
            raise IdentityConflict("circleci_host_gate_not_waiting")
        if not self.gate_unapproved(receipt, workflow, gate, host):
            return False
        receipt.update(workflow=workflow["id"], approval=_uuid(gate.get("approval_request_id") or gate["id"]))
        await self.store.save_resource(self.row)
        return True

    async def observe_registration(self, target, operation):
        receipt = self.receipt()
        return RegistrationFact(bool(receipt and receipt.get("submission") == "accepted"))

    @staticmethod
    def gate_unapproved(receipt, workflow, gate, host):
        # A stored Context secret does not authorize a VM. Require the bound
        # native approval to remain held, with no indication of execution.
        return (workflow and workflow.get("status") == "on_hold"
                and gate and gate.get("status") == "on_hold" and not gate.get("approved_by")
                and receipt.get("approval", gate.get("approval_request_id") or gate.get("id"))
                    == (gate.get("approval_request_id") or gate.get("id"))
                and not receipt.get("approval_acknowledged")
                and (not host or (host.get("status") in {"blocked", "not_run", "on_hold"}
                                  and host.get("started_at") is None)))

    async def cancel_if_unstarted(self, receipt, workflow, gate, host):
        if self.gate_unapproved(receipt, workflow, gate, host):
            await self.get(self.client.cancel_workflow, workflow["id"])

    async def approve(self, receipt, workflow, gate):
        if (self.runtime["phase"] != "start_authorized"
                or {"stop", "release"} & self.runtime["operations"].keys()
                or receipt.get("approval_acknowledged")
                or not workflow or not gate or gate.get("status") != "on_hold"
                or receipt.get("workflow") != workflow["id"]
                or receipt.get("approval") != (gate.get("approval_request_id") or gate.get("id"))):
            return
        org, name = receipt["org"], receipt["context_name"]
        ctx = await self.get(self.client.find_host_context, org, name)
        if ctx is None:
            # Once approval may have been accepted, do not recreate a consumed secret.
            if receipt.get("registration_sent"):
                raise AdapterUnavailable()
            ctx = await self.get(self.client.create_host_context, org, name)
        if receipt.get("context_id", ctx) != ctx:
            raise IdentityConflict()
        receipt["context_id"] = ctx
        await self.store.save_resource(self.row)
        await self.get(self.client.bind_host_context, ctx, receipt["project"], receipt["pipeline"], receipt["branch"], org_id=org)
        if not receipt.get("registration_sent"):
            staging = self.binding({**receipt, "pipeline": BOOTSTRAP_STAGING}, BOOTSTRAP_STAGING)
            target, token = open_bootstrap(self.config["api_token"], staging, receipt["bootstrap_staging"])
            if target != self.runtime["target"]:
                raise IdentityConflict()
            identity = self.binding(receipt, workflow["id"])
            key = derive_key(self.config["api_token"], identity, b"control")
            grant = encode_grant(identity, key, target, token)
            await self.get(self.client.set_host_context_secret, ctx, grant)
            receipt["registration_sent"] = True
            receipt.pop("bootstrap_staging", None)
            await self.store.save_resource(self.row)
        # Durable before the call: its response can be lost after vendor acceptance.
        if not receipt.get("approval_requested_at"):
            receipt["approval_requested_at"] = datetime.now(timezone.utc).isoformat()
            await self.store.save_resource(self.row)
        await self.get(self.client.approve_host_job, workflow["id"], receipt["approval"])
        receipt["approval_acknowledged"] = True
        await self.store.save_resource(self.row)

    async def launch(self, _spec, operation_id):
        if operation_id != self.operation:
            raise IdentityConflict()
        try:
            receipt = self.receipt()
            workflow, gate, host, ended = await self.held_or_host(receipt)
            if not ended and self.gate_unapproved(receipt, workflow, gate, host):
                await self.approve(receipt, workflow, gate)
        except (IdentityConflict, ValueError, KeyError, TypeError):
            raise AdapterUnavailable() from None

    async def observe_facts(self, receipt, workflow, host):
        identity = self.binding(receipt, workflow["id"])
        key = derive_key(self.config["api_token"], identity, b"control")
        body = await self.get(self.client.get_host_log, host["id"], STEP)
        facts = {}
        for line in body.splitlines():
            # Native stdout can coalesce terminal markers and the signed frame.
            # Accept only the exact authenticated suffix from the bound job step.
            _, marker, wire = COLOR.sub("", line).partition(FACT_PREFIX)
            if not marker:
                continue
            try:
                seq, phase, rid = read(wire, key, **identity.scope(), lane="fact")
            except ValueError:
                continue
            if (seq, phase) not in {(1, "registered"), (2, "running"), (3, "exited")}:
                raise IdentityConflict()
            if seq in facts and facts[seq] != rid:
                raise IdentityConflict()
            facts[seq] = rid
        if 1 not in facts:
            return RunnerFact("unknown")
        rid = facts[1]
        if self.runtime.get("gitea_runner_id", rid) != rid:
            raise IdentityConflict()
        self.runtime["gitea_runner_id"] = rid
        if receipt.get("context_id") and not receipt.get("context_removed"):
            try:
                await self.remove_context(receipt)
            except AdapterUnavailable:
                pass  # Release retries cleanup; preserve the observed Runner identity.
        return RunnerFact("exited" if 3 in facts else "running" if 2 in facts else "unknown",
                          launched=2 in facts or 3 in facts)

    async def inspect(self):
        try:
            receipt = self.receipt()
            if not receipt or not await self.recover_submission(receipt):
                return RunnerFact("unknown")
            workflow, gate, host, ended = await self.held_or_host(receipt)
            if ended:
                if host and receipt.get("registration_sent") and not self.runtime.get("launch_confirmed"):
                    try:
                        fact = await self.observe_facts(receipt, workflow, host)
                        return RunnerFact("exited", launched=fact.launched)
                    except AdapterUnavailable:
                        pass  # A terminal workflow alone proves exit, not launch.
                return RunnerFact("exited" if receipt.get("registration_sent") else "never_started")
            if self.gate_unapproved(receipt, workflow, gate, host):
                operations = self.runtime["operations"]
                if "release" in operations and "stop" not in operations:
                    # A release-only caller can arrive before the common
                    # lifecycle has saved this operation.
                    await self.store.save_resource(self.row)
                    await self.cancel_if_unstarted(receipt, workflow, gate, host)
                else:
                    await self.approve(receipt, workflow, gate)
                return RunnerFact("unknown")
            if host and workflow and receipt.get("registration_sent"):
                return await self.observe_facts(receipt, workflow, host)
        except (AdapterUnavailable, IdentityConflict, ValueError, KeyError, TypeError):
            pass
        return RunnerFact("unknown")

    async def fence_launch(self):
        return False  # A cloud cancellation acknowledgement is not a native stop witness.

    async def request_stop(self, mode, _operation_id):
        receipt = self.receipt()
        if not receipt or not await self.recover_submission(receipt):
            return
        workflow, gate, host, ended = await self.held_or_host(receipt)
        # After approval there is no graceful out-of-band stop. Let the native
        # one-shot finish; only an explicit hard limit may force it.
        if not ended and workflow:
            if mode == "hard_limit":
                await self.get(self.client.cancel_workflow, workflow["id"])
            else:
                await self.cancel_if_unstarted(receipt, workflow, gate, host)

    async def identity(self, target):
        if target != self.runtime.get("target"):
            raise IdentityConflict()
        rid = self.runtime.get("gitea_runner_id")
        receipt = self.receipt()
        if rid is None and receipt and receipt.get("registration_sent") and self.row["state"] == "released":
            try:
                workflow, _, host, ended = await self.held_or_host(receipt)
                if ended and host:
                    await self.observe_facts(receipt, workflow, host)
                    rid = self.runtime.get("gitea_runner_id")
            except AdapterUnavailable:
                pass  # Exact Gitea ownership lookup is still available.
        return rid

    async def remove_context(self, receipt):
        if receipt.get("context_id") and not receipt.get("context_removed"):
            await self.get(self.client.remove_host_context, receipt["org"], receipt["context_name"], receipt["context_id"])
            receipt["context_removed"] = True
            await self.store.save_resource(self.row)

    async def finish_identity_cleanup(self):
        # Context deletion is verified with the compute terminal receipt in release().
        return None

    def settle_terminal_usage(self, receipt, workflow, host):
        """Use native evidence for both initial release and a late billing fact."""
        receipt.setdefault("billing_ended_at", datetime.now(timezone.utc).isoformat())
        if host:
            if receipt.get("job_uuid", host["id"]) != host["id"]:
                raise IdentityConflict()
            receipt["job_uuid"] = host["id"]
            if (host.get("status") in ("canceled", "unauthorized", "not_run")
                    and host.get("started_at") is None and host.get("stopped_at")):
                receipt["estimated_credits"] = 0
            elif host.get("started_at") and host.get("stopped_at"):
                started, stopped = iso_time(host["started_at"]), iso_time(host["stopped_at"])
                if started <= stopped:
                    receipt.update(billing_ended_at=stopped.isoformat(),
                                   estimated_credits=ceil((stopped - started).total_seconds() * receipt["credits_rate"] / 60))
                    self.row["compute_usage"] = {"source": "circleci_job_execution_timestamps",
                                                 "duration_ms": round((stopped - started).total_seconds() * 1000)}
        elif not workflow:
            receipt["estimated_credits"] = 0

    async def release(self):
        receipt = self.receipt()
        if not receipt or receipt.get("submission") == "rejected":
            self.runtime["cleanup"] = "none"
            return True
        if not await self.recover_submission(receipt):
            return False
        workflow, gate, host, ended = await self.held_or_host(receipt)
        if not ended:
            await self.cancel_if_unstarted(receipt, workflow, gate, host)
            return False
        if host and receipt.get("registration_sent"):
            try:
                await self.observe_facts(receipt, workflow, host)
            except AdapterUnavailable:
                pass
        self.settle_terminal_usage(receipt, workflow, host)
        if not receipt.get("registration_sent"):
            self.runtime["cleanup"] = "none"
        if not receipt.get("context_id") and receipt.get("context_name"):
            ctx = await self.get(self.client.find_host_context, receipt["org"], receipt["context_name"])
            if ctx:
                receipt["context_id"] = ctx
        await self.remove_context(receipt)
        receipt.pop("bootstrap_staging", None)
        await self.store.save_resource(self.row)
        return True
