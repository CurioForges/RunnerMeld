"""CircleCI's run receipts and host channel adapter for the common lifecycle."""
from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from math import ceil
from http.client import HTTPException
import re

from runnermeld_provider_base.host_control import read, sign
from runnermeld_provider_base.lifecycle import (
    IDENTITY_ABSENT, AdapterUnavailable, IdentityConflict, RegistrationFact, RunnerFact,
)
from runnermeld_provider_base.runner import gitea_owned_runner, gitea_runner

from .client import CircleCiApiError, _uuid
from .host_job import ownership_label
from .quota import FREE_JOB_MINUTES, iso_time
from .session import HostIdentity, HostChannelUnavailable, derive_key, open_bootstrap, seal_bootstrap

BOOTSTRAP_STAGING = "00000000-0000-0000-0000-000000000000"
WORKFLOW = "runnermeld-hosted"
JOB = "runnermeld-macos-arm64"
ACTIVE_JOB = {"running"}
TERMINAL_WORKFLOW = {"success", "failed", "error", "canceled", "unauthorized", "not_run"}


class CircleCiAdapter:
    def __init__(self, domain, client, admit, channel=None):
        self.domain, self.client, self.admit, self.channel = domain, client, admit, channel

    def open_resource(self, config, row):
        receipt = row.get("circleci_run")
        if ((receipt and receipt.get("transport") == "native_context")
                or (not receipt and config.get("native_context"))):
            from .native_managed import NativeCircleCiResource
            return NativeCircleCiResource(self, self.client(config), config, row)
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
        except (CircleCiApiError, HostChannelUnavailable):
            raise AdapterUnavailable() from None

    async def register(self, target, token, operation_id):
        if operation_id != self.operation or self.receipt() is not None:
            raise IdentityConflict()
        # Chart/Insights totals are not permission to submit. Recheck immediately
        # before the side effect; the experimental catalog alone never admits.
        binding, rate, org = await self.adapter.admit(self.config, self.row["spec_id"])
        revision = self.config.get("host_revision", "")
        if (not isinstance(revision, str) or not re.fullmatch(r"[0-9a-f]{40}", revision)
                or not re.fullmatch(r"[A-Za-z0-9_.:-]{1,160}", operation_id)):
            raise IdentityConflict("circleci_host_revision_unpinned")
        params = {"rm_resource_id": self.resource, "rm_operation_id": operation_id,
                  "rm_source_revision": revision}
        staging = HostIdentity(BOOTSTRAP_STAGING, BOOTSTRAP_STAGING, 1, revision, self.resource, self.operation)
        try:
            encrypted = seal_bootstrap(self.config.get("api_token"), staging, target, token)
            if self.adapter.channel is None:
                raise IdentityConflict("circleci_host_channel_unavailable")
        except ValueError:
            raise IdentityConflict("invalid_circleci_bootstrap") from None
        receipt = {"project": binding.project_id, "slug": binding.project_slug, "definition": binding.definition_id,
                   "branch": binding.branch, "revision": revision, "parameters": params,
                   "org": org, "repository": binding.repository,
                   "submission": "pending", "bootstrap_staging": encrypted,
                   "credits_rate": rate, "credits_reserved": rate * FREE_JOB_MINUTES}
        self.row["circleci_run"] = receipt
        await self.store.save_resource(self.row)
        try:
            response = await self.client.trigger_bound_pipeline(binding, parameters={
                **params, "rm_control_url": self.config["host_callback_url"],
            })
            run_id = _uuid(response.get("id"))
        except CircleCiApiError as error:
            if not error.outcome_unknown and error.status_code in {400, 401, 403, 404, 422, 429}:
                receipt.update(submission="rejected")
                receipt.pop("bootstrap_staging", None)
                await self.store.save_resource(self.row)
                raise IdentityConflict("circleci_submission_rejected") from None
            raise AdapterUnavailable() from None
        receipt.update(submission="accepted", pipeline=run_id)
        await self.store.save_resource(self.row)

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

    async def channel_for(self, receipt, workflows, *, discover=False):
        if "job" not in receipt:
            if not discover or not workflows:
                return None
            if len(workflows) != 1 or workflows[0].get("name") != WORKFLOW:
                raise IdentityConflict()
            workflow = workflows[0]["id"]
            jobs = await self.get(self.client.list_workflow_jobs, workflow, receipt["slug"])
            if not jobs:
                return None
            job = jobs[0]
            if len(jobs) != 1 or job.get("name") != JOB or job.get("type") != "build":
                raise IdentityConflict()
            if job.get("status") not in ACTIVE_JOB:
                return None
            if type(job.get("job_number")) is not int or job["job_number"] < 1 or not job.get("id"):
                return None
            receipt.update(workflow=workflow, job=job["job_number"], job_uuid=job.get("id"))
            await self.store.save_resource(self.row)
        identity = HostIdentity(receipt["pipeline"], receipt["workflow"], receipt["job"], receipt["revision"],
                                self.resource, self.operation)
        if self.adapter.channel is None:
            raise AdapterUnavailable()
        return self.adapter.channel(identity)

    async def snapshot(self, channel):
        key = derive_key(self.config["api_token"], channel.identity, b"control")
        (command, sha), fact = await asyncio.gather(self.get(channel.load, "command"),
                                                   self.get(channel.read, "fact"))
        try:
            frames = [read(wire, key, **channel.identity.scope(), lane=lane) if wire else None
                      for wire, lane in ((command, "command"), (fact, "fact"))]
        except (ValueError, TypeError, RecursionError):
            raise IdentityConflict() from None
        if frames[1] and (not frames[0] or frames[1][0] > frames[0][0]):
            raise IdentityConflict()
        return (*frames, sha, key)

    async def send(self, channel, action, snapshot):
        command, fact, sha, key = snapshot
        if command:
            if command[1] == action:
                return
            if not fact or fact[0] != command[0]:
                raise AdapterUnavailable()
        wire = sign(key, **channel.identity.scope(), lane="command",
                    sequence=command[0] + 1 if command else 1, action=action)
        await self.get(channel.write, "command", wire, sha)

    async def observe_registration(self, target, operation_id):
        if operation_id != self.operation or target != self.runtime["target"]:
            raise IdentityConflict()
        receipt = self.receipt()
        if not receipt or receipt["submission"] != "accepted":
            return RegistrationFact(False)
        try:
            workflows, ended, exact = await self.inventory(receipt)
            if ended or not exact:
                return RegistrationFact(False)
            channel = await self.channel_for(receipt, workflows, discover=True)
            if channel is None:
                return RegistrationFact(True)
            staged = receipt.get("bootstrap_staging")
            if staged is not None:
                current, sha = await self.get(channel.load, "bootstrap")
                if current is None:
                    staging = HostIdentity(BOOTSTRAP_STAGING, BOOTSTRAP_STAGING, 1, receipt["revision"],
                                           self.resource, self.operation)
                    secret = self.config["api_token"]
                    saved_target, token = open_bootstrap(secret, staging, staged)
                    if saved_target != target:
                        raise IdentityConflict()
                    wire = seal_bootstrap(secret, channel.identity, target, token)
                    await self.get(channel.write, "bootstrap", wire, sha)
                else:
                    saved_target, _ = open_bootstrap(self.config["api_token"], channel.identity, current)
                    if saved_target != target:
                        raise IdentityConflict()
                receipt.pop("bootstrap_staging", None)
                await self.store.save_resource(self.row)
            snap = await self.snapshot(channel)
            command, fact = snap[:2]
            if command is None:
                receipt["registration_sent"] = True
                await self.store.save_resource(self.row)
                await self.send(channel, "register", snap)
            elif command[1] not in {"register", "prepare"}:
                raise IdentityConflict()
        except AdapterUnavailable:
            return RegistrationFact(True)
        except (TypeError, ValueError, KeyError):
            raise IdentityConflict() from None
        return RegistrationFact(True, fact[2] if fact and fact[1] == "registered"
                                else self.runtime.get("verified_registration_id"))

    async def current(self):
        receipt = self.receipt()
        if not receipt or receipt["submission"] != "accepted":
            raise AdapterUnavailable()
        workflows, ended, exact = await self.inventory(receipt)
        if not exact:
            raise IdentityConflict()
        channel = await self.channel_for(receipt, workflows)
        if not channel:
            raise AdapterUnavailable()
        return channel, ended, await self.snapshot(channel)

    async def prepare_launch(self):
        channel, ended, snap = await self.current()
        command, fact = snap[:2]
        if not ended and command and fact == (command[0], "prepared", None):
            return
        if not ended and command and fact == (command[0], "registered", self.runtime.get("verified_registration_id")):
            await self.send(channel, "prepare", snap)
        raise AdapterUnavailable()

    async def launch(self, _spec, operation_id):
        if operation_id != self.operation:
            raise IdentityConflict()
        try:
            channel, ended, snap = await self.current()
            command, fact = snap[:2]
            if ended or not command or command[1] != "prepare" or fact != (command[0], "prepared", None):
                raise AdapterUnavailable()
            await self.send(channel, "launch", snap)
        except IdentityConflict:
            raise AdapterUnavailable() from None

    async def inspect(self):
        try:
            receipt = self.receipt()
            if receipt and receipt["submission"] == "accepted":
                _, ended, exact = await self.inventory(receipt)
                if exact and ended:
                    return RunnerFact("exited")
            _, ended, snap = await self.current()
            command, fact = snap[:2]
            if command and fact and command[0] == fact[0] and fact[1] in {"exited", "never_started"}:
                return RunnerFact(fact[1])
            if ended:
                return RunnerFact("exited")  # Ended hosted compute cannot retain a local child.
            if command and fact and command[0] == fact[0] and fact[1] in {"running", "stopping"}:
                return RunnerFact(fact[1])
        except (AdapterUnavailable, IdentityConflict):
            pass
        return RunnerFact("unknown")

    async def fence_launch(self):
        try:
            channel, ended, snap = await self.current()
            command, fact = snap[:2]
            if ended or (command and fact == (command[0], "never_started", None)):
                return True
            if command and command[1] != "launch" and fact == (command[0], "prepared", None):
                await self.send(channel, "fence", snap)
        except (AdapterUnavailable, IdentityConflict):
            pass
        return False

    async def request_stop(self, mode, _operation_id):
        try:
            channel, ended, snap = await self.current()
            if not ended:
                await self.send(channel, "force" if mode == "hard_limit" else "graceful", snap)
        except IdentityConflict:
            raise AdapterUnavailable() from None

    async def identity(self, target):
        if target != self.runtime.get("target"):
            raise IdentityConflict()
        exact = self.runtime.get("gitea_runner_id") or self.runtime.get("verified_registration_id")
        if exact is not None:
            return exact
        receipt = self.receipt()
        if not receipt or not receipt.get("registration_sent"):
            return None
        _, _, snap = await self.current()
        return snap[1][2] if snap[1] and snap[1][1] == "registered" else None

    async def finish_identity_cleanup(self):
        # Transport cleanup is fenced by terminal cloud state in release().
        return None

    async def release(self):
        receipt = self.receipt()
        if not receipt or receipt["submission"] == "rejected":
            self.runtime["cleanup"] = "none"
            return True
        if receipt["submission"] == "pending":
            found = await self.get(self.client.search_submitted_pipeline, receipt["project"], receipt["parameters"])
            if not found:
                return False
            receipt.update(submission="accepted", pipeline=found)
            await self.store.save_resource(self.row)
        workflows, ended, _ = await self.inventory(receipt)
        if not ended:
            for row in workflows:
                if row.get("status") not in TERMINAL_WORKFLOW:
                    await self.get(self.client.cancel_workflow, row["id"])
            return False  # A cancellation acknowledgment is not release evidence.
        if "billing_ended_at" not in receipt:
            receipt["billing_ended_at"] = datetime.now(timezone.utc).isoformat()
            # Measure only the vendor VM job, not native Runner execution time.
            jobs = None
            if not workflows:
                receipt["estimated_credits"] = 0  # The completed run never produced a workflow.
            elif len(workflows) == 1:
                try:
                    jobs = await self.get(self.client.list_workflow_jobs, workflows[0]["id"], receipt["slug"])
                except AdapterUnavailable:
                    pass  # Accounting uncertainty must not block confirmed compute release.
            if jobs is not None:
                if len(jobs) == 1 and jobs[0].get("name") == JOB:
                    job = jobs[0]
                    if (job.get("status") in {"canceled", "unauthorized", "not_run"}
                            and job.get("started_at") is None and job.get("stopped_at")
                            and (not receipt.get("job_uuid") or receipt["job_uuid"] == job["id"])):
                        receipt.update(job_uuid=job["id"], estimated_credits=0)
                    try:
                        started, stopped = iso_time(job["started_at"]), iso_time(job["stopped_at"])
                        seconds = ceil((stopped - started).total_seconds())
                        if seconds >= 0 and (not receipt.get("job_uuid") or receipt["job_uuid"] == job["id"]):
                            receipt.update(job_uuid=job["id"], billing_ended_at=stopped.isoformat(),
                                           estimated_credits=ceil(seconds * receipt["credits_rate"] / 60))
                    except (KeyError, TypeError, ValueError):
                        pass  # Keep the original full reservation when duration is missing.
            await self.store.save_resource(self.row)
        if not receipt.get("host_session_cleared"):
            channel = await self.channel_for(receipt, workflows)
            if channel is not None:
                if receipt.get("registration_sent") and not self.runtime.get("gitea_runner_id"):
                    try:
                        snap = await self.snapshot(channel)
                        if snap[1] and snap[1][1] == "registered":
                            self.runtime["verified_registration_id"] = snap[1][2]
                            await self.store.save_resource(self.row)
                    except (AdapterUnavailable, IdentityConflict):
                        pass  # Exact ownership can still be recovered from the Gitea Runner inventory.
                for lane in ("bootstrap", "command", "fact"):
                    await self.get(channel.delete, lane)
            receipt["host_session_cleared"] = True
            receipt.pop("bootstrap_staging", None)
            await self.store.save_resource(self.row)
        if not receipt.get("registration_sent"):
            self.runtime["cleanup"] = "none"
        return True
