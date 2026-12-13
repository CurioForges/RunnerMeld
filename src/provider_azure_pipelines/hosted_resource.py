"""Map the common lifecycle calls onto one Azure Run and its native host."""

from __future__ import annotations

import base64
from datetime import datetime, timedelta, timezone
import hashlib
import hmac
import json

from runnermeld_provider_base.lifecycle import AdapterUnavailable, IdentityConflict, RegistrationFact, RunnerFact

from .client import AzurePipelinesApiError
from .control import read, sign
from .state import default_specs
from .targets import hosted_target_issue


def scope(config):
    return [str(config.get(k) or "").strip().rstrip("/") for k in (
        "api_base", "organization", "project", "pipeline_id",
    )]


def matches_build(build, run_id, pipeline_id):
    definition = build.get("definition")
    return (run_id.isdecimal() and pipeline_id.isdecimal()
            and str(build.get("id")) == run_id and isinstance(definition, dict)
            and str(definition.get("id")) == pipeline_id)


def ended(build):
    return str(build.get("status") or "").lower() == "completed" and str(
        build.get("result") or ""
    ).lower() in {"succeeded", "partiallysucceeded", "failed", "canceled", "cancelled"}


class AzureHostedResource:
    def __init__(self, client, store, config, resource):
        self.config = config
        self.client = client
        self.store = store
        self.row = resource
        self.scope = scope(config)
        self.secret = config.get("api_token")
        self.project, self.pipeline = self.scope[2:]
        self.runtime = resource["runner_runtime"]

    @property
    def operation(self):
        try:
            return self.runtime["operations"]["start"]["id"]
        except KeyError:
            raise AdapterUnavailable() from None

    def key(self):
        identity = json.dumps([1, self.scope, self.row["resource_id"], self.operation],
                              ensure_ascii=True, separators=(",", ":")).encode("ascii")
        return hmac.digest(self.secret.encode(), b"runnermeld-azure-host\0" + identity, "sha256")

    def receipt(self):
        value = self.row.get("azure_run")
        if value and (value.get("scope") != self.scope or value.get("start") != self.operation):
            raise IdentityConflict()
        return value

    async def register(self, target, token, operation_id):
        if operation_id != self.operation or self.receipt() is not None:
            raise IdentityConflict()
        specs, _ = await self.store.load_specs(default_specs)
        spec = specs.get(self.row["spec_id"], {})
        issue = hosted_target_issue(self.config, spec)
        encoded_target = base64.b64encode(json.dumps(target).encode()).decode("ascii")
        identity = {"rmResourceId": self.row["resource_id"], "rmOperationId": operation_id}
        if issue or not target["url"].startswith("https://"):
            self.row["azure_run"] = {"scope": self.scope, "start": self.operation, "submit": "rejected",
                                     "error": issue or "azure_runner_target_requires_https"}
            await self.store.save_resource(self.row)
            raise IdentityConflict(self.row["azure_run"]["error"])
        parameters = {**identity, "rmTarget": encoded_target, "rmHost": spec["vm_image"],
                      "rmHostPlatform": f'{spec["os"]}-{spec["arch"]}'}
        try:
            branch, revision, pipeline_version = await self.client.pipeline_source(self.project, self.pipeline)
            # Read-only expansion checks the pinned template is actually dispatching
            # to the standard pool. Do not pass registration or controller secrets.
            await self.client.preview_standard_host(
                self.project, self.pipeline, branch=branch, revision=revision, pipeline_version=pipeline_version,
                template_parameters=parameters,
            )
        except AzurePipelinesApiError as error:
            self.row["azure_run"] = {"scope": self.scope, "start": self.operation, "submit": "rejected",
                                     "error": str(error), "http_status": error.status_code}
            await self.store.save_resource(self.row)
            raise IdentityConflict(str(error)) from None
        receipt = {"scope": self.scope, "start": self.operation, "submit": "pending",
                   "branch": branch, "revision": revision, "pipeline_version": pipeline_version,
                   "attempted_at": datetime.now(timezone.utc).isoformat(),
                   "target_digest": hashlib.sha256(encoded_target.encode("ascii")).hexdigest()}
        self.row["azure_run"] = receipt
        # Marker lives on the existing resource. No second queue or blind repeat.
        await self.store.save_resource(self.row)
        try:
            run = await self.client.run_pipeline(
                self.project, self.pipeline, branch=branch, revision=revision, pipeline_version=pipeline_version,
                template_parameters=parameters, variables={
                    "RM_CONTROL_KEY": {"isSecret": True, "value": self.key().hex()},
                    "RM_REGISTER_TOKEN": {"isSecret": True, "value": token},
                },
            )
        except AzurePipelinesApiError as error:
            # Only explicit 4xx rejections. A transport error can be post-submit.
            if not error.outcome_unknown and error.status_code in {400, 401, 403, 404, 422, 429}:
                receipt.update(submit="rejected", error=str(error), http_status=error.status_code)
                await self.store.save_resource(self.row)
                raise IdentityConflict(str(error)) from None
            raise AdapterUnavailable() from None
        run_id = run.get("id")
        if type(run_id) is not int or not 0 < run_id < 2**31:
            raise AdapterUnavailable()
        receipt.update(submit="accepted", id=run_id)
        await self.store.save_resource(self.row)
        # Run and Build share the service-assigned identifier; the host will
        # apply this command only with its own Build ID and operation key.
        await self.send(run_id, None, None, "register")

    def accepted_receipt(self):
        receipt = self.receipt()
        if not receipt or receipt.get("submit") != "accepted":
            raise AdapterUnavailable()
        return receipt

    async def build(self):
        receipt = self.accepted_receipt()
        run_id = receipt["id"]
        try:
            build = await self.client.get_build(self.project, run_id)
        except AzurePipelinesApiError:
            raise AdapterUnavailable() from None
        self.verify_build(receipt, build)
        return run_id, build

    def verify_build(self, receipt, build):
        if not (matches_build(build, str(receipt["id"]), self.pipeline)
                and build.get("sourceVersion") == receipt["revision"]
                and build.get("sourceBranch") == receipt["branch"]):
            raise IdentityConflict()

    def binding(self, run_id):
        return dict(run_id=run_id, resource_id=self.row["resource_id"], operation_id=self.operation)

    async def mailbox(self, *, terminal_build_only=False):
        receipt = self.accepted_receipt()
        run_id = receipt["id"]
        try:
            snapshot = await self.client.read_host_mailbox(self.project, run_id)
        except AzurePipelinesApiError:
            raise AdapterUnavailable() from None
        build = snapshot["build"]
        self.verify_build(receipt, build)
        if terminal_build_only and ended(build):
            return run_id, build, None, None
        scope = self.binding(run_id)
        try:
            command, fact = (read(snapshot[lane], self.key(), **scope, lane=lane)
                             if snapshot[lane] is not None else None
                             for lane in ("command", "fact"))
        except (ValueError, TypeError, RecursionError):
            raise IdentityConflict() from None
        if fact and (command is None or fact[0] > command[0]):
            raise IdentityConflict()
        return run_id, build, command, fact

    async def send(self, run_id, command, fact, action):
        if command is not None:
            if command[1] == action:
                return
            if fact is None or fact[0] != command[0]:
                raise AdapterUnavailable()
        wire = sign(self.key(), **self.binding(run_id), lane="command",
                    sequence=command[0] + 1 if command else 1, action=action)
        try:
            await self.client.put_host_command(self.project, run_id, wire)
        except AzurePipelinesApiError:
            raise AdapterUnavailable() from None

    async def observe_registration(self, target, operation_id):
        if target != self.runtime["target"] or operation_id != self.operation:
            raise IdentityConflict()
        receipt = self.receipt()
        if not receipt or receipt.get("submit") != "accepted":
            return RegistrationFact(False)
        try:
            _, build, command, fact = await self.mailbox()
        except AdapterUnavailable:
            # The saved queue receipt is evidence of acceptance, not a native identity.
            return RegistrationFact(True)
        verified_id = self.runtime.get("verified_registration_id")
        if ended(build):
            return RegistrationFact(False)
        if command is not None and command[1] not in {"register", "prepare"}:
            raise IdentityConflict()
        if fact and fact[1] == "registered":
            return RegistrationFact(True, fact[2])
        return RegistrationFact(True, verified_id)

    async def prepare_launch(self):
        run_id, build, command, fact = await self.mailbox()
        if ended(build):
            raise AdapterUnavailable()
        if command and command[1] == "prepare" and fact == (command[0], "prepared", None):
            return
        if command and command[1] == "register" and fact == (
                command[0], "registered", self.runtime.get("verified_registration_id")):
            await self.send(run_id, command, fact, "prepare")
        raise AdapterUnavailable()

    async def launch(self, _spec, operation_id):
        if operation_id != self.operation:
            raise IdentityConflict()
        run_id, build, command, fact = await self.mailbox()
        if ended(build) or not command or command[1] != "prepare" or fact != (command[0], "prepared", None):
            raise AdapterUnavailable()
        await self.send(run_id, command, fact, "launch")

    async def inspect(self):
        try:
            _, build, command, fact = await self.mailbox(terminal_build_only=True)
        except IdentityConflict:
            return RunnerFact("unknown")
        except AdapterUnavailable:
            # Build properties can be unreadable after Azure tears down the host.
            # Only an independently verified Build can replace the missing receipt.
            try:
                _, build = await self.build()
            except (IdentityConflict, AdapterUnavailable):
                return RunnerFact("unknown")
            return RunnerFact("exited" if ended(build) else "unknown")
        if ended(build):
            # The hosted VM is gone even if its last signed fact said running.
            # This does not prove the native registration was cleaned up.
            return RunnerFact("exited")
        if command and fact and command[0] == fact[0] and fact[1] in {
                "running", "stopping", "exited", "never_started"}:
            return RunnerFact(fact[1], launched=command[1] == "launch" and fact[1] == "exited")
        return RunnerFact("unknown")

    async def fence_launch(self):
        try:
            run_id, build, command, fact = await self.mailbox()
            if command and fact == (command[0], "never_started", None):
                return True
            if command and fact and command[0] == fact[0] and fact[1] == "prepared" and not ended(build):
                await self.send(run_id, command, fact, "fence")
        except (IdentityConflict, AdapterUnavailable):
            pass
        return False

    async def request_stop(self, mode, _operation_id):
        try:
            run_id, build, command, fact = await self.mailbox()
            if not ended(build):
                await self.send(run_id, command, fact, "force" if mode == "hard_limit" else "graceful")
        except IdentityConflict:
            raise AdapterUnavailable() from None

    async def identity(self, target):
        if target != self.runtime.get("target"):
            raise IdentityConflict()
        # Once the shared lifecycle pinned an ID, never inspect a replacement.
        exact = self.runtime.get("gitea_runner_id", self.runtime.get("verified_registration_id"))
        if exact or not self.receipt() or self.receipt().get("submit") != "accepted":
            return exact
        _, _, _, fact = await self.mailbox()
        return fact[2] if fact and fact[1] == "registered" else None

    async def finish_identity_cleanup(self):
        # Release precedes shared identity cleanup; the hosted filesystem is gone.
        return None

    async def recover_for_release(self, receipt):
        # Only the stopped lifecycle can claim this Run. Do not send a second
        # queue request or any registration/launch command on the recovery path.
        if self.runtime["phase"] != "never_started" or receipt.get("id") is not None:
            raise AdapterUnavailable()
        try:
            attempted = datetime.fromisoformat(receipt["attempted_at"])
            if attempted.tzinfo is None:
                raise ValueError("Azure submission timestamp must be timezone-aware")
            start = attempted - timedelta(seconds=90)
            end = attempted + timedelta(minutes=5)
            run_id = await self.client.find_accepted_build(
                self.project, self.pipeline, branch=receipt["branch"], revision=receipt["revision"],
                resource_id=self.row["resource_id"], operation_id=self.operation,
                target_digest=receipt["target_digest"], from_time=start.isoformat(), until=end.isoformat(),
            )
        except (AzurePipelinesApiError, KeyError, ValueError, TypeError, OverflowError):
            # Failed, zero, oversized, or ambiguous observations remain occupied.
            raise AdapterUnavailable() from None
        if type(run_id) is not int or not 0 < run_id < 2**31:
            raise AdapterUnavailable()
        receipt.update(submit="accepted", id=run_id)
        await self.store.save_resource(self.row)


    async def release(self):
        receipt = self.receipt()
        if not receipt or receipt.get("submit") == "rejected":
            self.runtime["cleanup"] = "none"
            return True
        if receipt.get("submit") == "pending":
            await self.recover_for_release(receipt)
        run_id, build = await self.build()
        if self.runtime["phase"] == "never_started" and not self.runtime.get("verified_registration_id"):
            _, _, command, fact = await self.mailbox()
            if command is None:
                self.runtime["cleanup"] = "none"
            elif fact and fact[1] == "registered":
                self.runtime["verified_registration_id"] = fact[2]
            elif ended(build):
                try:
                    if not await self.client.build_has_jobs(self.project, run_id):
                        self.runtime["cleanup"] = "none"
                except AzurePipelinesApiError:
                    pass
            await self.store.save_resource(self.row)
        if ended(build):
            return True
        status = str(build.get("status") or "").lower()
        if status in {"notstarted", "inprogress", "postponed"}:
            try:
                await self.client.cancel_build(self.project, run_id)
            except AzurePipelinesApiError:
                pass
        return False
