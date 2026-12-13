"""CNB Build receipts and transport adapter for the public Runner lifecycle."""
from __future__ import annotations

import asyncio
import base64
import json
import re
import time
from http.client import HTTPException

from runnermeld_provider_base.host_control import read, sign
from runnermeld_provider_base.lifecycle import (IDENTITY_ABSENT, AdapterUnavailable, IdentityConflict,
                                               RegistrationFact, RunnerFact)
from runnermeld_provider_base.runner import gitea_runner
from runnermeld_provider_base.runner import gitea_owned_runner as recover_owned_instance

from .bootstrap import Binding, controller_key, seal, session_key, validate_token
from .build import (DEFAULT_CPU_CORES, EVENT, KEY_TIMEOUT_SECONDS, MAX_JOB_SECONDS,
                    compute_usage, key_stage, ownership_label, render_managed, terminal)
from .client import CnbApiError
from .deployment import bootstrap_script
from .host_job import Mailbox
from .state import CI_METRIC, free_core_seconds, remaining_free_core_seconds

# CNB freezes Events-CPU five minutes at a time. Budget one quantum
# for managed build overhead outside the configured host and key jobs.
FREEZE_SECONDS = 5 * 60


def free_build_window(quota, volume):
    """Return a conservative job timeout in seconds, or zero on unknown/unsafe facts."""
    if not isinstance(quota, dict) or not isinstance(volume, dict):
        return 0
    item = quota.get(CI_METRIC)
    remaining = remaining_free_core_seconds(quota, volume, CI_METRIC)
    # StartBuild has no atomic per-build free-only flag. Where total exceeds
    # free, another organisation pipeline can consume the same free balance
    # after this read; counting local seconds cannot prevent paid spillover.
    if (remaining is None or type(item.get("total")) is not int
            or free_core_seconds(item) != item["total"]):
        return 0
    observed_seconds = (remaining // (DEFAULT_CPU_CORES * FREEZE_SECONDS)) * FREEZE_SECONDS
    return max(0, min(MAX_JOB_SECONDS, observed_seconds - FREEZE_SECONDS - KEY_TIMEOUT_SECONDS))


def free_build_allowed(quota, volume):
    return free_build_window(quota, volume) > 0


class CnbRuntimeAdapter:
    def __init__(self, domain, client, artifacts):
        self.domain = domain
        self.client = client
        self.artifacts = artifacts

    def open_resource(self, config, resource):
        if not config.get("api_token") or not config.get("build_repo"):
            raise AdapterUnavailable()
        return CnbResource(self, self.client(config), config, resource)

    async def release_compute(self, config, resource, _operation_id):
        if resource.get("cnb_run") is None:
            if resource["runner_runtime"]["phase"] != "never_started":
                return False
            resource["runner_runtime"]["cleanup"] = "none"
            return True
        try:
            return await self.open_resource(config, resource).release()
        except IdentityConflict:
            raise AdapterUnavailable() from None

    async def lookup_runner(self, target, admin, identity):
        return await self._identity_call(target, admin, identity, "GET")

    async def delete_runner(self, target, admin, identity):
        await self._identity_call(target, admin, identity, "DELETE")

    async def recover_identity(self, config, row, target, admin):
        # Called by the shared lifecycle only after confirmed compute release.
        resource = self.open_resource(config, row)
        receipt = resource.receipt()
        if not receipt or not receipt.get("registration_sent") or target != resource.target:
            return None
        try:
            found = await asyncio.to_thread(recover_owned_instance, target, admin, ownership_label(resource.resource))
            return IDENTITY_ABSENT if found is None else found
        except ValueError:
            raise IdentityConflict() from None
        except (OSError, HTTPException):
            raise AdapterUnavailable() from None

    @staticmethod
    async def _identity_call(target, admin, identity, method):
        if type(identity) is not int or identity <= 0:
            raise IdentityConflict()
        try:
            return await asyncio.to_thread(gitea_runner, target, admin, identity, method)
        except ValueError:
            raise IdentityConflict() from None
        except (OSError, TypeError, KeyError):
            raise AdapterUnavailable() from None


class CnbResource:
    def __init__(self, adapter, client, config, row):
        self.adapter, self.client, self.cfg, self.row = adapter, client, config, row
        self.store = adapter.domain.store
        self.runtime = row["runner_runtime"]
        self.resource = row["resource_id"]
        self.operation = self.runtime.get("operations", {}).get("start", {}).get("id")
        self.repo, self.branch = config["build_repo"], config["build_branch"]

    @property
    def target(self):
        return self.runtime.get("target")

    def receipt(self):
        receipt = self.row.get("cnb_run")
        if receipt and (receipt.get("repo"), receipt.get("branch"), receipt.get("operation")) != (
                self.repo, self.branch, self.operation):
            raise IdentityConflict()
        return receipt

    async def register(self, target, token, operation_id):
        if operation_id != self.operation or target != self.target or self.receipt() is not None:
            raise IdentityConflict()
        arch = self.row["spec_id"].removeprefix("linux-")
        artifact = self.adapter.artifacts.get(arch)
        if not artifact or not target["url"].startswith("https://") or len(target["labels"]) >= 32:
            raise IdentityConflict("CNB host artifact or HTTPS target unavailable")
        try:
            validate_token(token)
            quota, volume = await asyncio.gather(
                self.client.get_charge_quota(self.cfg["org_slug"]),
                self.client.get_charge_volume(self.cfg["org_slug"]),
            )
            host_seconds = free_build_window(quota, volume)
            if not host_seconds:
                raise ValueError("Insufficient confirmed free-only build quota")
            branch = await self.client.get_branch(self.repo, self.branch)
            revision = branch["commit"]["sha"]
            _validate_revision(revision)
            signer = controller_key(self.cfg["api_token"], self.resource, self.operation)
            script = bootstrap_script(artifact)
            yaml = render_managed(self.branch, arch, host_seconds=host_seconds)
        except (CnbApiError, ValueError, KeyError, TypeError):
            raise IdentityConflict("CNB build preflight did not pass") from None

        title = "RunnerMeld " + self.resource
        env = {"RM_BOOTSTRAP_B64": base64.b64encode(script.encode()).decode("ascii"),
               "RM_TARGET": base64.b64encode(json.dumps(target).encode()).decode("ascii"),
               "RM_RESOURCE_ID": self.resource, "RM_OPERATION_ID": self.operation,
               "RM_CONTROLLER_PUBLIC": signer.public_key().public_bytes_raw().hex()}
        receipt = {"repo": self.repo, "branch": self.branch, "operation": self.operation,
                   "revision": revision, "title": title, "submission": "prepared"}
        self.row["cnb_run"] = receipt
        await self.store.save_resource(self.row)
        # A crash before this dispatch fence is provably side-effect free.
        # A crash after it must be treated as ambiguous even before HTTP starts.
        receipt["submission"] = "pending"
        await self.store.save_resource(self.row)
        try:
            ack = await self.client.start_build(
                self.repo, branch=self.branch, event=EVENT, title=title, sha=revision, config_yaml=yaml, env=env,
            )
        except CnbApiError as error:
            if not error.outcome_unknown and error.status_code in {400, 401, 403, 404, 422, 429}:
                receipt["submission"] = "rejected"
                await self.store.save_resource(self.row)
                raise IdentityConflict("CNB rejected the Build") from None
            raise AdapterUnavailable() from None
        run = ack.get("sn")
        if not isinstance(run, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,200}", run):
            raise AdapterUnavailable()
        receipt.update(submission="accepted", sn=run)
        await self.store.save_resource(self.row)
        # The credential is captured only by this task, not the durable ledger.
        self.adapter.domain._spawn(self._deliver(token, signer, run, revision))

    async def _deliver(self, token, signer, run, revision):
        deadline = time.monotonic() + 110
        while time.monotonic() < deadline:
            try:
                observed = await self.client.get_build_status(self.repo, run)
                if terminal(observed):
                    return
                stage = key_stage(observed)
                if stage is not None:
                    pipeline, stage_id = stage
                    public = await self.client.get_build_public_key(self.repo, run, pipeline, stage_id)
                    binding = Binding(self.repo, revision, run, pipeline, self.resource, self.operation)
                    key = session_key(self.cfg["api_token"], binding, self.target)
                    wire = seal(public, signer, binding=binding, target=self.target, token=token, control_key=key)
                    async with self.adapter.domain._runtime_lock(self.resource):
                        current = await self.store.load_resource(self.resource)
                        if not current:
                            return
                        life, saved = current["runner_runtime"], current["cnb_run"]
                        if (life["phase"] != "registering" or {"stop", "release"} & life["operations"].keys()
                                or saved.get("sn") != run or saved.get("pipeline", pipeline) != pipeline):
                            return
                        saved["pipeline"] = pipeline
                        await self.store.save_resource(current)
                        box = Mailbox(self.client, binding)
                        if await box.read("bootstrap") is None:
                            await box.write("bootstrap", wire)
                        command = sign(key, **self.control_scope(run), lane="command", sequence=1, action="register")
                        saved["registration_sent"] = True
                        await self.store.save_resource(current)
                        placed = await box.read("command")
                        if placed is None:
                            await box.write("command", command)
                        elif placed != command:
                            return
                        return
            except CnbApiError as exc:
                if not (exc.retryable or exc.outcome_unknown):
                    return
            except (ValueError, KeyError, TypeError):
                return
            await asyncio.sleep(2)

    def control_scope(self, run):
        return {"run_id": run, "resource_id": self.resource, "operation_id": self.operation}

    async def build(self):
        receipt = self.receipt()
        if not receipt or receipt.get("submission") != "accepted":
            raise AdapterUnavailable()
        try:
            return receipt, await self.client.get_build_status(self.repo, receipt["sn"])
        except CnbApiError:
            raise AdapterUnavailable() from None

    def mailbox(self, receipt):
        b = Binding(self.repo, receipt["revision"], receipt["sn"], receipt["pipeline"], self.resource, self.operation)
        return (Mailbox(self.client, b), session_key(self.cfg["api_token"], b, self.target))

    async def read_control(self, receipt):
        if not receipt.get("registration_sent"):
            return None, None
        try:
            box, key = self.mailbox(receipt)
            scope = self.control_scope(receipt["sn"])
            data = []
            for lane in ("command", "fact"):
                wire = await box.read(lane)
                data.append(read(wire, key, **scope, lane=lane) if wire is not None else None)
        except CnbApiError:
            raise AdapterUnavailable() from None
        except (ValueError, TypeError, KeyError, RecursionError):
            raise IdentityConflict() from None
        command, fact = data
        if fact and (not command or fact[0] > command[0]):
            raise IdentityConflict()
        return command, fact

    async def send(self, receipt, command, fact, action):
        if not command:
            raise AdapterUnavailable()
        if command[1] == action:
            return
        if not fact or fact[0] != command[0]:
            raise AdapterUnavailable()
        box, key = self.mailbox(receipt)
        wire = sign(key, **self.control_scope(receipt["sn"]), lane="command",
                    sequence=command[0]+1, action=action)
        try:
            await box.write("command", wire)
        except CnbApiError:
            raise AdapterUnavailable() from None

    async def observe_registration(self, target, operation_id):
        if target != self.target or operation_id != self.operation:
            raise IdentityConflict()
        receipt = self.receipt()
        if not receipt or receipt.get("submission") != "accepted":
            return RegistrationFact(False)
        try:
            _, build = await self.build()
            if terminal(build):
                return RegistrationFact(False)
            _, fact = await self.read_control(receipt)
        except AdapterUnavailable:
            return RegistrationFact(True)
        rid = fact[2] if fact and fact[1] == "registered" else self.runtime.get("verified_registration_id")
        return RegistrationFact(True, rid)

    async def prepare_launch(self):
        receipt, build = await self.build()
        command, fact = await self.read_control(receipt)
        if terminal(build) or not command:
            raise AdapterUnavailable()
        if command[1] == "prepare" and fact == (command[0], "prepared", None):
            return
        if command[1] == "register" and fact == (command[0], "registered", self.runtime.get("verified_registration_id")):
            await self.send(receipt, command, fact, "prepare")
        raise AdapterUnavailable()

    async def launch(self, _spec, operation_id):
        if operation_id != self.operation:
            raise IdentityConflict()
        receipt, build = await self.build()
        command, fact = await self.read_control(receipt)
        if terminal(build) or not command or command[1] != "prepare" or fact != (command[0], "prepared", None):
            raise AdapterUnavailable()
        await self.send(receipt, command, fact, "launch")

    async def inspect(self):
        try:
            receipt, build = await self.build()
            if terminal(build):
                # Terminal compute does not prove earlier registration absent.
                return RunnerFact("exited")
            command, fact = await self.read_control(receipt)
            if command and fact and command[0] == fact[0] and fact[1] in {"running", "stopping", "exited", "never_started"}:
                return RunnerFact(fact[1], launched=command[1] == "launch" and fact[1] == "exited")
        except (AdapterUnavailable, IdentityConflict):
            pass
        return RunnerFact("unknown")

    async def fence_launch(self):
        try:
            receipt, build = await self.build()
            command, fact = await self.read_control(receipt)
            if command and fact == (command[0], "never_started", None):
                return True
            if command and command[1] == "prepare" and fact == (command[0], "prepared", None) and not terminal(build):
                await self.send(receipt, command, fact, "fence")
        except (AdapterUnavailable, IdentityConflict):
            pass
        return False

    async def request_stop(self, mode, _operation_id):
        receipt, build = await self.build()
        if not terminal(build):
            try:
                command, fact = await self.read_control(receipt)
                await self.send(receipt, command, fact, "force" if mode == "hard_limit" else "graceful")
            except IdentityConflict:
                raise AdapterUnavailable() from None

    async def identity(self, target):
        if target != self.target:
            raise IdentityConflict()
        exact = self.runtime.get("gitea_runner_id", self.runtime.get("verified_registration_id"))
        if exact:
            return exact
        receipt, _ = await self.build()
        _, fact = await self.read_control(receipt)
        return fact[2] if fact and fact[1] == "registered" else None

    async def finish_identity_cleanup(self):
        receipt = self.receipt()
        if not receipt or not receipt.get("pipeline"):
            return
        box, _ = self.mailbox(receipt)
        try:
            for lane in ("bootstrap", "command", "fact"):
                if await box.read(lane) is not None:
                    await self.client.delete_mailbox(self.repo, receipt["revision"], box.binding.annotation(lane))
        except CnbApiError:
            raise AdapterUnavailable() from None

    def record_compute_usage(self, receipt, build):
        if self.row.get("compute_usage") is not None:
            return False
        usage = compute_usage(build, receipt.get("pipeline"))
        if usage is None:
            return False
        self.row["compute_usage"] = usage
        return True

    async def release(self):
        receipt = self.receipt()
        if receipt.get("submission") in {"prepared", "rejected"}:
            self.runtime["cleanup"] = "none"
            return True
        if receipt.get("submission") == "pending" and self.runtime["phase"] == "never_started":
            try:
                run = await self.client.find_build_receipt(
                    self.repo, self.branch, receipt["revision"], receipt["title"], EVENT)
            except CnbApiError:
                raise AdapterUnavailable() from None
            if not run:
                self.runtime["diagnostic"] = "cnb_submission_outcome_unknown"
                await self.store.save_resource(self.row)
                return False
            receipt.update(submission="accepted", sn=run)
            if self.runtime.get("diagnostic") == "cnb_submission_outcome_unknown":
                self.runtime.pop("diagnostic")
            await self.store.save_resource(self.row)
        receipt, build = await self.build()
        if not terminal(build):
            try:
                await self.client.stop_build(self.repo, receipt["sn"])
            except CnbApiError:
                pass
            return False
        self.record_compute_usage(receipt, build)
        if not receipt.get("registration_sent"):
            self.runtime["cleanup"] = "none"
        elif not self.runtime.get("gitea_runner_id") and not self.runtime.get("verified_registration_id"):
            rid = await self.identity(self.target)
            if rid:
                self.runtime["verified_registration_id"] = rid
        if receipt.get("pipeline"):
            # Only exact allocation keys, and only after terminal compute.
            # Preserve any remaining identity evidence until it is pinned.
            if self.runtime["cleanup"] == "pending" and not (
                    self.runtime.get("gitea_runner_id") or self.runtime.get("verified_registration_id")):
                return True
            await self.store.save_resource(self.row)
            await self.finish_identity_cleanup()
        return True


def _validate_revision(value):
    if not isinstance(value, str) or not re.fullmatch(r"[0-9a-f]{40}", value):
        raise ValueError("CNB requires an exact commit")
