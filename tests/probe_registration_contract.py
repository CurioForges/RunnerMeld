"""Isolated external registration seam for probe_cluster_ce_windows.py.

Uses the actual ProviderDomain, Kernel and Cluster. The fake external
service controls acceptance and identity visibility independently.
"""
from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path


def record(*values):
    with Path("external-trace").open("a", encoding="utf-8") as out:
        out.write(json.dumps(values) + "\n")


def trace():
    path = Path("external-trace")
    return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []


async def until(check, seconds=40):
    async with asyncio.timeout(seconds):
        while not await check():
            await asyncio.sleep(.15)


async def verify_cluster(call, rows, result):
    mode = Path("registration-contract").read_text()
    await call("cluster.reconcile", {})

    async def one_allocation():
        return len(await rows("cluster", "allocation")) == 1 and Path("waiting-registration").exists()

    await until(one_allocation)
    async def releasing():
        a, = await rows("cluster", "allocation")
        r, = await rows("provider_local", "resource")
        held = any(x[0] == "release-held" for x in trace())
        if held:
            assert (a["session_phase"], r["state"], r["runner_runtime"]["phase"]) == (
                "releasing", "ready", "never_started")
            Path("release-held").touch()
        return held

    if mode == "unknown":
        await until(releasing)
    else:
        a, = await rows("cluster", "allocation")
        r, = await rows("provider_local", "resource")
        assert (a["session_phase"], r["runner_runtime"]["phase"]) == ("executing", "registering")
        assert r["runner_runtime"]["registration_accepted"] is True
        assert not any(x[0] in {"wire-stop", "launch"} for x in trace())
        Path("accepted-observed").touch()
    if mode == "resume":
        async def finished():
            a, = await rows("cluster", "allocation")
            return bool(a["gitea_runner_id"]) and a["session_phase"] == "closed" and not a["cleanup_pending"]

        await until(finished, seconds=100)
        events = trace()
        assert sum(x[0] == "wire-start" for x in events) == 1, events
        assert sum(x[0] == "register" for x in events) == 1, events
        assert sum(x[0] == "launch" for x in events) == 1, events
        assert not any(x[0] == "wire-stop" for x in events), events
        Path("registration-evidence").write_text(
            "registering -> Provider restart -> original ID resumes -> real native job succeeds -> Allocation closed; one start/register/launch")
        result.write_text("passed")
        return

    await until(lambda: wait_for_file("demand-withdrawn"))
    if mode == "accepted":
        # Drive an authoritative reconcile after confirmed cancellation.
        async def withdrawn():
            plan = (await call("cluster.reconcile", {}))["capacity_plan"]
            assert plan["matched_jobs"] == 0 and not any(t["desired"] for t in plan["target_capacity"]), plan
            return await releasing()

        await until(withdrawn)
    Path("external-released").touch()

    async def closed_pending_cleanup():
        try:
            await call("cluster.reconcile", {})
        except Exception:
            return False
        a, = await rows("cluster", "allocation")
        return a["session_phase"] == "closed" and a["cleanup_pending"]

    await until(closed_pending_cleanup)
    Path("late-identity").touch()

    async def cleaned():
        await call("cluster.reconcile", {})
        a, = await rows("cluster", "allocation")
        return a["session_phase"] == "closed" and not a["cleanup_pending"]

    await until(cleaned)
    events = trace()
    assert sum(x[0] == "wire-start" for x in events) == 1, events
    assert sum(x[0] == "register" for x in events) == 1, events
    assert not any(x[0] == "launch" for x in events), events
    assert sum(x[0] == "delete" for x in events) == 1, events
    stops = [x for x in events if x[0] == "wire-stop"]
    releases = [x for x in events if x[0].startswith("release-")]
    assert stops and len({x[2] for x in stops}) == 1
    assert len({x[2] for x in releases}) == 1
    assert len({x[1] for x in releases + stops}) == 1
    prefix = ("registration_unknown -> stop/release while queued" if mode == "unknown"
              else "registering -> demand cancelled -> Cluster stop without runner ID")
    summary = prefix + " -> held -> released -> late ID cleaned; one start, no launch"
    Path("registration-evidence").write_text(summary)
    result.write_text("passed")


async def wait_for_file(name):
    return Path(name).exists()


def run_provider():
    from provider_local import domain as local
    from runnermeld_provider_base.lifecycle import AdapterUnavailable, RegistrationFact
    from runnermeld_provider_base.runner import gitea_runner

    mode = Path("registration-contract").read_text()
    native = local.provider.managed.adapter
    accepted = Path("external-accepted.json")

    class ExternalResource:
        def __init__(self, config, row):
            self.native = native.open_resource(config, row)

        async def register(self, target, token, operation_id):
            record("register", operation_id)
            if mode == "unknown":
                raise AdapterUnavailable("remote request may have committed")
            accepted.write_text(json.dumps([target, operation_id]))
            # Lose the immediate reply; accepted evidence is independently readable.
            raise AdapterUnavailable("reply dropped after acceptance")

        async def observe_registration(self, target, operation_id):
            if not accepted.exists():
                return RegistrationFact(False)
            assert json.loads(accepted.read_text()) == [target, operation_id]
            if mode == "resume" and Path("accepted-observed").exists():
                if Path("provider-restarted").exists():
                    Path("accepted-reobserved").touch()
            rid = await self.identity(target) if mode == "resume" else None
            if rid:
                row = await lookup(target, os.environ["LAB_ASYNC_ADMIN"], rid)
                assert row and row["busy"] is False and not row.get("disabled", False)
            return RegistrationFact(True, rid)

        async def identity(self, target):
            if mode == "resume":
                return await self.native.identity(target)
            return 73 if Path("late-identity").exists() else None

        async def prepare_launch(self):
            assert mode == "resume"
            await self.native.prepare_launch()

        async def launch(self, spec, operation_id):
            assert mode == "resume"
            record("launch", operation_id)
            await self.native.launch(spec, operation_id)

        async def inspect(self):
            return await self.native.inspect()

        async def fence_launch(self):
            return await self.native.fence_launch()

        async def request_stop(self, mode, operation_id):
            await self.native.request_stop(mode, operation_id)

        async def finish_identity_cleanup(self):
            if mode == "resume":
                await self.native.finish_identity_cleanup()

    async def lookup(target, admin, rid):
        if mode == "resume":
            return await asyncio.to_thread(gitea_runner, target, admin, rid)
        assert rid == 73
        return {"busy": False, "status": "offline"} if not Path("identity-cleaned").exists() else None

    class External:
        def open_resource(self, cfg, resource):
            return ExternalResource(cfg, resource)

        async def release_compute(self, config, resource, operation_id):
            ready = mode == "resume" or Path("external-released").exists()
            record("release-confirmed" if ready else "release-held", resource["resource_id"], operation_id)
            return ready

        lookup_runner = staticmethod(lookup)

        async def delete_runner(self, target, admin, rid):
            if mode == "resume":
                await native.delete_runner(target, admin, rid)
            else:
                assert rid == 73
                record("delete", rid)
                Path("identity-cleaned").touch()

    async def external_worker():
        # Only this simulated external service delivers the asynchronous result.
        # The Provider observer is read-only and never resubmits registration.
        await until(lambda: wait_for_file("deliver-registration"), seconds=90)
        cfg, _ = await local.provider.store.load_config(local.provider.default_config)
        rows = await local.provider.store.load_resources()
        row, = rows.values()
        target, _ = json.loads(accepted.read_text())
        await native.open_resource(cfg, row).register(target, os.environ["LAB_ASYNC_REG"],
                                                     row["runner_runtime"]["operations"]["start"]["id"])

    async def on_start():
        await local._on_start()
        if mode == "resume":
            if Path("accepted-observed").exists():
                Path("provider-restarted").touch()
            local.provider._spawn(external_worker())

    local.provider.managed.adapter = External()
    stop = local.domain._handlers["stop_resource"]
    start_wire = local.domain._handlers["start_resource"]

    @local.domain.handler("start_resource")
    async def note_start(msg):
        record("wire-start", msg.data["resource_id"], msg.data["operation_id"])
        row = await start_wire(msg)
        Path("waiting-registration").touch()
        return row

    @local.domain.handler("stop_resource")
    async def note_stop(msg):
        record("wire-stop", msg.data["resource_id"], msg.data["operation_id"])
        return await stop(msg)

    asyncio.run(local.domain.run_async(on_start=on_start, on_close=local._on_close))


if __name__ == "__main__":
    run_provider()
