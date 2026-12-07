"""Isolated external registration seam for probe_cluster_ce_windows.py.

Uses the actual ProviderDomain, Kernel and Cluster. The accepted case injects
the proposed interpretation of the existing registering phase, not a fix.
"""
from __future__ import annotations

import asyncio
import json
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
    if mode == "unknown":
        async def releasing():
            a, = await rows("cluster", "allocation")
            r, = await rows("provider_local", "resource")
            held = any(x[0] == "release-held" for x in trace())
            if held:
                assert (a["session_phase"], r["state"], r["runner_runtime"]["phase"]) == (
                    "releasing", "ready", "never_started")
                Path("release-held").touch()
            return held

        await until(releasing)
    await until(lambda: wait_for_file("demand-withdrawn"))
    if mode == "unknown":
        Path("external-released").touch()
        # Compute confirmation is independent of a late registration identity.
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
    else:
        # Drive real reconciliation after confirmed cancellation, not a
        # fabricated stop from a driver or a timing assertion about one tick.
        for _ in range(3):
            plan = (await call("cluster.reconcile", {}))["capacity_plan"]
            targets = plan["target_capacity"]
            assert plan["matched_jobs"] == 0 and not any(t["desired"] for t in targets), plan
        a, = await rows("cluster", "allocation")
        r, = await rows("provider_local", "resource")
        assert (a["session_phase"], r["runner_runtime"]["phase"]) == ("executing", "registering")
    events = trace()
    assert sum(x[0] == "wire-start" for x in events) == 1, events
    assert sum(x[0] == "register" for x in events) == 1, events
    assert not any(x[0] == "launch" for x in events), events
    if mode == "unknown":
        assert sum(x[0] == "delete" for x in events) == 1, events
        stops = [x for x in events if x[0] == "wire-stop"]
        releases = [x for x in events if x[0].startswith("release-")]
        assert stops and len({x[2] for x in stops}) == 1
        assert len({x[2] for x in releases}) == 1
        assert len({x[1] for x in releases + stops}) == 1
        summary = "registration_unknown -> stop/release while queued -> held -> released -> late ID cleaned; one start, no launch"
    else:
        assert not any(x[0] == "wire-stop" or x[0].startswith("release-") for x in events), events
        summary = "registering -> executing; after queued cancellation and 3 reconciles at desired=0: no second start, no stop/release"
    Path("registration-evidence").write_text(summary)
    result.write_text("passed")


async def wait_for_file(name):
    return Path(name).exists()


def run_provider():
    from provider_local import domain as local
    from runnermeld_provider_base.lifecycle import AdapterUnavailable

    class External:
        def open_resource(self, cfg, resource):
            return self

        async def register(self, target, token, operation_id):
            record("register", operation_id)
            if Path("registration-contract").read_text() == "unknown":
                raise AdapterUnavailable("remote request may have committed")

        async def identity(self, target):
            return 73 if Path("late-identity").exists() else None

        async def launch(self, spec, operation_id):
            record("launch", operation_id)
            raise AssertionError("must not start without identity")

        async def release_compute(self, config, resource, operation_id):
            ready = Path("external-released").exists()
            record("release-confirmed" if ready else "release-held", resource["resource_id"], operation_id)
            return ready

        async def lookup_runner(self, target, admin, rid):
            assert rid == 73
            return {"busy": False, "status": "offline"} if not Path("identity-cleaned").exists() else None

        async def delete_runner(self, target, admin, rid):
            assert rid == 73
            record("delete", rid)
            Path("identity-cleaned").touch()

        async def finish_identity_cleanup(self):
            pass

    local.provider.managed.adapter = External()
    start = local.provider.managed.start
    stop = local.domain._handlers["stop_resource"]

    if Path("registration-contract").read_text() == "accepted":
        async def hold_as_accepted(data, resource, cfg, spec):
            await start(data, resource, cfg, spec)
            # Pin the hypothetical acknowledged-but-not-ready wire state.
            # Cluster, demand observation and subsequent commands are real.
            assert resource["runner_runtime"]["phase"] == "registration_unknown"
            resource["runner_runtime"]["phase"] = "registering"
            resource["runner_runtime"].pop("diagnostic", None)
            await local.provider.store.save_resource(resource)
            from runnermeld_provider_base.lifecycle import result
            return result(resource)
        local.provider.managed.start = hold_as_accepted
        # Baseline observe(recover=True) deliberately degrades registering
        # without a durable accepted receipt. Do not conflate that limitation
        # with this test of Cluster's behavior when registering is maintained.
        observe = local.provider.managed.observe

        async def observe_pending(resource, cfg, *, recover=False):
            if resource["runner_runtime"]["phase"] == "registering":
                return False
            return await observe(resource, cfg, recover=recover)

        local.provider.managed.observe = observe_pending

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

    asyncio.run(local.domain.run_async(on_start=local._on_start, on_close=local._on_close))


if __name__ == "__main__":
    run_provider()
