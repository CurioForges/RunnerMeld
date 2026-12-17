"""Exercise installed Provider v1 handlers through an isolated Kernel v0.0.9."""

import asyncio
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import time
import traceback


PROVIDER = "provider_local"
PAGE_LIMIT = 2000
PAGED_CAPACITY = PAGE_LIMIT + 1
GITEA_URL = "https://gitea.example.invalid"
EXPECTED_HANDLERS = {
    "get_config_schema", "get_config", "set_config", "request_resource",
    "release_resource", "get_status",
}
INTENT = {
    "request_id": "req-demo",
    "spec_id": "linux",
    "runner": {
        "gitea_url": GITEA_URL, "name": "runner-demo",
        "labels": ["linux", "fixture"], "mode": "ephemeral",
    },
}
ACCEPTED = {
    "request_id": "req-demo", "resource_id": None, "status": "accepted", "accepted": True,
}


def seed_provider(phase):
    from provider_local.domain import create_domain
    from runnermeld_provider_base.intake import request_record_id

    domain = create_domain()
    capacity = PAGED_CAPACITY if phase == "seed-paged" else 1

    async def seed():
        await domain.storage_insert("global", "config", {
            "runner_registration_authorizations": {GITEA_URL: "synthetic-fixture-authorization"},
            "local_spec": {"spec_id": "linux", "capacity": capacity},
        })
        if phase == "seed-paged":
            for index in range(capacity):
                request_id = f"occupied-{index:04}"
                await domain.storage_insert(request_record_id(request_id), "request", {
                    "request_id": request_id, "holds_capacity": True,
                    "intent": {**INTENT, "request_id": request_id,
                               "runner": {**INTENT["runner"], "name": "fixture-" + "x" * 1024}},
                }, upsert=False)
        Path(f"{phase}.tmp").write_text("passed", encoding="utf-8")
        Path(f"{phase}.tmp").replace(f"{phase}.result")

    asyncio.run(domain.run_async(on_start=seed))


def run_cluster(phase):
    from atelier_sdk import AtelierDomain, DomainRequestError
    from runnermeld_provider_base.registration_contract import load_provider_registrations

    domain = AtelierDomain("cluster")
    domain.handler("fixture", {
        "purpose": "Keep the isolated Cluster fixture registered",
        "version": 1,
        "messages": [{
            "message_type": "Fixture", "params_schema": {"const": {}},
            "data_schema": {"const": {}}, "result_schema": {"const": {}},
            "example": {"params": {}, "data": {}, "result": {}},
        }],
    })(lambda _msg: {})

    async def call(handler, message_type, data, error=None, *, allow_success=False):
        try:
            receipt = await domain.request(f"{PROVIDER}.{handler}", message_type, {}, data, timeout=4)
        except DomainRequestError as exc:
            assert error and exc.status == "execution_failed" and exc.data.get("code") == error, (
                handler, exc.status, exc.data,
            )
            return exc.data
        assert error is None or allow_success, receipt
        return receipt["data"]

    async def request(data, error=None, *, allow_success=False):
        return await call("request_resource", "RequestResource", data, error, allow_success=allow_success)

    async def rows():
        result = await domain.storage_query(domain=PROVIDER, category="request")
        return result["items"]

    async def verify():
        while True:
            receipt = await domain.request("kernel.registry", "QueryHandlers", {}, {}, timeout=4)
            items = [row for row in receipt["data"]["handlers"] if row["domain"] == PROVIDER]
            if items:
                break
            await asyncio.sleep(0.05)
        assert {row["handler"] for row in items} == EXPECTED_HANDLERS, items
        contracts = {row["handler"]: row["contract"] for row in items}
        for name, expected in load_provider_registrations().items():
            assert {key: contracts[name][key] for key in expected} == expected

        async def status(request_id, error=None):
            return await call("get_status", "GetStatus", {"request_id": request_id}, error)

        if phase == "paged":
            query = {"domain": PROVIDER, "category": "request", "filter": {"holds_capacity": True},
                     "page": True, "limit": PAGE_LIMIT}
            first = await domain.storage_query(**query)
            assert 0 < len(first["items"]) < PAGE_LIMIT and first["has_more"], first["count"]
            last = await domain.storage_query(**query, cursor=first["next_cursor"])
            assert not last["has_more"] and len(first["items"]) + len(last["items"]) == PAGED_CAPACITY
            await request(INTENT, "capacity_exhausted")
            await status(INTENT["request_id"], "not_found")
            return f"passed\nOccupied slots span two Kernel pages ({first['count']} + {last['count']})"

        contender = {**INTENT, "request_id": "contender"}
        if phase == "initial":
            await status(INTENT["request_id"], "not_found")
            wrong_url = {**INTENT, "runner": {**INTENT["runner"], "gitea_url": "https://other.invalid"}}
            await request(wrong_url, "authorization_unavailable")
            await request({**INTENT, "spec_id": "unconfigured"}, "invalid_intent")
            assert await rows() == []
            outcomes = await asyncio.gather(
                request(INTENT, "capacity_exhausted", allow_success=True),
                request(contender, "capacity_exhausted", allow_success=True),
            )
            assert sum(result.get("accepted") is True for result in outcomes) == 1, outcomes
            assert sum(result.get("code") == "capacity_exhausted" for result in outcomes) == 1, outcomes

        records = await rows()
        assert len(records) == 1
        row = records[0]["data"]
        request_id = row["request_id"]
        winner = {**INTENT, "request_id": request_id}
        accepted = {**ACCEPTED, "request_id": request_id}
        reordered = {**winner, "runner": {**winner["runner"], "labels": ["fixture", "linux"]}}
        expected_fact = {
            "request_id": request_id, "resource_id": None, "spec_id": "linux", "revision": 1,
            "observed_at": row["observed_at"], "status": "accepted", "runner_id": None,
            "holds_capacity": True, "failure": None, "usage": None, "cleanup": "pending",
        }
        first, second = await status(request_id), await status(request_id)
        assert first["scope"] == "resource" and first["provider_id"] == PROVIDER
        assert first["fact"] == second["fact"] == expected_fact
        assert row == {**expected_fact, "intent": reordered}
        assert await rows() == records, "GetStatus must leave the stored record unchanged"
        assert await asyncio.gather(request(winner), request(reordered)) == [accepted, accepted]
        conflict = {**winner, "runner": {**winner["runner"], "name": "different"}}
        await request(conflict, "identity_conflict")
        loser = contender if request_id == INTENT["request_id"] else INTENT
        await request(loser, "capacity_exhausted")
        await status(loser["request_id"], "not_found")

        for name, message_type, payload in (
            ("get_config", "GetConfig", {}),
            ("get_config_schema", "GetConfigSchema", {}),
            ("set_config", "SetConfig", {"values": {}}),
            ("get_status", "GetStatus", {}),
            ("release_resource", "ReleaseResource", {"request_id": INTENT["request_id"]}),
        ):
            await call(name, message_type, payload, "unavailable")

    async def start():
        async def report():
            try:
                result = await verify() or "passed"
            except Exception:
                result = traceback.format_exc()
            report_file = Path(f"{phase}.tmp")
            report_file.write_text(result, encoding="utf-8")
            report_file.replace(f"{phase}.result")

        asyncio.create_task(report())

    asyncio.run(domain.run_async(on_start=start))


def run(kernel, installed, work):
    script = str(Path(__file__).resolve())
    with TemporaryDirectory(prefix="provider-v1-", dir=work) as temporary:
        root = Path(temporary)
        for phase in ("seed", "initial", "restart", "seed-paged", "paged"):
            if phase in ("seed", "seed-paged"):
                domains = [{"domain_id": PROVIDER, "args": ["-B", script, "seed", phase]}]
            else:
                domains = [
                    {"domain_id": PROVIDER, "args": ["-B", "-m", "provider_local.domain"]},
                    {"domain_id": "cluster", "args": ["-B", script, "cluster", phase]},
                ]
            for domain in domains:
                domain.update(command=sys.executable, auto_restart=False,
                              env={"PYTHONPATH": str(installed)})
            (root / "kernel_boot.json").write_text(json.dumps({
                "db_path": "./paged.db" if phase in ("seed-paged", "paged") else "./kernel.db",
                "project_root": "./data", "domains": domains,
            }), encoding="utf-8")
            result_file = root / f"{phase}.result"
            log = root / f"{phase}.log"
            env = os.environ.copy()
            with log.open("wb") as output:
                process = subprocess.Popen([str(kernel)], cwd=root, env=env, stdin=subprocess.DEVNULL,
                                           stdout=output, stderr=subprocess.STDOUT)
                try:
                    deadline = time.monotonic() + 20
                    while not result_file.exists() and process.poll() is None and time.monotonic() < deadline:
                        time.sleep(0.05)
                finally:
                    process.terminate()
                    process.wait(timeout=10)
            assert result_file.exists(), log.read_text(encoding="utf-8", errors="replace")
            result = result_file.read_text(encoding="utf-8")
            status, _, evidence = result.partition("\n")
            assert status == "passed", (result, log.read_text(encoding="utf-8", errors="replace"))
            if evidence:
                print(evidence)
            print(f"{phase}: passed")


if __name__ == "__main__":
    if sys.argv[1] == "seed":
        seed_provider(sys.argv[2])
    elif sys.argv[1] == "cluster":
        run_cluster(sys.argv[2])
    else:
        run(*(Path(arg).resolve() for arg in sys.argv[1:]))
