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
AUTHORIZATION = "synthetic-fixture-authorization"
PRIVATE_VALUE = "synthetic-private-config-value"
AUTH_CONFIGURED = "runner_registration_authorizations_configured"
LEGACY_CONFIG = {
    "enabled": False, "display_name": "Fixture Local", "workspace_root": "fixture/workspace",
    "runner_binary": "fixture/runner", "runner_supervisor": "fixture/supervisor",
    "max_concurrent_slots": 4,
}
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
        if phase == "seed-legacy":
            config = {**LEGACY_CONFIG, "unknown_private_field": PRIVATE_VALUE}
        elif phase == "seed-invalid":
            config = {**LEGACY_CONFIG, "display_name": {"invalid": PRIVATE_VALUE}}
        else:
            config = {
                "runner_registration_authorizations": {GITEA_URL: AUTHORIZATION},
                "local_spec": {"spec_id": "linux", "capacity": capacity},
            }
            if phase == "seed-write":
                config.update(LEGACY_CONFIG, unknown_private_field=PRIVATE_VALUE)
        await domain.storage_insert("global", "config", config)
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


def run_provider_with_storage_fault():
    from provider_local.domain import create_domain

    domain = create_domain()
    query = domain.storage_query

    async def fail_global_read(**params):
        if params.get("record_id") == "global":
            return await query(**{**params, "page": True, "limit": 0})
        return await query(**params)

    domain.storage_query = fail_global_read
    asyncio.run(domain.run_async())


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

    async def verify_config_write():
        async def set_config(values, error=None):
            result = await call("set_config", "SetConfig", {"values": values}, error)
            assert all(secret not in json.dumps(result) for secret in (AUTHORIZATION, PRIVATE_VALUE))
            return result

        async def records():
            return await domain.storage_query(domain=PROVIDER)

        patch = {"display_name": "Updated Local", "runner_binary": str(Path.cwd() / "fixture-runner"),
                 "enabled": True, "spec_id": "fixture-linux", "capacity": 2}
        safe_patch = {"enabled": False, "capacity": 1}
        expected = {**LEGACY_CONFIG, **patch, AUTH_CONFIGURED: True}
        if phase == "config-write-restart":
            await verify_config({**expected, **safe_patch})
            return

        before = await records()
        for values in (
            {"display_name": "should not persist", "capacity": -1},
            {"capacity": True}, {"enabled": "true"}, {"display_name": " "},
            {"spec_id": " "}, {"runner_binary": "relative/runner"},
            {AUTH_CONFIGURED: False}, {PRIVATE_VALUE: "unknown field"},
        ):
            await set_config(values, "invalid_request")
            assert await records() == before

        assert await set_config({**patch, "display_name": " Updated Local "}) == {
            "updated": True, "values": expected, "provider_status": {"enabled": True, "status": "unknown"},
        }
        updated = await domain.storage_query(domain=PROVIDER, record_id="global")
        assert updated["items"][0]["data"] == {
            **LEGACY_CONFIG,
            **{key: patch[key] for key in ("display_name", "runner_binary", "enabled")},
            "local_spec": {key: patch[key] for key in ("spec_id", "capacity")},
            "runner_registration_authorizations": {GITEA_URL: AUTHORIZATION},
            "unknown_private_field": PRIVATE_VALUE,
        }
        await verify_config(expected)
        before = await records()
        assert (await set_config(patch))["updated"] is False
        assert await records() == before

        assert (await request({**INTENT, "spec_id": patch["spec_id"]}))["accepted"]
        before = await records()
        for values in (
            {"runner_binary": str(Path.cwd() / "other-runner"), "display_name": "should not persist"},
            {"runner_supervisor": str(Path.cwd() / "other-supervisor")},
            {"workspace_root": "other-workspace"}, {"spec_id": "other-spec"},
        ):
            await set_config(values, "conflict")
            assert await records() == before

        held = await rows()
        assert (await set_config(safe_patch))["values"] == {**expected, **safe_patch}
        assert await rows() == held
        await verify_config({**expected, **safe_patch})

    async def verify_config(expected):
        before = await domain.storage_query(domain=PROVIDER)
        schema = await call("get_config_schema", "GetConfigSchema", {})
        fields = {field["key"]: field for section in schema["sections"] for field in section["fields"]}
        assert set(fields) == {*LEGACY_CONFIG, "spec_id", "capacity", AUTH_CONFIGURED}
        assert fields[AUTH_CONFIGURED]["readonly"]
        assert all("source" not in section for section in schema["sections"])

        if expected is None:
            data = await call("get_config", "GetConfig", {}, "unavailable")
            message = ("Provider configuration storage is unavailable" if phase == "config-read-error"
                       else "Saved Provider configuration is invalid")
            assert data == {"code": "unavailable", "message": message,
                            "retryable": phase == "config-read-error", "details": {}}
        else:
            data = await call("get_config", "GetConfig", {})
            assert data == {"values": expected}, "GetConfig returned unexpected fields or values"
        logs = await domain.query_logs(limit=100)
        visible = json.dumps([schema, data, logs])
        assert all(secret not in visible for secret in (AUTHORIZATION, PRIVATE_VALUE))
        assert before == await domain.storage_query(domain=PROVIDER), "Configuration queries changed storage"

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

        if phase == "config-empty":
            await verify_config({AUTH_CONFIGURED: False})
            return
        if phase == "config-legacy":
            await verify_config({**LEGACY_CONFIG, AUTH_CONFIGURED: False})
            return
        if phase in ("config-invalid", "config-read-error"):
            await verify_config(None)
            if phase == "config-read-error":
                before = await domain.storage_query(domain=PROVIDER)
                await call("set_config", "SetConfig", {"values": {"enabled": True}}, "unavailable")
                assert await domain.storage_query(domain=PROVIDER) == before
            return
        if phase in ("config-write", "config-write-restart"):
            await verify_config_write()
            return
        if phase == "initial":
            await verify_config({"spec_id": "linux", "capacity": 1, AUTH_CONFIGURED: True})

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
        config_phases = ("config-empty", "seed-legacy", "config-legacy", "config-read-error",
                         "seed-invalid", "config-invalid")
        write_phases = ("seed-write", "config-write", "config-write-restart")
        for phase in ("seed", "initial", "restart", "seed-paged", "paged", *config_phases, *write_phases):
            if phase.startswith("seed"):
                domains = [{"domain_id": PROVIDER, "args": ["-B", script, "seed", phase]}]
            else:
                provider_args = (["-B", script, "provider-storage-fault"] if phase == "config-read-error"
                                 else ["-B", "-m", "provider_local.domain"])
                domains = [
                    {"domain_id": PROVIDER, "args": provider_args},
                    {"domain_id": "cluster", "args": ["-B", script, "cluster", phase]},
                ]
            for domain in domains:
                domain.update(command=sys.executable, auto_restart=False,
                              env={"PYTHONPATH": str(installed)})
            db_path = "./config.db" if phase in config_phases else "./kernel.db"
            if phase in ("seed-paged", "paged"):
                db_path = "./paged.db"
            if phase in write_phases:
                db_path = "./write.db"
            (root / "kernel_boot.json").write_text(json.dumps({
                "db_path": db_path,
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
            captured = log.read_text(encoding="utf-8", errors="replace")
            assert all(secret not in captured for secret in (AUTHORIZATION, PRIVATE_VALUE)), (
                f"{phase}: configuration secret appeared in captured Kernel output"
            )
            result = result_file.read_text(encoding="utf-8")
            status, _, evidence = result.partition("\n")
            assert status == "passed", (result, log.read_text(encoding="utf-8", errors="replace"))
            if evidence:
                print(evidence)
            print(f"{phase}: passed")


if __name__ == "__main__":
    if sys.argv[1] == "seed":
        seed_provider(sys.argv[2])
    elif sys.argv[1] == "provider-storage-fault":
        run_provider_with_storage_fault()
    elif sys.argv[1] == "cluster":
        run_cluster(sys.argv[2])
    else:
        run(*(Path(arg).resolve() for arg in sys.argv[1:]))
