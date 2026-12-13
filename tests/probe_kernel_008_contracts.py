"""Exercise RunnerMeld's real registrations against an isolated Kernel v0.0.8."""
from __future__ import annotations

import argparse
import asyncio
from contextlib import closing, contextmanager
from copy import deepcopy
from datetime import datetime, timezone
from hashlib import sha256
import hmac
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from itertools import count
import json
import os
from pathlib import Path
import shutil
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock
from urllib.parse import urlsplit
from urllib.request import build_opener, ProxyHandler
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
PROVIDERS = ("provider_local", "provider_cnb", "provider_circleci", "provider_azure_pipelines")
PROVIDER_HANDLERS = {
    "get_web_view", "get_cluster_supply", "get_config_schema", "get_config", "set_config",
    "set_enabled", "create_resource", "acquire_access", "start_resource", "stop_resource",
    "release_resource", "reconcile",
}
CLUSTER_HANDLERS = {
    "get_config_schema", "get_config", "set_config", "reconcile", "register_provider",
    "notify_provider_changed", "handle_gitea_webhook", "get_runner_matrix", "get_resource_jobs",
    "get_web_view", "get_web_history",
}
WEB_HANDLERS = {"accept_view", "accept_history", "get_info", "register_settings_schema"}


@contextmanager
def endpoint(path, mode):
    if os.name == "nt":
        with open(path, mode, buffering=0) as pipe:
            yield pipe
    else:
        with socket.socket(socket.AF_UNIX) as connection:
            connection.connect(path)
            with connection.makefile(mode, buffering=0) as pipe:
                yield pipe


def wire_fixture(evidence):
    """Speak JSON lines directly so the SDK cannot translate invalid declarations."""
    empty = {"const": {}}
    value = {"type": "object", "required": ["value"], "properties": {"value": {"type": "integer"}}}
    declaration = {
        "name": "echo", "purpose": "Echo an integer", "version": 1,
        "messages": [{"message_type": "Echo", "params_schema": empty, "data_schema": value,
                      "result_schema": value, "example": {"params": {}, "data": {"value": 1},
                                                           "result": {"value": 1}}}],
    }
    invalid = {**deepcopy(declaration), "name": "missing_version"}
    del invalid["version"]
    renamed = {**declaration, "purpose": "Must never replace the original purpose"}
    bad_result = {**declaration, "name": "bad_result"}
    with endpoint(os.environ["ATELIER_IPC_IN"], "rb") as incoming, endpoint(
        os.environ["ATELIER_IPC_OUT"], "wb",
    ) as outgoing:
        def emit(frame):
            outgoing.write((json.dumps(frame) + "\n").encode())

        def request(seq, target, message, params, data):
            emit({"frame_type": "send", "seq": seq, "targets": [target],
                  "message_type": message, "params": params, "data": data})
            sent_id = None
            for line in incoming:
                frame = json.loads(line)
                if frame.get("seq") == seq:
                    sent_id = frame["message_id"]
                if sent_id and frame.get("message_id") == sent_id and frame.get("status") not in (
                    "sent", "received", "started",
                ):
                    return frame
            raise RuntimeError(f"Pipe closed while waiting for {target}")

        def register(seq, handlers):
            return request(seq, "kernel.registry", "RegisterHandlers", {"handlers": handlers}, {})

        first = register(1, [declaration, bad_result])
        legacy = register(2, ["legacy"])
        descriptions = register(3, [{"name": "description_only", "description": "Legacy registration"}])
        mixed = register(4, [renamed, {**declaration, "name": "must_not_appear"}, invalid])
        assert first["status"] == "completed", first
        for receipt in (legacy, descriptions, mixed):
            assert receipt["status"] == "contract_invalid", receipt
        spec = os.environ["RUNNERMELD_FIXTURE_SPEC"]
        for seq, provider_id in enumerate(PROVIDERS, 5):
            supply = request(seq, f"{provider_id}.get_cluster_supply", "GetClusterSupply", {}, {})
            assert supply["status"] == "completed" and supply["data"]["provider_id"] == provider_id, supply
            if provider_id == "provider_circleci":
                grid = supply["data"]
                windows = next(spec for spec in grid["specs"] if spec["spec_id"] == "windows-x64")
                assert windows["allocatable_reason"] == "circleci_free_budget_insufficient", windows
                assert grid["quota"]["dimensions"][0]["admission_costs"] == {"windows-x64": 400}, grid["quota"]

        operations = count(10)

        def manage(target, message, data):
            receipt = request(next(operations), f"provider_local.{target}", message, {}, data)
            assert receipt["status"] == "completed", receipt
            return receipt["data"]

        identity = {"client_ref": "fixture-managed", "runner_contract": 1}
        reserved = manage("create_resource", "CreateResource",
                          {**identity, "operation_id": "managed-create", "spec_id": spec})
        identity["resource_id"] = reserved["resource_id"]
        started = manage("start_resource", "StartResource", {
            **identity, "operation_id": "managed-start", "registration_token": "fixture",
            "admin_api_token": "fixture", "runner": {
                "name": "fixture-runner", "url": "http://127.0.0.1:1", "labels": ["local"], "mode": "ephemeral",
            },
        })
        assert started["runner_runtime"]["gitea_runner_id"] == 73, started
        stopped = manage("stop_resource", "StopResource", {**identity, "operation_id": "managed-stop", "mode": "graceful"})
        assert stopped["runner_runtime"]["phase"] == "exited", stopped
        released = manage("release_resource", "ReleaseResource",
                          {**identity, "operation_id": "managed-release", "admin_api_token": "fixture"})
        assert released["state"] == "released" and released["runner_runtime"]["cleanup"] == "complete", released

        history = request(next(operations), "web.accept_history", "PushHistoryTask", {}, {"version": 1, "reload": True})
        assert history["status"] == "completed" and history["data"] == {"accepted": True}, history
        evidence.write_text(json.dumps({"legacy": legacy["data"], "description": descriptions["data"],
                                        "mixed": mixed["data"]}))
        delivered = 0
        for line in incoming:
            frame = json.loads(line)
            if frame.get("frame_type") != "deliver":
                continue
            delivered += 1
            target = frame["target"]
            receipt = {"frame_type": "receipt", "target": target, "message_id": frame["message_id"]}
            for status in ("received", "started"):
                emit({**receipt, "status": status, "data": {}})
            result = frame["data"] if target.endswith(".echo") else {}
            emit({**receipt, "status": "completed", "data": {**result, "delivered": delivered}})


def local_with_fixture_adapter():
    from provider_local.domain import domain, provider, _on_start, _on_close
    from runnermeld_provider_base.lifecycle import RunnerFact

    # Fixture for the native/Gitea boundaries only. Use the real registration,
    # storage, admission, and managed lifecycle from the Local assembly.
    phase = os.environ.get("RUNNERMELD_FIXTURE_PHASE", "exited")
    runner = SimpleNamespace(
        register=AsyncMock(), identity=AsyncMock(return_value=73),
        prepare_launch=AsyncMock(), launch=AsyncMock(),
        inspect=AsyncMock(return_value=RunnerFact(phase)), finish_identity_cleanup=AsyncMock(),
    )
    provider.managed.adapter = SimpleNamespace(
        open_resource=lambda _config, _resource: runner,
        lookup_runner=AsyncMock(return_value={"busy": False, "status": "offline"}),
        release_compute=AsyncMock(return_value=True), delete_runner=AsyncMock(),
    )
    asyncio.run(domain.run_async(on_start=_on_start, on_close=_on_close))


def circleci_with_fixture_billing():
    from provider_circleci.domain import domain, provider
    from provider_circleci.quota import calendar_month
    from provider_circleci.shapes import SHAPES
    from test_provider_circleci import CONFIG, PROJECT, ProviderTests

    _, client = ProviderTests().set_up_resource()
    executor, _, machine = SHAPES["windows-x64"]
    client.get_resource_classes.return_value = {executor: {machine: {"credits_per_min": 40}}}
    provider._client_factory = lambda *_: client

    async def start():
        now = datetime.now(timezone.utc)
        cycle = calendar_month(now)[0].isoformat()
        await domain.storage_insert("global", "config", CONFIG, True)
        await domain.storage_insert("circleci-billing", "billing_baseline", {
            "org": PROJECT, "cycle": cycle, "request": {"day": now.date().isoformat()},
            "snapshot": {"org_id": PROJECT, "cycle": cycle, "through": now.isoformat(),
                         "used": 29601, "billed_jobs": []},
        }, True)
        await provider.start_domain()

    asyncio.run(domain.run_async(on_start=start, on_close=provider.close_domain))


def eventually(read, accept, seconds=30):
    deadline = time.monotonic() + seconds
    last = None
    while time.monotonic() < deadline:
        try:
            last = read()
            if accept(last):
                return last
        except (OSError, ValueError, subprocess.SubprocessError) as exc:
            last = exc
        time.sleep(0.1)
    raise AssertionError(f"Timed out waiting for the fixture: {last!r}")


BULK = 300
REFUSED_JOB, UNKNOWN_JOB, TAIL_JOB = 1, 2, 1000
STAMP = "2026-01-01T00:00:00Z"


def seed_a02(directory, url, spec):
    from atelier_sdk import AtelierDomain

    domain = AtelierDomain("cluster")
    empty = {"const": {}}
    domain.handler("fixture_noop", {"purpose": "Seed an A02 fixture", "version": 1, "messages": [{
        "message_type": "FixtureNoop", "params_schema": empty, "data_schema": empty, "result_schema": empty,
        "example": {"params": {}, "data": {}, "result": {}},
    }]})(lambda _message: {})

    async def seed():
        await domain.storage_insert("runtime_schema", "cluster_runtime", {"version": 4}, True)
        await domain.storage_insert("global", "config", {
            "gitea_url": url, "admin_api_token": "fixture-admin", "default_registration_token": "fixture-token",
            "allow_instance_token_lookup": True, "webhook_secret": "fixture-ledger",
        }, True)
        incompatible = ["unsupported-selector-" + "x"*10000]

        async def row(job, state, labels, provider=None, phase="closed", start=True):
            key = "supply:" + sha256(f"{url}\n{job}".encode()).hexdigest()
            alloc = f"alloc-fixture-{job}"
            if provider:
                await domain.storage_insert("alloc:"+alloc, "allocation", {
                    "allocation_id": alloc, "runner_id": alloc, "provider_id": provider, "spec_id": spec,
                    "labels": labels[:1] if job < 100 else [], "create_op_id": "op-cr-"+alloc,
                    "create_authorized": True, "start_authorized": start, "session_phase": phase,
                    "gitea_url": url, "cleanup_pending": False, "started_at": STAMP,
                }, True)
            await domain.storage_insert(key, "supply_request", {
                "request_id": key, "job_id": job, "run_attempt": 1, "gitea_url": url,
                "repository": ["fixture", "fixture"], "labels": labels, "status": state,
                "cancel_requested": False, "allocation_id": alloc, "created_at": STAMP, "updated_at": STAMP,
            }, True)

        # No CreateResource call was delivered for either authorized operation.
        await row(REFUSED_JOB, "allocating", ["local"], "provider_local", "requesting", False)
        await row(UNKNOWN_JOB, "recovering", ["local"], "provider_absent", "requesting", False)
        for start in range(0, BULK*2, 16):
            await asyncio.gather(*(row(
                n+100, "waiting" if n%2 else "recovering", incompatible,
                "provider_local" if n%2 == 0 else None,
            ) for n in range(start, min(start+16, BULK*2))))
        await row(TAIL_JOB, "waiting", ["local"])
        (directory/"a02-seeded").touch()

    async def start():
        asyncio.create_task(seed())

    asyncio.run(domain.run_async(on_start=start))


def exercise_a02(cluster, directory, db, attach, control, routes, declarations, call, spec):
    class ActionsFixture(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def respond(self, body):
            data = json.dumps(body).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self):
            path = urlsplit(self.path).path
            if path == "/api/v1/admin/actions/jobs":
                self.respond({"jobs": []})
            elif path == "/api/v1/admin/actions/runners":
                self.respond({"runners": []})
            elif path.startswith("/api/v1/repos/fixture/fixture/actions/jobs/"):
                job = int(path.rsplit("/", 1)[1])
                self.respond({"id": job, "status": "queued"})
            else:
                self.send_error(404)

        def do_POST(self):
            if self.path == "/api/v1/admin/actions/runners/registration-token":
                self.respond({"token": "fixture-token"})
            else:
                self.send_error(404)

    def rows(owner, category, record_id=None):
        with closing(sqlite3.connect(db.as_uri()+"?mode=ro", uri=True)) as ledger:
            return [json.loads(row[0]) for row in ledger.execute(
                f"SELECT data FROM store_{owner} WHERE category=? AND (? IS NULL OR record_id=?)",
                (category, record_id, record_id))]

    def requests():
        return {row["job_id"]: row for row in rows("cluster", "supply_request")}

    def used_local():
        return [row for row in rows("provider_local", "resource") if row["state"] != "released"]

    local = "provider_local"
    control("detach", "cluster")
    control("detach", local)
    attach(local, sys.executable, ["-B", str(Path(__file__).resolve()), "--local-fixture"],
           env={"RUNNERMELD_FIXTURE_PHASE": "running"})
    eventually(lambda: routes(local), lambda got: set(got) == PROVIDER_HANDLERS)
    call(local, "set_config", data={"values": {"spec_capacities": [{"spec_id": spec, "capacity": 1}]}})
    holder = call(local, "create_resource", data={
        "spec_id": spec, "client_ref": "fixture-full", "operation_id": "fixture-full",
    })
    assert len(used_local()) == 1

    with ThreadingHTTPServer(("127.0.0.1", 0), ActionsFixture) as server:
        threading.Thread(target=server.serve_forever, daemon=True).start()
        url = f"http://127.0.0.1:{server.server_port}"
        try:
            attach("cluster", sys.executable, ["-B", str(Path(__file__).resolve()), "--seed-a02", str(directory), url, spec])
            eventually(lambda: (directory/"a02-seeded").is_file(), bool, seconds=80)
            control("detach", "cluster")
            attach("cluster", cluster, [])
            declarations["cluster"] = eventually(lambda: routes("cluster"), lambda got: set(got) == CLUSTER_HANDLERS)

            def recovered():
                by_job = requests()
                return by_job if by_job[REFUSED_JOB]["status"] == "waiting" else None

            migrated = eventually(recovered, bool, seconds=80)
            before = {row["allocation_id"]: row for row in rows("cluster", "allocation")}
            old = before["alloc-fixture-1"]
            assert old["session_phase"] == "closed" and old.get("resource_id") is None, old
            assert migrated[REFUSED_JOB]["allocation_id"] != old["allocation_id"]
            assert migrated[UNKNOWN_JOB]["allocation_id"] == "alloc-fixture-2"
            assert migrated[UNKNOWN_JOB]["inflight"] is True
            assert all(row["pending"] for row in migrated.values()) and len(migrated) == BULK*2+3
            for status in ("waiting", "recovering"):
                assert sum(len(json.dumps(row)) for row in migrated.values()
                           if row["status"] == status) > 2 * 1024 * 1024
            schema, = rows("cluster", "cluster_runtime", "runtime_schema")
            assert schema["version"] == 5
            refusal = [row for row in rows(local, "op_dedup")
                       if row.get("result", {}).get("rejected", {}).get("details", {}).get(
                           "create_refused", {}).get("operation_id") == old["create_op_id"]]
            assert len(refusal) == 1 and len(used_local()) == 1, refusal

            # Cancel the returned waiting request while capacity is still full.
            # The signed point write creates another transition in the same ledger.
            raw = json.dumps({"action": "completed", "repository": {"html_url": url+"/fixture/fixture"},
                              "workflow_job": {"id": REFUSED_JOB, "status": "completed", "conclusion": "cancelled"}})
            notice = call("cluster", "handle_gitea_webhook", data={
                "event": "workflow_job", "delivery_id": "fixture-ledger-cancel", "raw_body": raw,
                "signature": hmac.digest(b"fixture-ledger", raw.encode(), "sha256").hex(),
            })
            assert notice["accepted"], notice
            assert requests()[REFUSED_JOB]["cancel_requested"] is True
            assert call(local, "release_resource", data={
                "operation_id": "fixture-full-release", "resource_id": holder["resource_id"],
            })["state"] == "released"

            def tail_completed():
                call("cluster", "reconcile")
                row = requests()[TAIL_JOB]
                return row if row["status"] == "completed" else None

            tail = eventually(tail_completed, bool, seconds=85)
            by_job = requests()
            result = call("cluster", "reconcile")
            diagnostics = result["incomplete_actions"]
            assert diagnostics[-1] == f"additional_pending_requests:{BULK*2+1-32}", diagnostics
            assert len(diagnostics) == 33 and len(set(diagnostics)) == 33
            assert by_job[UNKNOWN_JOB]["allocation_id"] == "alloc-fixture-2"
            assert by_job[REFUSED_JOB]["status"] == "cancelled"
            assert not tail["pending"] and not tail["inflight"]
            assert requests()[TAIL_JOB]["allocation_id"] == tail["allocation_id"]
            [resource] = used_local()
            assert resource["client_ref"] == tail["allocation_id"]
            assert resource["runner_runtime"]["launch_confirmed"] is True
            print(f"A02 v4 migration and {BULK*2+3} requests paged through native Kernel; tail supplied once")
            print("Authorized pre-send snapshot: durable exact refusal retired old operation; unavailable Provider kept same identity")
        finally:
            server.shutdown()


def probe(kernel, cluster, python_paths, directory, log):
    db = directory / "fixture.db"
    pipe = f"runnermeld-contracts-{uuid4().hex}"
    env = {**os.environ, "ATELIER_CONTROL_TOKEN": uuid4().hex, "PYTHONDONTWRITEBYTECODE": "1",
           "PYTHONPATH": os.pathsep.join(str(p) for p in (ROOT / "src", *python_paths)),
           "TMP": str(directory), "TEMP": str(directory), "TMPDIR": str(directory)}
    env.pop("RUNNERMELD_LOCAL_RESIDENT_PEER", None)

    def command(*args):
        return subprocess.run([kernel, *args], cwd=directory, env=env, capture_output=True, timeout=15)

    def control(op, *args):
        result = command("control", op, *args, "--pipe", pipe)
        doc = json.loads(result.stdout or b"{}")
        if not result.returncode and doc["ok"]:
            return doc["data"]
        raise ValueError(result.stderr.decode(errors="replace") or repr(doc))

    def attach(name, cmd, arguments, working_dir=ROOT, **spec_fields):
        spec = directory / f"{name}.json"
        spec.write_text(json.dumps({"domain_id": name, "command": str(cmd), "args": arguments,
                                    "working_dir": str(working_dir), "auto_restart": False, **spec_fields}))
        control("attach", "--spec", spec)

    def routes(name):
        return {item["handler"]: item["contract"] for item in control("handlers", "--domain", name)["handlers"]}

    def call(domain, name, message_type=None, data=None, params=None, *, status="completed"):
        if message_type is None:
            message_type = declarations[domain][name]["messages"][0]["message_type"]
        payload = {"message_type": message_type, "params": params or {}, "data": data if data is not None else {}}
        result = command("call", f"{domain}.{name}", json.dumps(payload, ensure_ascii=True), "--envelope", "--db", db)
        receipt = json.loads(result.stdout or b"{}")
        assert receipt.get("status") == status, (domain, name, receipt, result.stderr)
        return receipt["data"]

    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]

    version = command("--version")
    assert "0.0.8" in (version.stdout + version.stderr).decode(), version
    kernel_process = subprocess.Popen(
        [kernel, "--control-pipe", pipe, "--control-token", env["ATELIER_CONTROL_TOKEN"],
         "--db", db, "--root", directory, "--headless"],
        cwd=directory, env=env, stdout=log, stderr=subprocess.STDOUT,
    )
    try:
        eventually(lambda: control("ping"), lambda result: result is not None)
        attach("web", shutil.which("node"), ["domain.mjs"], ROOT / "src" / "web",
               ports=[{"name": "http", "listen": f"127.0.0.1:{port}"}])
        attach("cluster", cluster, [])
        for domain in PROVIDERS:
            attach(domain, sys.executable, ["-B", "-m", f"{domain}.domain"])

        expected = {"web": WEB_HANDLERS, "cluster": CLUSTER_HANDLERS,
                    **dict.fromkeys(PROVIDERS, PROVIDER_HANDLERS)}
        declarations = {
            domain: eventually(lambda: routes(domain), lambda got: set(got) == names)
            for domain, names in expected.items()
        }
        for domain, contracts in declarations.items():
            assert all(contract["purpose"] and contract["version"] == 1 for contract in contracts.values())
            print(f"{domain}: {len(contracts)} contracts accepted", flush=True)

        # Providers register settings with the real Node domain. Cluster reads
        # authorized scheduling supply over its own Rust SDK connection.
        info = eventually(lambda: call("web", "get_info"),
                          lambda row: set(row["registered_settings_domains"]) == {"cluster", *PROVIDERS})
        assert info["bindings"]["http"]["port"] > 0, info
        call("cluster", "get_config_schema")
        call("cluster", "get_config")
        call("cluster", "set_config", data={"values": {"gitea_url": "http://127.0.0.1:1", "webhook_secret": "runnermeld-fixture-key"}})
        call("cluster", "register_provider", data={"provider_id": "provider_local"})
        call("cluster", "notify_provider_changed", data={"provider_id": "provider_local"})
        webhook = declarations["cluster"]["handle_gitea_webhook"]["messages"][0]["example"]["data"]
        assert call("cluster", "handle_gitea_webhook", data=webhook)["ignored"] is True
        matrix = call("cluster", "get_runner_matrix")
        assert matrix["unavailable_supply"] == [], matrix
        assert call("cluster", "get_resource_jobs", data={"resources": []}) == {"jobs": []}
        call("cluster", "get_web_view")
        assert call("cluster", "get_web_history") == {"jobs": [], "next_cursor": None}
        assert call("cluster", "reconcile")["reconciled"] is False  # No Gitea admin credential.

        for domain in PROVIDERS:
            call(domain, "get_config_schema")
            values = call(domain, "get_config")["values"]
            call(domain, "set_config", data={"values": {}})
            assert call(domain, "set_enabled", data={"enabled": values["enabled"]})["enabled"] == values["enabled"]
            call(domain, "reconcile")
            call(domain, "get_web_view")
            invalid = call(domain, "set_enabled", status="contract_invalid")
            assert invalid["field"] == "data", invalid
            old = call(domain, "get_config", "get_config", status="contract_invalid")
            assert old["field"] == "message_type", old

        # Direct Local reservations only use the isolated ledger. No Runner is launched.
        local = "provider_local"
        spec = call(local, "get_config")["values"]["spec_capacities"][0]["spec_id"]
        resource = call(local, "create_resource", data={
            "operation_id": "fixture-reserve", "client_ref": "fixture-client", "spec_id": spec,
        })["resource_id"]
        assert call(local, "acquire_access", data={"resource_id": resource})["access"]["protocol"] == "host"
        assert call(local, "release_resource", data={
            "operation_id": "fixture-release", "resource_id": resource,
        })["state"] == "released"

        opener = build_opener(ProxyHandler({}))

        def overview():
            with opener.open(f"http://127.0.0.1:{port}/api/overview", timeout=3) as response:
                return json.load(response)

        eventually(overview, lambda view: view["view_status"] == "complete"
                   and {row["provider_id"] for row in view["providers"]} == set(PROVIDERS))
        call(local, "set_enabled", data={"enabled": False})
        eventually(overview, lambda view: any(row["provider_id"] == local and not row["enabled"]
                                             for row in view["providers"]))
        call(local, "set_enabled", data={"enabled": True})
        print("Cluster, Provider and Web calls completed through Kernel IPC", flush=True)

        # Use the Cluster sender identity only inside this disposable kernel.
        control("detach", "cluster")
        control("detach", local)
        attach(local, sys.executable, ["-B", str(Path(__file__).resolve()), "--local-fixture"])
        eventually(lambda: routes(local), lambda got: set(got) == PROVIDER_HANDLERS)
        fixture_binary = directory / "unused-runner-fixture"
        fixture_binary.touch()
        # Both names are only capability inputs here. The fixture adapter
        # above handles each runtime operation without starting a process.
        call(local, "set_config", data={"values": {
            "runner_binary": str(fixture_binary), "runner_supervisor": str(fixture_binary),
        }})

        control("detach", "provider_circleci")
        attach("provider_circleci", sys.executable, ["-B", str(Path(__file__).resolve()), "--circleci-fixture"])
        eventually(lambda: routes("provider_circleci"), lambda got: set(got) == PROVIDER_HANDLERS)
        wire_file = directory / "wire-evidence.json"
        attach("cluster", sys.executable, ["-B", str(Path(__file__).resolve()), "--wire", str(wire_file)],
               env={"RUNNERMELD_FIXTURE_SPEC": spec})
        evidence = eventually(lambda: json.loads(wire_file.read_text()), bool)
        assert evidence["mixed"]["field"] == "version", evidence
        registered = routes("cluster")
        assert set(registered) == {"echo", "bad_result"}, registered
        assert registered["echo"]["purpose"] == "Echo an integer"
        declarations["cluster"] = registered
        assert call("cluster", "echo", status="contract_invalid")["field"] == "data"
        assert call("cluster", "echo", data={"value": 1}, params={"extra": True},
                    status="contract_invalid")["field"] == "params"
        assert call("cluster", "echo", data={"value": 1}) == {"value": 1, "delivered": 1}
        assert call("cluster", "bad_result", data={"value": 1},
                    status="response_contract_invalid")["field"] == "result"
        print("Raw IPC rejected both old formats and the entire mixed batch; checked request and result admission")
        print("All four supply replies, CircleCI admission fields, Web history and Local reserve/start/stop/release passed")
        exercise_a02(cluster, directory, db, attach, control, routes, declarations, call, spec)
    finally:
        kernel_process.terminate()
        kernel_process.wait(timeout=10)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kernel", type=Path)
    parser.add_argument("--cluster", type=Path)
    parser.add_argument("--python-path", action="append", type=Path, default=[])
    parser.add_argument("--wire", type=Path, help=argparse.SUPPRESS)
    parser.add_argument("--local-fixture", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--seed-a02", nargs=3, help=argparse.SUPPRESS)
    parser.add_argument("--circleci-fixture", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.wire:
        wire_fixture(args.wire)
        return
    if args.seed_a02:
        directory, url, spec = args.seed_a02
        seed_a02(Path(directory), url, spec)
        return
    if args.circleci_fixture:
        circleci_with_fixture_billing()
        return
    if args.local_fixture:
        local_with_fixture_adapter()
        return
    if not (args.kernel and args.cluster):
        parser.error("--kernel and --cluster are required")
    work = ROOT / ".runtime"
    work.mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="kernel-008-", dir=work) as directory:
        with tempfile.TemporaryFile(dir=directory) as log:
            try:
                probe(args.kernel.resolve(), args.cluster.resolve(),
                      [path.resolve() for path in args.python_path], Path(directory), log)
            except Exception:
                log.seek(0)
                print(log.read().decode(errors="replace"), file=sys.stderr)
                raise


if __name__ == "__main__":
    main()
