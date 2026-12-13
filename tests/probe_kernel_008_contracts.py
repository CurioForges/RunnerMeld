"""Exercise RunnerMeld's real registrations against an isolated Kernel v0.0.8."""
from __future__ import annotations

import argparse
import asyncio
from contextlib import contextmanager
from copy import deepcopy
from itertools import count
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock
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
    runner = SimpleNamespace(
        register=AsyncMock(), identity=AsyncMock(return_value=73),
        prepare_launch=AsyncMock(), launch=AsyncMock(),
        inspect=AsyncMock(return_value=RunnerFact("exited")), finish_identity_cleanup=AsyncMock(),
    )
    provider.managed.adapter = SimpleNamespace(
        open_resource=lambda _config, _resource: runner,
        lookup_runner=AsyncMock(return_value={"busy": False, "status": "offline"}),
        release_compute=AsyncMock(return_value=True), delete_runner=AsyncMock(),
    )
    asyncio.run(domain.run_async(on_start=_on_start, on_close=_on_close))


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
        print("All four supply replies, Web history reload and Local managed reserve/start/stop/release passed")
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
    args = parser.parse_args()
    if args.wire:
        wire_fixture(args.wire)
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
