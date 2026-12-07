"""Historical v2 Kernel + Cluster smoke (requires a pre-cutover Cluster binary).

Runs the demand-free path and injects one matching queued job. No real
credentials, cloud API, production service or development database are used.
"""

import argparse
import ctypes
from contextlib import closing
import http.server
import json
import os
import pathlib
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import urllib.parse
import uuid

DRIVER = r"""
import asyncio, ctypes, json, os
from pathlib import Path
from atelier_sdk import AtelierDomain, DomainExecutionFailed

domain = AtelierDomain("provider_local")

def values(data):
    return [row.get("data", row) for row in data.get("items", [])]

slot = "fixture-host-slot"

async def spec(stage, occupied):
    await domain.storage_insert("spec:windows-x64", "spec", {"spec_id":"windows-x64",
        "enabled":True, "allocatable":stage=="healthy", "supply_stage":stage,
        "os":"windows", "arch":"x64", "capacity":64, "active_count":occupied})

@domain.handler("create_resource")
async def create_resource(msg):
    Path("slot-was-requested").touch()
    if not Path("accept-slot").exists():
        raise DomainExecutionFailed({"error":{"code":"capacity_unavailable","message":"fixture intentionally denies slots","retryable":True}})
    allocation = next(a for a in values(await domain.storage_query(domain="cluster", category="allocation", limit=20))
                      if a["allocation_id"] == msg.data["client_ref"])
    if Path("startup-intent-recovery").exists():
        assert allocation["session_phase"] == "releasing" and msg.data["operation_id"] == "fixture-create-authorized"
    else:
        assert allocation["session_phase"] == "requesting"
    async def grant():
        while (Path("withdraw-before-spawn").exists() or Path("late-slot").exists()) and not Path("grant-now").exists():
            await asyncio.sleep(.10)
        await domain.storage_insert("res:"+slot, "resource", {"resource_id":slot, "spec_id":"windows-x64",
            "client_ref":allocation["allocation_id"],"state":"ready"})
        await spec("healthy", 1)
        Path("grant-published").touch()
    if Path("late-slot").exists():
        asyncio.create_task(grant())
        raise DomainExecutionFailed({"error":{"code":"provider_outcome_unknown","message":"fixture loses create reply","retryable":True}})
    await grant()
    return {"resource_id":slot,"state":"ready"}

@domain.handler("acquire_access")
async def acquire_access(msg):
    assert msg.data["resource_id"] == slot
    return {"resource_id":slot,"state":"ready","access":{"protocol":"host"}}

@domain.handler("release_resource")
async def release_resource(msg):
    Path("release-rpc-called").touch()
    assert msg.data["resource_id"] == slot
    allocation = next(a for a in values(await domain.storage_query(domain="cluster", category="allocation", limit=20))
                      if a["resource_id"] == slot)
    assert allocation["session_phase"] == "releasing" and allocation["release_op_id"] == msg.data["operation_id"]
    if Path("daemon-was-started").exists():
        assert allocation["local_release_gate"] == "exit_observed", allocation
        # A Provider RPC is only allowed after the real fixture process has exited.
        pid = int(Path("daemon-was-started").read_text())
        kernel = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel.OpenProcess.restype = ctypes.c_void_p
        kernel.WaitForSingleObject.argtypes = (ctypes.c_void_p, ctypes.c_uint)
        kernel.CloseHandle.argtypes = (ctypes.c_void_p,)
        child = kernel.OpenProcess(0x100000, False, pid)
        if child:
            try:
                assert kernel.WaitForSingleObject(child, 0) == 0, "slot released while tracked daemon alive"
            finally:
                kernel.CloseHandle(child)
        else:
            assert ctypes.get_last_error() == 87, "could not check fixture daemon"
    else:
        assert allocation["local_release_gate"] == "never_spawned", allocation
    await domain.storage_insert("res:"+slot, "resource", {"resource_id":slot, "spec_id":"windows-x64",
        "client_ref":allocation["allocation_id"], "state":"released"})
    await spec("healthy" if Path("withdraw-before-spawn").exists() or Path("late-slot").exists() else "hard_limit", 0)
    Path("slot-released").touch()
    if Path("supervised-restart").exists():
        op = Path("release-op-proof")
        if not op.exists():
            op.write_text(msg.data["operation_id"])
            raise DomainExecutionFailed({"error":{"code":"provider_outcome_unknown",
                "message":"fixture loses the release receipt after applying it","retryable":True}})
        assert op.read_text() == msg.data["operation_id"], "release retried under a different operation ID"
        Path("release-replayed").touch()
    return {"resource_id":slot,"state":"released"}

async def call(target, data):
    return await domain.request(target, "SmokeProbe", data=data, timeout=125 if Path("accept-slot").exists() else 7)

async def rows_cluster():
    return values(await domain.storage_query(domain="cluster", category="allocation", limit=20))

async def run_probe():
    try:
        token = {"gitea_url": os.environ["RM_TEST_GITEA"],
                 "admin_api_token":"synthetic-read-token",
                 "default_registration_token":"synthetic-registration-token",
                 "allow_instance_token_lookup":True, "runner_binary": str(Path("register-stub.exe").resolve())}
        config_error = None
        for _ in range(5):
            try:
                await domain.request("cluster.set_config", "SetConfig", data={"values":token}, timeout=2)
                break
            except Exception as e:
                config_error = e
                await asyncio.sleep(.12)
        else:
            raise AssertionError(f"Could not seed Cluster configuration: {config_error}")
        idle = (await call("cluster.reconcile", {}))["data"]
        assert idle["status"] == "converged", idle
        assert idle["capacity_plan"]["matched_jobs"] == 0, idle
        assert "provider_local" in [t["provider_id"] for t in idle["capacity_plan"]["target_capacity"]], idle
        rows = await domain.storage_query(domain="cluster",category="runner",limit=20)
        assert rows.get("records", rows.get("rows",rows.get("items",[]))) == [], rows
        assert not Path("register-attempt").exists()
        Path("idle-pass").touch()
        for _ in range(140):
            await asyncio.sleep(.12)
            if Path("add-demand").exists():
                break
        else:
            raise AssertionError("Timed out before demand injection")
        if Path("startup-intent-recovery").exists():
            Path("ready-to-cut-cluster").touch()
            for _ in range(260):
                current = await rows_cluster()
                if len(current) == 2 and all(a["session_phase"] == "closed" for a in current):
                    break
                await asyncio.sleep(.10)
            else:
                raise AssertionError(current)
            untouched = next(a for a in current if not a["create_authorized"])
            replayed = next(a for a in current if a["create_authorized"])
            assert untouched["resource_id"] is None and untouched["release_op_id"] is None, untouched
            assert replayed["resource_id"] == slot and replayed["create_op_id"] == "fixture-create-authorized", replayed
            assert Path("cluster-restarted").exists() and Path("slot-released").exists(), current
            Path("result.json").write_text(json.dumps({"unauthorized_intent_closed_without_resource":True,
                                                       "authorized_intent_replayed_and_released":True}))
            return
        if Path("scope-rejected").exists():
            # Config authorization alone is not a scope proof.
            reply = (await call("cluster.reconcile", {}))["data"]
            assert "instance_token_mismatch" in reply["incomplete_actions"], reply
            assert not await rows_cluster() and not Path("slot-was-requested").exists(), reply
            Path("result.json").write_text(json.dumps({"mismatched_token_blocked_before_allocation":True}))
            return
        if Path("release-restart").exists():
            alloc_id = "alloc-recovered"
            local_id = "local-" + alloc_id
            resource = "fixture-host-slot"
            await domain.storage_insert("res:"+resource, "resource", {"resource_id":resource, "spec_id":"windows-x64",
                "client_ref":alloc_id, "state":"ready"})
            await spec("healthy", 1)
            reply = (await call("cluster.reconcile", {}))["data"]
            assert any(x == f"local_release_exit_unverified:{alloc_id}" for x in reply["incomplete_actions"]), reply
            # One independent recovery heartbeat must not turn the persisted stop
            # intent or a recovered resource identity into proof of process exit.
            await asyncio.sleep(6)
            found = values(await domain.storage_query(domain="cluster", category="allocation", limit=20))
            assert len(found) == 1, found
            entry = found[0]
            assert entry["runner_id"] == local_id and entry["session_phase"] == "releasing", entry
            assert entry["resource_id"] == resource and entry["release_op_id"] == "fixture-release", entry
            assert entry["local_release_gate"] == "stop_required" and not Path("release-rpc-called").exists(), entry
            Path("result.json").write_text(json.dumps({"interrupted_intent_held":True,"late_slot_bound":True,
                                                       "no_provider_release_rpc":True}))
            return
        if Path("withdraw-before-spawn").exists() or Path("late-slot").exists():
            await call("cluster.reconcile", {})
            if Path("late-slot").exists():
                # Persist withdrawal before a delayed create receipt can appear.
                for _ in range(75):
                    await asyncio.sleep(.10)
                    if Path("demand-withdrawn").exists():
                        break
                await call("cluster.reconcile", {})
                before = values(await domain.storage_query(domain="cluster", category="allocation", limit=20))
                assert len(before) == 1 and before[0]["session_phase"] == "releasing", before
                assert not before[0].get("resource_id") and not Path("slot-released").exists()
                Path("grant-now").touch()
            for _ in range(175):
                found = values(await domain.storage_query(domain="cluster", category="allocation", limit=20))
                if len(found) == 1 and found[0]["session_phase"] == "closed":
                    break
                await asyncio.sleep(.15)
            if not (len(found) == 1 and found[0]["session_phase"] == "closed"):
                data = await domain.storage_query(category="resource")
                raise AssertionError((found, data, Path("grant-published").exists()))
            assert Path("slot-released").exists() and found[0]["resource_id"] == slot
            assert not Path("register-attempt").exists() and not Path("daemon-was-started").exists()
            Path("result.json").write_text(json.dumps({"withdrawn_before_spawn":True,"late_receipt":Path("late-slot").exists()}))
            return
        if Path("accept-slot").exists():
            await call("cluster.reconcile", {})
            for _ in range(130):
                if Path("demand-withdrawn").exists():
                    break
                await asyncio.sleep(.15)
            else:
                raise AssertionError("Demand withdrawal was not injected")
            after = (await call("cluster.reconcile", {}))["data"]
            assert any(x.startswith("withdraw_release_pending:") for x in after["incomplete_actions"]), after
            for _ in range(100):
                if Path("native-graceful-signal").exists():
                    break
                await asyncio.sleep(.05)
            assert Path("native-graceful-signal").exists(), "native Ctrl-Break not observed"
            if Path("supervised-restart").exists():
                pending = await rows_cluster()
                assert pending[0]["local_release_gate"] == "graceful_stop_required", pending
                Path("unreceived-upstream-assignment").touch()
                assert not Path("slot-released").exists()
                # Persisted graceful stop must survive a Cluster restart and
                # remain occupied while the fixture is in its graceful wait.
                Path("ready-to-cut-cluster").touch()
                for _ in range(230):
                    if Path("cluster-restarted").exists():
                        break
                    await asyncio.sleep(.1)
                assert Path("cluster-restarted").exists(), "fixture did not restart Cluster"
                repeat = (await call("cluster.reconcile", {}))["data"]
                assert not Path("slot-released").exists(), repeat
                Path("finish-race").touch()
            for _ in range(80):
                try:
                    await call("cluster.reconcile", {})
                    found = await rows_cluster()
                    if len(found) == 1 and found[0]["session_phase"] == "closed":
                        break
                except Exception:
                    if not Path("supervised-restart").exists():
                        raise
                await asyncio.sleep(.1)
            assert len(found) == 1 and found[0]["session_phase"] == "closed" and Path("slot-released").exists(), found
            if Path("supervised-restart").exists():
                assert Path("release-replayed").exists(), "release receipt was not recovered"
                assert not found[0].get("assigned_gitea_job_id")
                assert not Path("remote-runner-deleted").exists(), "busy remote registration was deleted"
                assert values(await domain.storage_query(domain="cluster",category="pending_cleanup",limit=20))
            assert int(Path("native-graceful-signal").read_text()) == 1
            Path("result.json").write_text(json.dumps({"native_ctrl_break_observed":True,"ordinary_idle_released":True,
                "cluster_process_restarted":Path("cluster-restarted").exists(),
                "lost_release_ack_replayed":Path("release-replayed").exists(),
                "signal_count":int(Path("native-graceful-signal").read_text()),
                "closed_without_upstream_terminal":Path("unreceived-upstream-assignment").exists()}))
            return
        denied = (await call("cluster.reconcile", {}))["data"]
        assert denied["capacity_plan"]["matched_jobs"] == 1, denied
        rows = await domain.storage_query(domain="cluster",category="runner",limit=20)
        items = rows.get("records", rows.get("rows",rows.get("items",[])))
        assert not items, rows
        assert Path("slot-was-requested").exists(), denied
        assert not Path("register-attempt").exists(), denied
        assert not Path("daemon-was-started").exists(), denied
        assert any(x.startswith("allocation_create_rejected:") for x in denied["incomplete_actions"]), denied
        allocation = await domain.storage_query(domain="cluster", category="allocation", limit=20)
        rows = allocation.get("records", allocation.get("rows",allocation.get("items",[])))
        assert len(rows) == 1, allocation
        entry = rows[0].get("data",rows[0])
        assert entry["session_phase"] == "closed" and entry["resource_id"] is None, entry
        assert entry["runner_id"] == "local-" + entry["allocation_id"]
        Path("result.json").write_text(json.dumps({"idle":idle["status"],
            "identity_count":len(items),"slot_denied":denied["status"],"daemon_started":False}))
    except Exception as e:
        Path("result.json").write_text(json.dumps({"error":f"{type(e).__name__}: {e}"}))

async def on_start():
    Path("before-provider-storage").touch()
    await domain.storage_insert("state","provider_meta",{"enabled":True,"status":"ready"})
    await spec("healthy", 0)
    Path("after-provider-storage").touch()
    asyncio.create_task(run_probe())

asyncio.run(domain.run_async(on_start=on_start))
"""

class Gitea(http.server.BaseHTTPRequestHandler):
    count = 0
    pending = False
    root = None

    def log_message(self, *_):
        pass

    @classmethod
    def runner(cls):
        name_file = cls.root / "remote-runner-name"
        if not name_file.exists():
            return None
        if (cls.root / "remote-runner-deleted").exists():
            return None
        return {"id": 701, "name": name_file.read_text(), "status": "online" if (cls.root/"daemon-was-started").exists() and not (cls.root/"slot-released").exists() else "offline",
                "busy": (cls.root/"unreceived-upstream-assignment").exists(), "disabled": False, "ephemeral": True}

    def do_POST(self):
        if self.path != "/api/v1/admin/actions/runners/registration-token":
            self.send_error(404)
            return
        if self.headers.get("Authorization") != "token synthetic-read-token":
            self.send_error(403)
            return
        expected = "different-instance-credential" if (Gitea.root / "scope-rejected").exists() else "synthetic-registration-token"
        self.send_json({"token":expected})

    def do_DELETE(self):
        if not self.path.endswith("/actions/runners/701") or not Gitea.runner():
            self.send_error(404)
            return
        if Gitea.runner()["status"] != "offline":
            self.send_error(409)
            return
        (Gitea.root / "remote-runner-deleted").touch()
        self.send_response(204)
        self.end_headers()

    def do_GET(self):
        path = urllib.parse.urlsplit(self.path)
        if path.path.endswith("/actions/jobs"):
            Gitea.count += 1
            status = urllib.parse.parse_qs(path.query).get("status", [""])[0]
            if status == "in_progress" and (Gitea.root/"unreceived-upstream-assignment").exists():
                data = {"jobs":[{"id":99, "status":"in_progress", "labels":["windows-x64"],
                    "runner_id":701, "runner_name":(Gitea.root/"remote-runner-name").read_text(), "repository":{"full_name":"smoke/probe"}}]}
            else:
                data = {"jobs": [{"id": 1, "status": "queued", "labels": ["windows-x64"],
                                  "repository": {"full_name": "smoke/probe"}}]
                               if Gitea.pending and status == "queued" else []}
        elif path.path.endswith("/actions/runners"):
            data = {"runners": [Gitea.runner()] if Gitea.runner() else []}
        elif path.path.endswith("/actions/runners/701") and Gitea.runner():
            data = Gitea.runner()
        else:
            self.send_error(404)
            return
        self.send_json(data)

    def send_json(self, data):
        payload = json.dumps(data).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)


def wait_for(marker, result, seconds):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if marker.is_file():
            return
        if result.is_file():
            raise AssertionError(result.read_text())
        time.sleep(.12)
    raise TimeoutError(marker.name)


def main():
    opt = argparse.ArgumentParser(description=__doc__)
    opt.add_argument("--legacy-v2", required=True, action="store_true",
                     help="Confirm the supplied Cluster is built from the historical v2 commit, not current HEAD")
    opt.add_argument("--kernel", required=True, type=pathlib.Path)
    opt.add_argument("--cluster", required=True, type=pathlib.Path)
    opt.add_argument("--sdk-python", required=True, type=pathlib.Path)
    opt.add_argument("--work-root", required=True, type=pathlib.Path)
    modes = opt.add_mutually_exclusive_group()
    modes.add_argument("--unclaimed", action="store_true", help="Withdraw after daemon launch and before recorded claim")
    modes.add_argument("--before-spawn", action="store_true", help="Withdraw while waiting for Local admission")
    modes.add_argument("--late-slot", action="store_true", help="Lose create reply; grant slot after withdrawal intent")
    modes.add_argument("--release-restart", action="store_true", help="Recover a stop intent with no process handle and a late slot")
    modes.add_argument("--scope-rejected", action="store_true", help="Reject a configured token that differs from the instance token")
    modes.add_argument("--supervised-restart", action="store_true", help="Restart Cluster during an ordinary graceful stop, then replay a lost release receipt")
    modes.add_argument("--startup-intent-recovery", action="store_true", help="Recover pre-RPC and authorized Local creates after actual Cluster restart")
    args = opt.parse_args()
    if os.name != "nt":
        opt.error("this fixture requires Windows")
    with tempfile.TemporaryDirectory(prefix="runnermeld-idle-probe-", dir=args.work_root.resolve(strict=True)) as name, \
            http.server.ThreadingHTTPServer(("127.0.0.1", 0), Gitea) as gitea:
        threading.Thread(target=gitea.serve_forever, daemon=True).start()
        root = pathlib.Path(name)
        Gitea.root = root
        if args.unclaimed or args.supervised_restart or args.before_spawn or args.late_slot or args.startup_intent_recovery:
            (root / "accept-slot").touch()
        if args.before_spawn:
            (root / "withdraw-before-spawn").touch()
        if args.late_slot:
            (root / "late-slot").touch()
        if args.unclaimed or args.supervised_restart:
            (root / "allow-registration").touch()
        if args.supervised_restart:
            (root / "supervised-restart").touch()
        if args.release_restart:
            (root / "release-restart").touch()
        if args.startup_intent_recovery:
            (root / "startup-intent-recovery").touch()
        if args.scope_rejected:
            (root / "scope-rejected").touch()
        storage = root / "data"
        storage.mkdir()
        driver = root / "provider.py"
        driver.write_text(DRIVER, encoding="utf-8")
        stub = root / "register-stub.exe"
        stub_src = root / "register_stub.rs"
        stub_src.write_text(r"""
use std::sync::atomic::{AtomicUsize, Ordering};
static GRACEFUL: AtomicUsize = AtomicUsize::new(0);
#[link(name="kernel32")]
unsafe extern "system" {
    fn SetConsoleCtrlHandler(handler: Option<extern "system" fn(u32) -> i32>, add: i32) -> i32;
}
extern "system" fn handle(event: u32) -> i32 {
    if event == 1 {
        GRACEFUL.fetch_add(1, Ordering::SeqCst);
        return 1;
    }
    0
}
fn main() {
    let exe = std::env::current_exe().unwrap();
    let root = exe.parent().unwrap();
    let args: Vec<String> = std::env::args().collect();
    if args.get(1).map(String::as_str) == Some("daemon") {
        assert_ne!(unsafe { SetConsoleCtrlHandler(Some(handle), 1) }, 0);
        std::fs::write(root.join("daemon-was-started"), std::process::id().to_string()).unwrap();
        if root.join("accept-slot").exists() {
            for _ in 0..1200 {
                if root.join("exit-fixture-daemon").exists() { break; }
                let received = GRACEFUL.load(Ordering::SeqCst);
                if received > 0 {
                        let marker = root.join("native-graceful-signal");
                    if !marker.exists() || received > 1 {
                        std::fs::write(marker, received.to_string()).unwrap();
                    }
                    if !root.join("supervised-restart").exists() || root.join("finish-race").exists() {
                        std::process::exit(0);
                    }
                }
                std::thread::sleep(std::time::Duration::from_millis(100));
            }
        }
        std::process::exit(12);
    }
    assert_eq!(args.get(1).map(String::as_str), Some("register"));
    std::fs::write(root.join("register-attempt"), b"1").unwrap();
    if !root.join("allow-registration").exists() { std::process::exit(9); }
    let name = &args[args.iter().position(|x| x == "--name").unwrap()+1];
    let url = &args[args.iter().position(|x| x == "--instance").unwrap()+1];
    let identity = format!(r#"{{"id":701,"name":"{}","address":"{}","token":"synthetic"}}"#, name,url);
    std::fs::write(".runner", identity).unwrap();
    std::fs::write(root.join("remote-runner-name"), name).unwrap();
}
""", encoding="utf-8")
        subprocess.run(["rustc", str(stub_src), "-o", str(stub)], check=True)
        cluster_bin = str(args.cluster.resolve(strict=True))
        launcher = root / "cluster_launcher.py"
        launcher.write_text(
            "import pathlib, subprocess, sys\n"
            "child = subprocess.Popen([sys.argv[1]], creationflags=subprocess.CREATE_NO_WINDOW)\n"
            "p = pathlib.Path('cluster-pid'); tmp = p.with_suffix('.tmp')\n"
            "tmp.write_text(str(child.pid)); tmp.replace(p)\n"
            "raise SystemExit(child.wait())\n", encoding="utf-8")
        restart = args.supervised_restart or args.startup_intent_recovery
        manifest = {
            "db_path": str(storage / "test.db"), "project_root": str(storage),
            "domains": [
                {"domain_id": "cluster", "command": sys.executable if restart else cluster_bin,
                 "args": [str(launcher), cluster_bin] if restart else [],
                 "working_dir": str(root), "auto_restart": restart,
                 "env": {"RUNNERMELD_CLUSTER_RUNTIME_DIR": str(root / "runtime")}},
                {"domain_id": "provider_local", "command": sys.executable, "args": [str(driver)],
                 "working_dir": str(root), "auto_restart": False,
                 "env": {"PYTHONPATH": str(args.sdk_python.resolve(strict=True)),
                         "RM_TEST_GITEA": f"http://127.0.0.1:{gitea.server_port}"}},
            ],
        }
        boot = root / "boot.json"
        boot.write_text(json.dumps(manifest), encoding="utf-8")
        result = root / "result.json"
        log = root / "kernel.log"
        with log.open("wb") as stream:
            kernel = subprocess.Popen([str(args.kernel.resolve(strict=True)), "--config", str(boot), "--headless"],
                                      cwd=root, stdout=stream, stderr=stream)
        try:
            wait_for(root / "idle-pass", result, 20)
            before_idle_wait = Gitea.count
            time.sleep(6)
            assert Gitea.count == before_idle_wait, "idle interval polled Gitea jobs"
            if args.release_restart:
                # Install only in the disposable fixture DB, just as if an old
                # Cluster exited between persisting intent and stopping its child.
                row = {"allocation_id":"alloc-recovered", "runner_id":"local-alloc-recovered",
                       "provider_id":"provider_local", "spec_id":"windows-x64", "resource_id":None,
                       "gitea_url":f"http://127.0.0.1:{gitea.server_port}", "gitea_runner_name":"rm-local-alloc-recovered",
                       "local_spawn_granted":True, "local_release_gate":"stop_required",
                       "create_op_id":"fixture-create", "release_op_id":"fixture-release",
                       "session_phase":"releasing", "started_at":"2026-12-07T00:00:00Z"}
                now = int(time.time() * 1000)
                with closing(sqlite3.connect(storage / "test.db")) as ledger:
                    ledger.execute("INSERT INTO store_cluster VALUES (?,?,?,?,?,?,?,?)",
                                   ("alloc:alloc-recovered", "fixture", "allocation", "fixture", "{}", json.dumps(row), now, now))
                    ledger.commit()
            elif args.startup_intent_recovery:
                now = int(time.time() * 1000)
                with closing(sqlite3.connect(storage / "test.db")) as ledger:
                    for authorized in (False, True):
                        aid = f"alloc-{uuid.uuid4()}"
                        row = {"allocation_id":aid, "runner_id":f"local-{aid}", "provider_id":"provider_local",
                               "spec_id":"windows-x64", "resource_id":None, "local_spawn_granted":False,
                               "gitea_url":f"http://127.0.0.1:{gitea.server_port}", "gitea_runner_name":f"rm-local-{aid}",
                               "create_authorized":authorized, "create_op_id":"fixture-create-authorized" if authorized else "fixture-no-create",
                               "session_phase":"requesting", "started_at":"2026-12-07T00:00:00Z"}
                        ledger.execute("INSERT INTO store_cluster VALUES (?,?,?,?,?,?,?,?)",
                                       (f"alloc:{aid}", "fixture", "allocation", "fixture", "{}", json.dumps(row), now, now))
                    ledger.commit()
            else:
                Gitea.pending = True
            (root / "add-demand").touch()
            if args.unclaimed or args.supervised_restart:
                wait_for(root / "daemon-was-started", result, 155)
                Gitea.pending = False
                (root / "demand-withdrawn").touch()
            if args.before_spawn or args.late_slot:
                wait_for(root / "slot-was-requested", result, 14)
                Gitea.pending = False
                (root / "demand-withdrawn").touch()
                if args.before_spawn:
                    (root / "grant-now").touch()
            if restart:
                wait_for(root / "ready-to-cut-cluster", result, 22)
                # Only the isolated Cluster process from our launcher, never
                # Kernel, supervisor, Provider, or a production process.
                pid_file = root / "cluster-pid"
                old_pid = int(pid_file.read_text())
                os.kill(old_pid, 15)
                deadline = time.monotonic() + 18
                while int(pid_file.read_text()) == old_pid and time.monotonic() < deadline:
                    time.sleep(.2)
                assert int(pid_file.read_text()) != old_pid, "Cluster PID did not change"
                if args.supervised_restart:
                    assert not (root / "release-rpc-called").exists(), "slot released during Cluster crash"
                    native = int((root / "daemon-was-started").read_text())
                    k = ctypes.WinDLL("kernel32", use_last_error=True)
                    k.OpenProcess.restype = ctypes.c_void_p
                    k.WaitForSingleObject.argtypes = (ctypes.c_void_p, ctypes.c_uint)
                    k.CloseHandle.argtypes = (ctypes.c_void_p,)
                    handle = k.OpenProcess(0x100000, False, native)
                    assert handle, "native child did not survive Cluster crash"
                    try:
                        assert k.WaitForSingleObject(handle, 0) == 0x102, "native child unexpectedly exited"
                    finally:
                        k.CloseHandle(handle)
                (root / "cluster-restarted").touch()
            wait_for(result, result, 35)
            report = json.loads(result.read_text())
            assert "error" not in report, report
            print("Verified:", report, "; zero periodic Gitea queue reads while idle")
        except Exception:
            print(log.read_text(errors="replace")[-5000:], file=sys.stderr)
            print("fixture markers:", sorted(x.name for x in root.iterdir()), file=sys.stderr)
            with closing(sqlite3.connect(storage / "test.db")) as ledger:
                for entry in ledger.execute("select component,message from hub_logs order by id desc limit 14"):
                    print(entry, file=sys.stderr)
            raise
        finally:
            (root / "exit-fixture-daemon").touch()
            if kernel.poll() is None:
                api = ctypes.WinDLL("kernel32",use_last_error=True)
                api.OpenEventW.argtypes=(ctypes.c_uint,ctypes.c_int,ctypes.c_wchar_p)
                api.OpenEventW.restype=ctypes.c_void_p
                api.SetEvent.argtypes=(ctypes.c_void_p,)
                api.CloseHandle.argtypes=(ctypes.c_void_p,)
                event=api.OpenEventW(0x2,0,rf"Local\AtelierKernelShutdown-{kernel.pid}")
                if event:
                    api.SetEvent(event)
                    api.CloseHandle(event)
                else:
                    kernel.terminate()
            try:
                kernel.wait(timeout=5)
            except subprocess.TimeoutExpired:
                kernel.kill()
                kernel.wait()
            gitea.shutdown()


if __name__ == "__main__":
    main()

