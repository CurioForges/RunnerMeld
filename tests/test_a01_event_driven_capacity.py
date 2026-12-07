"""A01 Event-Driven Global Capacity Management E2E & Fault-Injection Suite.

Runs against the real compiled `atelier-kernel.exe` + real compiled Rust
`runnermeld-cluster.exe` + multi-provider domains (`provider_cnb`, `provider_circleci`,
`provider_local`) + stateful HTTP Mock Gitea CE, verifying:
  1. Zero steady-state 5-second Gitea queue polling when idle.
  2. Gitea System Webhook HMAC-SHA256 verification (401 invalid, 200 ignored, 202 accepted).
  3. Global capacity solver quota utilization prioritization (high remaining + soon reset
     cloud quota beats lower cloud quota and non-expiring local slots).
  4. Capacity-driven cloud provisioning with ZERO expected `gitea_job_id` pre-binding
     (`gitea_job_id is None`, `{runner_name}-{alloc_id}`) and burst Webhook coalescing.
  5. Unified on-demand Local Runner lifecycle: 0 hot standby at rest, starts + resumes on
     queued demand, immediately pauses + re-verifies + stops when demand disappears.
  6. Gitea API 500 fault injection fails closed (`reconciled: false`, no erroneous scale-down).
"""

from __future__ import annotations

import contextlib
import hashlib
import hmac
import http.server
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
KERNEL = ROOT / ".runtime" / "kernel" / "atelier-kernel.exe"
CLUSTER = Path(os.environ.get("RM_TEST_LEGACY_CLUSTER", ROOT / "src" / "cluster" / "target" / "debug" / "runnermeld-cluster.exe"))
WHEEL = ROOT / ".runtime" / "sdk" / "python" / "atelier_sdk-0.0.4-py3-none-any.whl"
UV_PY = Path(r"C:\Users\Hurca\AppData\Roaming\uv\python\cpython-3.13-windows-x86_64-none\python.exe")
PYTHON_BIN = str(UV_PY) if UV_PY.exists() else sys.executable
PY_ENV_PATH = f"{ROOT / 'src'};{WHEEL}"
WEBHOOK_SECRET = "a01-test-webhook-secret"


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def wait_for(fn, desc: str, timeout: float = 15.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            v = fn()
            if v:
                return v
        except Exception:
            pass
        time.sleep(0.15)
    raise AssertionError(f"TIMEOUT waiting for: {desc}")


def http_invoke(port: int, domain: str, action: str, payload: dict | None = None) -> tuple[int, dict]:
    url = f"http://127.0.0.1:{port}/atelier/{domain}/{action}"
    data = json.dumps(payload or {}).encode("utf-8")
    req = urllib.request.Request(url, data=data, headers={"Content-Type": "application/json"}, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        raw = e.read().decode("utf-8", errors="replace")
        try:
            return e.code, json.loads(raw)
        except Exception:
            return e.code, {"raw": raw}


def extract_records(res: dict) -> list[dict]:
    data = res.get("data", res)
    return data.get("records", data.get("rows", data.get("items", [])))


PROVIDER_SOURCE = r'''
import asyncio, json, sys
from pathlib import Path
from atelier_sdk import AtelierDomain

cfg = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
did = cfg["provider_id"]
d = AtelierDomain(did)

@d.handler("ping")
async def ping(msg):
    return {"ok": True}

@d.handler("create_resource")
async def create_resource(msg):
    op_id = msg.data.get("operation_id", "op")
    res_id = f"res-{did}-{op_id[-8:]}"
    await d.storage_insert(
        f"res:{res_id}",
        "resource",
        {"resource_id": res_id, "state": "ready", "client_ref": msg.data.get("client_ref")},
        upsert=True,
    )
    Path(f"{did}_created.jsonl").open("a", encoding="utf-8").write(
        json.dumps({"resource_id": res_id, "spec_id": msg.data.get("spec_id"), "startup_env": msg.data.get("startup_env")}) + "\n"
    )
    return {"resource_id": res_id, "state": "ready"}

@d.handler("release_resource")
async def release_resource(msg):
    rid = msg.data["resource_id"]
    await d.storage_insert(f"res:{rid}", "resource", {"resource_id": rid, "state": "released"}, upsert=True)
    return {"resource_id": rid, "state": "released"}

@d.handler("query_cluster")
async def query_cluster(msg):
    return await d.storage_query(domain="cluster", category=msg.data.get("category"), limit=200)

async def on_start():
    await d.storage_insert("state", "provider_meta", cfg["meta"], upsert=True)
    for sp in cfg["specs"]:
        await d.storage_insert(f"spec:{sp['spec_id']}", "spec", sp, upsert=True)
    if cfg.get("quota"):
        await d.storage_insert("current", "quota", cfg["quota"], upsert=True)
    Path(f"{did}.ready").touch()

asyncio.run(d.run_async(on_start=on_start))
'''

SEED_SOURCE = r'''
import asyncio, json, sys
from pathlib import Path
from atelier_sdk import AtelierDomain

d = AtelierDomain("cluster")
@d.handler("ping")
async def ping(msg):
    return {"ok": True}

async def on_start():
    cfg = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
    await d.storage_insert("global", "config", cfg, upsert=True)
    Path("seed.ready").touch()

asyncio.run(d.run_async(on_start=on_start))
'''

FAKE_ACT_RUNNER_PY = r'''
import json, sys, time
from pathlib import Path

args = sys.argv[1:]
if args and args[0] == "register":
    url = ""
    name = ""
    i = 1
    while i < len(args):
        if args[i] == "--instance" and i + 1 < len(args):
            url = args[i + 1]
            i += 2
        elif args[i] == "--name" and i + 1 < len(args):
            name = args[i + 1]
            i += 2
        else:
            i += 1
    Path(".runner").write_text(
        json.dumps({"id": 701, "name": name, "address": url, "token": "stub-tok"}),
        encoding="utf-8",
    )
    sys.exit(0)
elif args and args[0] == "daemon":
    print('level=info msg="Starting runner daemon"', flush=True)
    while True:
        time.sleep(1.0)
sys.exit(1)
'''


class StatefulMockGiteaCE:
    def __init__(self):
        self.fail_status = 200
        self.queued_jobs: list[dict] = []
        self.in_progress_jobs: list[dict] = []
        self.runners: list[dict] = [
            {
                "id": 701,
                "name": "rm-runner-local-windows-x64-01",
                "status": "online",
                "busy": False,
                "disabled": False,
                "labels": [{"id": 1, "name": "windows"}, {"id": 2, "name": "windows-x64"}],
            }
        ]
        self.jobs_calls = 0
        self.patch_calls: list[tuple[int, bool]] = []

    def make_handler(self):
        state = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def log_message(self, fmt, *args):
                pass

            def do_GET(self):
                if state.fail_status != 200:
                    self.send_response(state.fail_status)
                    self.end_headers()
                    self.wfile.write(b'{"message":"injected gitea error"}')
                    return
                if self.path.startswith("/api/v1/admin/actions/jobs"):
                    state.jobs_calls += 1
                    if "status=queued" in self.path:
                        jobs = state.queued_jobs
                    elif "status=in_progress" in self.path:
                        jobs = state.in_progress_jobs
                    else:
                        jobs = state.queued_jobs + state.in_progress_jobs
                    body = json.dumps({"jobs": jobs, "total_count": len(jobs)}).encode("utf-8")
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.end_headers()
                    self.wfile.write(body)
                    return
                if self.path.startswith("/api/v1/admin/actions/runners"):
                    body = json.dumps({"runners": state.runners, "total_count": len(state.runners)}).encode("utf-8")
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.end_headers()
                    self.wfile.write(body)
                    return
                self.send_response(404)
                self.end_headers()

            def do_PATCH(self):
                prefix = "/api/v1/admin/actions/runners/"
                if self.path.startswith(prefix):
                    rid = int(self.path[len(prefix):].split("?")[0])
                    raw = self.rfile.read(int(self.headers.get("Content-Length", "0")))
                    body = json.loads(raw.decode("utf-8"))
                    disabled = bool(body.get("disabled"))
                    state.patch_calls.append((rid, disabled))
                    for r in state.runners:
                        if r["id"] == rid:
                            r["disabled"] = disabled
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.end_headers()
                    self.wfile.write(json.dumps({"id": rid, "disabled": disabled}).encode("utf-8"))
                    return
                self.send_response(404)
                self.end_headers()

        return Handler


@unittest.skipUnless(os.environ.get("RM_TEST_LEGACY_V2") == "1",
                     "pre-cutover v2 reference only; use probe_cluster_ce_windows.py for provider-owned runtime")
@unittest.skipUnless(
    os.name == "nt" and KERNEL.exists() and CLUSTER.exists() and shutil.which("rustc"),
    "Requires Windows compiled atelier-kernel, runnermeld-cluster, and rustc",
)
class TestA01EventDrivenCapacity(unittest.TestCase):
    def test_event_driven_webhook_global_solver_and_on_demand_lifecycle(self):
        tmp_parent = ROOT / ".runtime" / "run"
        tmp_parent.mkdir(parents=True, exist_ok=True)
        mock_gitea = StatefulMockGiteaCE()

        with tempfile.TemporaryDirectory(prefix="runnermeld-a01-e2e-", dir=tmp_parent) as tmp, \
             http.server.ThreadingHTTPServer(("127.0.0.1", 0), mock_gitea.make_handler()) as gitea_srv:
            threading.Thread(target=gitea_srv.serve_forever, daemon=True).start()
            gitea_url = f"http://127.0.0.1:{gitea_srv.server_port}"
            path = Path(tmp)
            cluster_rt = path / "cluster_rt"
            cluster_rt.mkdir(parents=True, exist_ok=True)

            (path / "provider.py").write_text(PROVIDER_SOURCE, encoding="utf-8")
            (path / "seed.py").write_text(SEED_SOURCE, encoding="utf-8")

            fake_py = path / "fake_act_runner.py"
            fake_py.write_text(FAKE_ACT_RUNNER_PY, encoding="utf-8")
            fake_cmd = path / "fake_act_runner.cmd"
            fake_cmd.write_text(f'@echo off\r\n"{PYTHON_BIN}" -u "{fake_py}" %*\r\n', encoding="utf-8")

            stub_bin = path / "stub_bin"
            stub_bin.mkdir(parents=True, exist_ok=True)
            stub_rs = stub_bin / "stub_python.rs"
            stub_rs.write_text(
                'use std::io::Read;\n'
                'fn main() {\n'
                '    let mut buf = String::new();\n'
                '    let _ = std::io::stdin().read_to_string(&mut buf);\n'
                '    let path = std::env::var("PATH").unwrap_or_default().replace("\\\\", "\\\\\\\\");\n'
                '    println!("{{\\"path\\":\\"{path}\\",\\"pythonpath\\":null,\\"profile\\":\\"runnermeld-base-v2\\"}}");\n'
                '}\n',
                encoding="utf-8",
            )
            subprocess.run(["rustc", str(stub_rs), "-o", str(stub_bin / "python.exe")], check=True)

            clean_path = ";".join(
                [str(stub_bin)]
                + [
                    p
                    for p in os.environ.get("PATH", "").split(";")
                    if "windowsapps" not in p.lower() and "python" not in p.lower()
                ]
            )
            clean_env = dict(os.environ)
            clean_env["PATH"] = clean_path

            now_dt = datetime.now(timezone.utc)
            soon_reset = (now_dt + timedelta(days=5)).isoformat().replace("+00:00", "Z")
            later_reset = (now_dt + timedelta(days=28)).isoformat().replace("+00:00", "Z")

            cnb_cfg = {
                "provider_id": "provider_cnb",
                "meta": {"enabled": True, "status": "ready", "display_name": "CNB"},
                "specs": [{
                    "spec_id": "linux-x64", "os": "linux", "arch": "x64",
                    "enabled": True, "allocatable": True, "supply_stage": "healthy", "capacity": 2, "active_count": 0,
                }],
                "quota": {
                    "status": "authoritative",
                    "dimensions": [{
                        "name": "dev_cpu_core_hours", "limit": 1600, "remaining": 1500,
                        "hard_limit_remaining": 10, "reset_at": soon_reset, "spec_ids": ["linux-x64"],
                    }],
                },
            }
            cci_cfg = {
                "provider_id": "provider_circleci",
                "meta": {"enabled": True, "status": "ready", "display_name": "CircleCI"},
                "specs": [{
                    "spec_id": "linux-x64", "os": "linux", "arch": "x64",
                    "enabled": True, "allocatable": True, "supply_stage": "healthy", "capacity": 2, "active_count": 0,
                }],
                "quota": {
                    "status": "authoritative",
                    "dimensions": [{
                        "name": "circleci_credits", "limit": 30000, "remaining": 3000,
                        "hard_limit_remaining": 600, "reset_at": later_reset, "spec_ids": ["linux-x64"],
                    }],
                },
            }
            local_cfg = {
                "provider_id": "provider_local",
                "meta": {"enabled": True, "status": "ready", "display_name": "Local"},
                "specs": [{
                    "spec_id": "windows-x64", "os": "windows", "arch": "x64",
                    "enabled": True, "allocatable": True, "supply_stage": "healthy", "capacity": 1, "active_count": 0,
                }],
                "quota": {
                    "status": "authoritative",
                    "dimensions": [{
                        "name": "local_concurrency_slots", "limit": 1, "remaining": 1,
                        "hard_limit_remaining": -1, "reset_at": None, "spec_ids": ["windows-x64"],
                    }],
                },
            }
            for name, obj in (("cnb.json", cnb_cfg), ("cci.json", cci_cfg), ("local.json", local_cfg)):
                (path / name).write_text(json.dumps(obj), encoding="utf-8")

            seed_cfg = {
                "gitea_url": gitea_url,
                "default_registration_token": "test-reg-token",
                "admin_api_token": "test-admin-token",
                "webhook_secret": WEBHOOK_SECRET,
                "runner_mode": "native",
                "runner_binary": str(fake_cmd),
                "default_acquire_timeout_seconds": 300,
                "default_max_exec_seconds": 7200,
                "reconcile_interval_seconds": 300,
            }
            (path / "seed.json").write_text(json.dumps(seed_cfg), encoding="utf-8")

            http_port = free_port()
            pipe = "runnermeld-a01-" + uuid.uuid4().hex
            cmd = [
                str(KERNEL), "--control-pipe", pipe,
                "--http-listen", f"127.0.0.1:{http_port}",
                "--db", str(path / "kernel.db"),
                "--root", str(path / "data"),
            ]
            with (path / "kernel.log").open("wb") as out:
                kernel = subprocess.Popen(cmd, stdout=out, stderr=out, cwd=path, env=clean_env)

            try:
                with contextlib.ExitStack() as stack:
                    conn = stack.enter_context(wait_for(lambda: open(r"\\.\pipe\\" + pipe, "r+b", buffering=0), "control pipe"))
                    ident = 0

                    def control(op, **params):
                        nonlocal ident
                        ident += 1
                        conn.write((json.dumps({"op": op, "id": ident, **params}) + "\n").encode())
                        resp = json.loads(conn.readline())
                        assert resp["id"] == ident and resp["ok"], resp
                        return resp

                    def attach(domain_id, command, args, env=None):
                        control("attach", spec={
                            "domain_id": domain_id, "command": command, "args": args,
                            "working_dir": tmp, "env": env or {"PYTHONPATH": PY_ENV_PATH}, "auto_restart": False,
                        })

                    control("hello")
                    attach("cluster", PYTHON_BIN, ["-u", "seed.py", str(path / "seed.json")])
                    wait_for((path / "seed.ready").exists, "seed ready")
                    control("detach", domain="cluster")

                    for pid, fn in (("provider_cnb", "cnb.json"), ("provider_circleci", "cci.json"), ("provider_local", "local.json")):
                        attach(pid, PYTHON_BIN, ["-u", "provider.py", str(path / fn)])
                        wait_for((path / f"{pid}.ready").exists, f"{pid} ready")

                    attach("cluster", str(CLUSTER), [], env={
                        "PATH": clean_path, "TMP": tmp, "TEMP": tmp,
                        "SYSTEMROOT": os.environ.get("SYSTEMROOT", r"C:\Windows"),
                        "COMSPEC": os.environ.get("COMSPEC", r"C:\Windows\System32\cmd.exe"),
                        "PATHEXT": os.environ.get("PATHEXT", ".COM;.EXE;.BAT;.CMD"),
                        "RUNNERMELD_CLUSTER_RUNTIME_DIR": str(cluster_rt),
                    })
                    wait_for(lambda: http_invoke(http_port, "cluster", "get_config")[1].get("status") == "completed", "cluster ready")

                    # Initial reconcile with 0 queued jobs -> local runner registered & stopped (0 hot standby!)
                    _, r0 = http_invoke(http_port, "cluster", "reconcile", {})
                    self.assertTrue(r0["data"]["reconciled"], r0)
                    _, q0 = http_invoke(http_port, "provider_cnb", "query_cluster", {"category": "runner"})
                    r_map = {r.get("data", r).get("runner_id"): r.get("data", r) for r in extract_records(q0)}
                    local_r = r_map["runner-local-windows-x64-01"]
                    self.assertEqual(local_r["registration_state"], "registered")
                    self.assertEqual(local_r["daemon_state"], "offline")  # 0 hot standby!

                    # 1. Verify ZERO steady-state 5-second Gitea queue polling!
                    # Let startup observer/reconcile burst settle, then verify 0 Gitea jobs queries over >6s idle.
                    time.sleep(1.0)
                    calls_idle_start = mock_gitea.jobs_calls
                    time.sleep(6.2)
                    self.assertEqual(
                        mock_gitea.jobs_calls,
                        calls_idle_start,
                        "A01 VIOLATION: steady-state idle MUST NOT poll Gitea jobs every 5s!",
                    )

                    # 2. Webhook HMAC verification (invalid -> unauthorized, push -> ignored)
                    raw_body = json.dumps({"action": "queued", "workflow_job": {"id": 101}})
                    _, wh_bad = http_invoke(http_port, "cluster", "handle_gitea_webhook", {
                        "event": "workflow_job", "delivery_id": "d-bad", "signature": "00" * 32, "raw_body": raw_body,
                    })
                    self.assertEqual(wh_bad["status"], "execution_failed")
                    self.assertEqual(wh_bad["data"]["error"]["code"], "unauthorized")

                    valid_sig = hmac.new(WEBHOOK_SECRET.encode(), raw_body.encode(), hashlib.sha256).hexdigest()
                    _, wh_ign = http_invoke(http_port, "cluster", "handle_gitea_webhook", {
                        "event": "push", "delivery_id": "d-ign", "signature": valid_sig, "raw_body": raw_body,
                    })
                    self.assertEqual(wh_ign["status"], "completed")
                    self.assertTrue(wh_ign["data"]["ignored"])

                    # 3 & 4. Enqueue 1 linux-x64 job + fire burst of 10 identical valid webhooks
                    # -> CNB (high remaining + soon reset) wins over CircleCI; NO gitea_job_id binding; NO duplicates!
                    mock_gitea.queued_jobs = [{
                        "id": 101, "name": "build-linux", "labels": ["linux-x64"], "status": "queued",
                        "url": f"{gitea_url}/api/v1/repos/Atelier/RunnerMeld/actions/jobs/101",
                    }]
                    for i in range(10):
                        _, wh_ok = http_invoke(http_port, "cluster", "handle_gitea_webhook", {
                            "event": "workflow_job", "delivery_id": f"d-burst-{i}", "signature": valid_sig, "raw_body": raw_body,
                        })
                        self.assertTrue(wh_ok["data"]["accepted"])

                    wait_for(lambda: (path / "provider_cnb_created.jsonl").exists(), "CNB cloud runner provisioned")
                    time.sleep(0.5)
                    cnb_lines = (path / "provider_cnb_created.jsonl").read_text(encoding="utf-8").splitlines()
                    self.assertEqual(len(cnb_lines), 1, f"Burst webhooks caused duplicate cloud provisioning: {cnb_lines}")
                    self.assertFalse((path / "provider_circleci_created.jsonl").exists(), "Lower-priority CircleCI should not be selected")

                    _, q_allocs = http_invoke(http_port, "provider_cnb", "query_cluster", {"category": "allocation"})
                    allocs = [r.get("data", r) for r in extract_records(q_allocs)]
                    self.assertEqual(len(allocs), 1)
                    self.assertIsNone(allocs[0].get("gitea_job_id"), "A01: new allocation MUST NOT pre-bind gitea_job_id!")
                    self.assertNotIn("-j101-", allocs[0].get("gitea_runner_name", ""))
                    self.assertIn("-alloc-", allocs[0].get("gitea_runner_name", ""))

                    # 5. On-demand Local Runner start -> Gitea 500 fault protection -> zero-demand immediate safe stop
                    mock_gitea.queued_jobs = [{
                        "id": 102, "name": "build-win", "labels": ["windows-x64"], "status": "queued",
                        "url": f"{gitea_url}/api/v1/repos/Atelier/RunnerMeld/actions/jobs/102",
                    }]
                    _, r_win = http_invoke(http_port, "cluster", "reconcile", {})
                    self.assertTrue(r_win["data"]["reconciled"], r_win)
                    _, q_win = http_invoke(http_port, "provider_cnb", "query_cluster", {"category": "runner"})
                    r_win_map = {r.get("data", r).get("runner_id"): r.get("data", r) for r in extract_records(q_win)}
                    self.assertEqual(r_win_map["runner-local-windows-x64-01"]["daemon_state"], "online_idle")

                    # 6. Fault injection: Gitea 500 while local runner is online -> reconciled=False & MUST NOT stop runner!
                    mock_gitea.fail_status = 500
                    _, r_500 = http_invoke(http_port, "cluster", "reconcile", {})
                    self.assertFalse(r_500["data"]["reconciled"])
                    self.assertIn("gitea_authority_snapshot_failed", r_500["data"]["incomplete_actions"])
                    _, q_500 = http_invoke(http_port, "provider_cnb", "query_cluster", {"category": "runner"})
                    r_500_map = {r.get("data", r).get("runner_id"): r.get("data", r) for r in extract_records(q_500)}
                    self.assertEqual(r_500_map["runner-local-windows-x64-01"]["daemon_state"], "online_idle")

                    # Clear demand & recover Gitea -> local runner paused via PATCH & immediately stopped (0 hot standby!)
                    mock_gitea.fail_status = 200
                    mock_gitea.queued_jobs = []
                    _, r_stop = http_invoke(http_port, "cluster", "reconcile", {})
                    self.assertTrue(r_stop["data"]["reconciled"], r_stop)
                    self.assertIn((701, True), mock_gitea.patch_calls, "Expected PATCH disabled=true before stopping local daemon")
                    _, q_stop = http_invoke(http_port, "provider_cnb", "query_cluster", {"category": "runner"})
                    r_stop_map = {r.get("data", r).get("runner_id"): r.get("data", r) for r in extract_records(q_stop)}
                    self.assertEqual(r_stop_map["runner-local-windows-x64-01"]["daemon_state"], "offline")
            finally:
                gitea_srv.shutdown()
                kernel.terminate()
                try:
                    kernel.wait(timeout=5)
                except Exception:
                    kernel.kill()


if __name__ == "__main__":
    unittest.main()
