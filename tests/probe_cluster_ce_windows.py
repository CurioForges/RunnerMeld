"""Real Windows Kernel, Cluster, Gitea CE and native Runner integration probe.

Uses a disposable loopback-only Gitea instance, synthetic host job, and a
controlled Local Provider. Never uses production credentials or a cloud slot.
Use verified Gitea and act_runner binaries with the debug Cluster under test.
"""
import argparse
from contextlib import closing
import ctypes
import base64
import json
import os
import pathlib
import secrets
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request


options = argparse.ArgumentParser(description=__doc__)
options.add_argument("--gitea", type=pathlib.Path, required=True)
options.add_argument("--runner", type=pathlib.Path, required=True)
options.add_argument("--kernel", type=pathlib.Path, required=True)
options.add_argument("--cluster", type=pathlib.Path, required=True)
options.add_argument("--sdk-python", type=pathlib.Path, required=True)
options.add_argument("--work-root", type=pathlib.Path, required=True)
options.add_argument("--real-local-provider-src", type=pathlib.Path,
                     help="Optional repository src directory; exercise unmodified Local Provider and signed ingress")
args = options.parse_args()
if os.name != "nt":
    options.error("this fixture requires Windows")
gitea_bin = args.gitea.resolve(strict=True)
runner_bin = args.runner.resolve(strict=True)
os.umask(0o077)
sandbox = tempfile.TemporaryDirectory(prefix="runnermeld-ce-contract-", dir=args.work_root.resolve(strict=True), ignore_cleanup_errors=True)
root = pathlib.Path(sandbox.name)
home = root / "disposable-home"
home.mkdir()
os.environ["HOME"] = str(home)
with socket.socket() as sock:
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
url = f"http://127.0.0.1:{port}"
ini = root / "lab.ini"
root_ini = root.as_posix()
ini.write_text(f"""
APP_NAME=RunnerMeld disposable verification lab
RUN_MODE=prod
[database]
DB_TYPE=sqlite3
PATH={root_ini}/lab.sqlite
[server]
HTTP_ADDR=127.0.0.1
HTTP_PORT={port}
ROOT_URL={url}/
DISABLE_SSH=true
SSH_ROOT_PATH={root_ini}/disposable-home/.ssh
APP_DATA_PATH={root_ini}/data
[repository]
ROOT={root_ini}/repos
DEFAULT_REPO_UNITS=repo.code,repo.actions
[security]
INSTALL_LOCK=true
[service]
DISABLE_REGISTRATION=true
[actions]
ENABLED=true
DEFAULT_ACTIONS_URL=self
[log]
MODE=console
LEVEL=warn
""".strip())
gitea = [str(gitea_bin), "--work-path", str(root), "--custom-path", str(root / "custom"), "-c", str(ini)]
def run(args, *, cwd=root, env=None):
    p = subprocess.run(args, cwd=cwd, env=env, capture_output=True, check=False, timeout=30)
    if p.returncode:
        # Don't display command arguments, generated tokens, or credentials.
        raise RuntimeError(f"{pathlib.Path(args[0]).name} {args[1]} failed ({p.returncode})")
    return p.stdout.decode().strip()
token = None
def request(path, method="GET", data=None):
    headers = {"Accept": "application/json"}
    if token:
        headers["Authorization"] = f"token {token}"
    body = None
    if data is not None:
        headers["Content-Type"] = "application/json"
        body = json.dumps(data).encode()
    try:
        with urllib.request.urlopen(urllib.request.Request(url+path, headers=headers, data=body, method=method),timeout=7) as r:
            raw = r.read()
            return r.status, json.loads(raw) if raw else {}
    except urllib.error.HTTPError as e:
        return e.code, {}
def wait_for(func):
    for _ in range(740):
        val = func()
        if val:
            return val
        time.sleep(0.25)
    raise RuntimeError("timed out")

driver = r"""
import asyncio
import json
import os
from pathlib import Path
from atelier_sdk import AtelierDomain

domain = AtelierDomain("provider_local")
slot = "test-host-slot"
count = 0
occupied = 0

def rows(response):
    return [x.get("data", x) for x in response.get("items", response.get("rows", response.get("records", [])))]

@domain.handler("create_resource")
async def create_resource(msg):
    global count, occupied
    count += 1
    assert count == 1
    found = rows(await domain.storage_query(domain="cluster", category="allocation", limit=20))
    record = next(a for a in found if a["allocation_id"] == msg.data["client_ref"])
    assert record["session_phase"] == "requesting" and record["resource_id"] is None
    await domain.storage_insert("res:"+slot, "resource", {"resource_id":slot,"state":"ready",
        "client_ref":record["allocation_id"],"spec_id":"windows-x64"})
    occupied = 1
    await spec("healthy")
    Path("slot-created").touch()
    return {"resource_id":slot,"state":"ready"}

@domain.handler("acquire_access")
async def acquire_access(msg):
    assert msg.data["resource_id"] == slot and Path("slot-created").exists()
    Path("slot-access").touch()
    return {"resource_id":slot,"state":"ready","access":{"protocol":"host"}}

@domain.handler("release_resource")
async def release_resource(msg):
    global occupied
    assert msg.data["resource_id"] == slot
    found = rows(await domain.storage_query(domain="cluster", category="allocation", limit=20))
    record = next(a for a in found if a["resource_id"] == slot)
    assert record["session_phase"] == "releasing" and record["release_op_id"] == msg.data["operation_id"]
    await domain.storage_insert("res:"+slot, "resource", {"resource_id":slot,"state":"released",
        "client_ref":record["allocation_id"],"spec_id":"windows-x64"})
    occupied = 0
    await spec("hard_limit")
    Path("slot-released").touch()
    return {"resource_id":slot,"state":"released"}

async def call(handler, data):
    return (await domain.request(handler, "SmokeProbe", data=data, timeout=100))["data"]

async def spec(stage):
    await domain.storage_insert("spec:windows-x64","spec",{"spec_id":"windows-x64","enabled":True,
      "allocatable":stage=="healthy","supply_stage":stage,"os":"windows","arch":"x64","capacity":1,"active_count":occupied})

async def query_allocations():
    return rows(await domain.storage_query(domain="cluster", category="allocation", limit=20))

async def test():
    try:
        cfg={"gitea_url":os.environ["RM_URL"],"admin_api_token":os.environ["RM_ADMIN"],
             "default_registration_token":os.environ["RM_REG"],"runner_mode":"native","runner_binary":os.environ["RM_RUNNER"]}
        for _ in range(8):
            try:
                await call("cluster.set_config", {"values":cfg})
                break
            except Exception:
                await asyncio.sleep(.25)
        else:
            raise RuntimeError("Unable to seed configuration")
        result = await call("cluster.reconcile", {})
        assert result["capacity_plan"]["matched_jobs"] == 0, result
        assert await query_allocations() == []
        Path("cluster-ready").touch()
        while not Path("trigger").exists():
            await asyncio.sleep(.15)
        while not Path("job-finished").exists():
            try:
                result = await call("cluster.reconcile", {})
                Path("reconcile.json").write_text(json.dumps(result))
            except TimeoutError:
                if not Path("slot-access").exists():
                    raise
            await asyncio.sleep(.55)
        assert count == 1 and Path("slot-access").exists()
        for _ in range(16):
            before = await call("cluster.reconcile", {})
            if any(x.startswith("local_drain_unverified:") for x in before["incomplete_actions"]):
                break
            await asyncio.sleep(.5)
        else:
            raise AssertionError(before)
        assert not Path("slot-released").exists()
        assert (await query_allocations())[0]["session_phase"] == "executing"
        await spec("hard_limit")
        for _ in range(12):
            await call("cluster.reconcile", {})
            records = await query_allocations()
            if records and records[0]["session_phase"] == "closed":
                break
            await asyncio.sleep(.3)
        assert len(records) == 1 and records[0]["session_phase"] == "closed", records
        assert Path("slot-released").exists()
        Path("test-result").write_text("passed")
    except Exception as exc:
        Path("test-result").write_text(type(exc).__name__ + ": " + str(exc))

async def on_start():
    await domain.storage_insert("state","provider_meta",{"enabled":True,"status":"ready"})
    await spec("healthy")
    asyncio.create_task(test())

asyncio.run(domain.run_async(on_start=on_start))
"""

actual_driver = r"""
import asyncio
import hmac
import json
import os
from pathlib import Path
from atelier_sdk import AtelierDomain

domain = AtelierDomain("probe_driver")

async def call(handler, data):
    return (await domain.request(handler, "SmokeProbe", data=data, timeout=25))["data"]

async def rows(owner, category):
    response = await domain.storage_query(domain=owner, category=category, limit=20)
    return [x.get("data", x) for x in response["items"]]

async def test():
    result = Path("test-result")
    try:
        cfg = {"gitea_url": os.environ["RM_URL"], "admin_api_token": os.environ["RM_ADMIN"],
               "default_registration_token": os.environ["RM_REG"], "runner_mode": "native",
               "runner_binary": os.environ["RM_RUNNER"], "webhook_secret": os.environ["RM_HOOK"]}
        for _ in range(20):
            try:
                await call("provider_local.get_config", {})
                await call("cluster.set_config", {"values": cfg})
                break
            except Exception:
                await asyncio.sleep(.4)
        else:
            raise RuntimeError("Unable to seed isolated config")
        await asyncio.sleep(4)
        assert not await rows("cluster", "allocation")
        assert not await rows("provider_local", "resource")
        Path("cluster-ready").touch()
        while not Path("trigger").exists():
            await asyncio.sleep(.15)
        # The fixture supplies the already authorized, synthetic webhook
        # envelope to the normal Kernel-side ingress instead of standing up Web.
        assert not await rows("cluster", "allocation")
        assert not await rows("provider_local", "resource")
        body = json.dumps({"action": "queued"})
        signature = hmac.digest(cfg["webhook_secret"].encode(), body.encode(), "sha256").hex()
        reply = await call("cluster.handle_gitea_webhook", {"event":"workflow_job",
            "delivery_id":"fixture-queued", "signature":signature, "raw_body":body})
        assert reply["accepted"]
        for marker in ("job-finished", "second-job-finished"):
            while not Path(marker).exists():
                await asyncio.sleep(.15)
            allocations = await rows("cluster", "allocation")
            resources = await rows("provider_local", "resource")
            assert len(allocations) == len(resources) == 1, (allocations, resources)
            allocation, resource = allocations[0], resources[0]
            assert resource["resource_id"] == allocation["resource_id"]
            assert resource["client_ref"] == allocation["allocation_id"]
            assert resource["state"] == "ready" and allocation["session_phase"] == "executing"
            if marker == "job-finished":
                original = (resource["resource_id"], allocation["allocation_id"])
                Path("first-ledger-verified").touch()
            else:
                assert (resource["resource_id"], allocation["allocation_id"]) == original
        result.write_text("passed")
    except Exception as exc:
        result.write_text(type(exc).__name__ + ": " + str(exc))

async def on_start():
    asyncio.create_task(test())

asyncio.run(domain.run_async(on_start=on_start))
"""



def shutdown_kernel(proc):
    api = ctypes.WinDLL("kernel32", use_last_error=True)
    api.OpenEventW.argtypes = (ctypes.c_uint, ctypes.c_int, ctypes.c_wchar_p)
    api.OpenEventW.restype = ctypes.c_void_p
    api.SetEvent.argtypes = (ctypes.c_void_p,)
    api.CloseHandle.argtypes = (ctypes.c_void_p,)
    event = api.OpenEventW(2, 0, rf"Local\AtelierKernelShutdown-{proc.pid}")
    if event:
        api.SetEvent(event)
        api.CloseHandle(event)
    else:
        proc.terminate()
    try:
        proc.wait(timeout=8)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()

server = kernel = registration = None
try:
    with (root/"server.log").open("wb") as log:
        server = subprocess.Popen(gitea + ["web"], cwd=root, stdout=log, stderr=log)
    def ready():
        try:
            return request("/api/v1/version")[0] == 200
        except OSError:
            return False
    wait_for(ready)
    run(gitea+["admin","user","create","--username","rmprobe","--email","runner@example.invalid",
        "--admin","--random-password","--must-change-password=false"])
    token = run(gitea+["admin","user","generate-access-token","--username","rmprobe",
                      "--token-name","disposable","--scopes","all","--raw"]).splitlines()[-1]
    registration = run(gitea+["actions","generate-runner-token"]).splitlines()[-1]
    assert request("/api/v1/user/repos","POST",{"name":"rmprobe","private":True,"default_branch":"master"})[0]==201
    storage = root/"cluster-data"
    storage.mkdir()
    provider = root/"provider.py"
    use_real = args.real_local_provider_src is not None
    provider.write_text(actual_driver if use_real else driver,encoding="utf-8")
    boot = root/"boot.json"
    def d(name, executable, args, env):
        return dict(domain_id=name,command=str(executable),args=args,working_dir=str(root),auto_restart=False,env=env)
    sdk_path = str(args.sdk_python.resolve(strict=True))
    driver_env = dict(PYTHONPATH=sdk_path, RM_URL=url, RM_ADMIN=token, RM_REG=registration,
                      RM_RUNNER=str(runner_bin), RM_HOOK=secrets.token_hex(32))
    domains = [
        d("cluster", args.cluster.resolve(strict=True), [], {"RUNNERMELD_CLUSTER_RUNTIME_DIR": str(root/"runtime")}),
        d("probe_driver" if use_real else "provider_local", sys.executable, [str(provider)], driver_env),
    ]
    if use_real:
        src_dir = args.real_local_provider_src.resolve(strict=True)
        if not (src_dir/"provider_local"/"domain.py").is_file():
            raise ValueError("Expected the RunnerMeld src directory")
        domains.append(d("provider_local", sys.executable, ["-m", "provider_local.domain"],
                         {"PYTHONPATH": os.pathsep.join((str(src_dir), sdk_path)),
                          "PYTHONDONTWRITEBYTECODE": "1", "TEMP": str(root), "TMP": str(root)}))
    boot.write_text(json.dumps({"db_path": str(storage/"test.db"), "project_root": str(storage),
                                "domains": domains}), encoding="utf-8")
    log = root/"cluster.log"
    with log.open("wb") as out:
        kernel = subprocess.Popen([str(args.kernel.resolve(strict=True)),"--config",str(boot),"--headless"],
                                    cwd=root,stdout=out,stderr=out)
    result = root/"test-result"
    def marker(name):
        if result.exists() and result.read_text() != "passed":
            raise AssertionError(result.read_text())
        return (root/name).exists()
    wait_for(lambda: marker("cluster-ready"))
    print("Cluster observed idle with zero allocations",flush=True)
    source = root/"fixture"
    workflow = source/".gitea"/"workflows"
    workflow.mkdir(parents=True)
    (workflow/"acceptance.yml").write_text("""name: RunnerMeld local acceptance
on: [push]
jobs:
  windows:
    runs-on: windows-x64
    steps:
      - shell: pwsh
        run: Start-Sleep -Seconds 4
""",encoding="ascii")
    git=["git","-C",str(source)]
    run(git+["init","-b","master"])
    run(git+["add","."])
    run(git+["-c","user.name=RunnerMeld lab","-c","user.email=runner@example.invalid","commit","-qm","synthetic native job"])
    basic=base64.b64encode(("rmprobe:"+token).encode()).decode()
    env={**os.environ,"GIT_CONFIG_COUNT":"2","GIT_CONFIG_KEY_0":"http.extraHeader","GIT_CONFIG_VALUE_0":f"Authorization: Basic {basic}",
         "GIT_CONFIG_KEY_1":"credential.helper","GIT_CONFIG_VALUE_1":"","GIT_TERMINAL_PROMPT":"0"}
    run(git+["push",url+"/rmprobe/rmprobe.git","master"],env=env)
    jobs="/api/v1/admin/actions/jobs"
    wait_for(lambda: request(jobs+"?status=queued")[1].get("jobs"))
    (root/"trigger").touch()
    def done():
        if result.exists():
            raise AssertionError(result.read_text())
        active = request(jobs+"?status=in_progress")[1].get("jobs",[])
        if active and not use_real:
            assert marker("slot-access"), "Runner accepted work before Provider host access"
        return request(jobs+"?status=success")[1].get("jobs",[])
    finished = wait_for(done)[0]
    if not use_real:
        assert marker("slot-access")
    code, detail = request(f"/api/v1/repos/rmprobe/rmprobe/actions/jobs/{finished['id']}")
    assert code == 200 and detail["status"] == "completed" and detail["conclusion"] == "success", detail
    assert detail["runner_id"] == finished["runner_id"] and detail["runner_name"] == finished["runner_name"]
    (root/"job-finished").touch()
    if use_real:
        wait_for(lambda: marker("first-ledger-verified"))
        run(git+["-c","user.name=RunnerMeld lab","-c","user.email=runner@example.invalid",
                 "commit","--allow-empty","-qm","second synthetic native job"])
        run(git+["push",url+"/rmprobe/rmprobe.git","master"],env=env)
        def other_finished():
            if result.exists():
                raise AssertionError(result.read_text())
            return next((job for job in request(jobs+"?status=success")[1].get("jobs",[])
                         if job["id"] != finished["id"]), None)
        second = wait_for(other_finished)
        code, exact = request(f"/api/v1/repos/rmprobe/rmprobe/actions/jobs/{second['id']}")
        assert code == 200 and exact["conclusion"] == "success"
        assert exact["runner_id"] == detail["runner_id"] and exact["runner_name"] == detail["runner_name"]
        (root/"second-job-finished").touch()
        wait_for(lambda: marker("test-result"))
        print("Signed ingress triggered native dispatch; the real Local Provider held the same slot across two sequential jobs", flush=True)
    else:
        print("Native Windows Runner completed job after durable allocation and verified host access",flush=True)
        wait_for(lambda: marker("test-result"))
        print("Queue shrink retained the slot; simulated explicit hard limit released the exact durable allocation",flush=True)
    assert result.read_text() == "passed"

except Exception:
    report = root/"reconcile.json"
    if report.exists():
        print(report.read_text(), file=sys.stderr)
    if (root/"cluster-data"/"test.db").is_file():
        with closing(sqlite3.connect(root/"cluster-data"/"test.db")) as ledger:
            for comp, msg in ledger.execute("select component,message from hub_logs order by id desc limit 28"):
                clean = str(msg)
                for secret in (token, registration):
                    if secret:
                        clean = clean.replace(secret,"[redacted]")
                print(comp,clean,file=sys.stderr)
    raise
finally:
    if kernel is not None and kernel.poll() is None:
        shutdown_kernel(kernel)
    if server is not None and server.poll() is None:
        server.terminate()
        server.wait(timeout=10)
    sandbox.cleanup()
