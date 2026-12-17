"""Real Windows/Linux Kernel, Cluster, Gitea CE and native Runner integration probe.

Uses a disposable loopback-only Gitea instance, synthetic host job, and a
real Local Provider. Never uses production credentials or a cloud slot.
Use verified Gitea and act_runner binaries with the debug Cluster under test.
"""
import argparse
from contextlib import closing
import base64
import http.cookiejar
import http.server
import re
import threading
import urllib.parse
import json
import os
import pathlib
import secrets
import shutil
import tarfile
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request

from probe_shutdown import stop_kernel as shutdown_kernel


options = argparse.ArgumentParser(description=__doc__)
options.add_argument("--gitea", type=pathlib.Path, required=True)
options.add_argument("--runner", type=pathlib.Path, required=True)
options.add_argument("--kernel", type=pathlib.Path, required=True)
options.add_argument("--cluster", type=pathlib.Path, required=True)
options.add_argument("--sdk-python", type=pathlib.Path, required=True)
options.add_argument("--work-root", type=pathlib.Path, required=True)
options.add_argument("--real-local-provider-src", required=True, type=pathlib.Path,
                     help="Repository src directory; exercises unmodified Local Provider and signed ingress")
options.add_argument("--supervisor", type=pathlib.Path, required=True)
options.add_argument("--automatic-gitea-setup", action="store_true",
                     help="Real System Webhook create retries, restart repair and callback migration with unrelated hooks")
options.add_argument("--a02-start-fault", choices=["lost","rejected"], help="Inject a lost or definitively rejected first start receipt")
options.add_argument("--a02-redelivery", action="store_true", help="Replay signed queued deliveries concurrently after a lab Cluster restart")
options.add_argument("--a02-crossed", action="store_true", help="Cross four A02 requests and the actual Gitea queue with native Runner gates")
options.add_argument("--t23", action="store_true", help="Four native Local runners, three succeeded jobs and one idle withdrawal")
options.add_argument("--restart-domains", action="store_true",
                     help="Cut Cluster and Local Provider while a real T23 withdrawal is completing")
options.add_argument("--withdraw-before-start", action="store_true",
                     help="Cancel real queued work after Provider reserves a slot, before returning the create receipt")
options.add_argument("--lose-create-reply", action="store_true",
                     help="Drop the create receipt after cancellation and Provider storage commit")
options.add_argument("--abort-runner", action="store_true",
                     help="Fault-inject an abnormal monitored Runner exit while its Gitea job is active")
options.add_argument("--claim-during-stop", action="store_true",
                     help="Start a real job after Cluster has selected an idle Runner but before Provider sends Ctrl-Break")
options.add_argument("--hold-racing-claim", action="store_true",
                     help="In ordinary shrink, hold Gitea's committed FetchTask response instead of starting its body")
options.add_argument("--sdk-node", type=pathlib.Path,
                     help="Also verify real Gitea-to-Web webhook delivery using this matching SDK tarball")
options.add_argument("--matrix-supply-error", action="store_true",
                     help="Verify an invalid provider cannot erase another provider from the read-only Web matrix")
options.add_argument("--burst20", action="store_true",
                     help="After the one-job setup, run 20 light jobs through the signed Web ingress")
options.add_argument("--drop-completion", action="store_true",
                     help="In the native burst, drop the failed job's signed completion event")
options.add_argument("--overview-split", choices=["events", "benchmark", "indexed", "ledger"],
                     help="Record real SSE hints; benchmark measures 100/1,000/10,000 rows; indexed rebuilds the disposable 10,000-row ledger; ledger adds 10,000 closed allocations")
options.add_argument("--observe-pending", choices=["baseline", "fixed"],
                     help="Count activity during pending Gitea identity cleanup without manual wakes")
options.add_argument("--slow-preparation", choices=["baseline", "fixed"],
                     help="Hold the second Local spawn preparation past the Cluster RPC wait")
options.add_argument("--registration-contract", choices=["unknown", "accepted", "resume"],
                     help="Probe the real Cluster against a held external registration outcome")
args = options.parse_args()
if args.a02_redelivery and (not args.sdk_node or args.automatic_gitea_setup):
    options.error("--a02-redelivery requires the ordinary --sdk-node probe")
if args.a02_crossed:
    args.t23 = True  # Reuse the real FetchTask gate and four synthetic workflows.
if args.registration_contract and any((args.t23, args.sdk_node, args.withdraw_before_start)):
    options.error("--registration-contract is a standalone single-allocation scenario")
if args.slow_preparation and (not args.t23 or args.observe_pending or args.claim_during_stop or args.restart_domains):
    options.error("--slow-preparation requires standalone --t23")
if args.observe_pending and not args.hold_racing_claim:
    options.error("--observe-pending requires --hold-racing-claim")
if args.sdk_node and (args.t23 or args.withdraw_before_start):
    options.error("--sdk-node runs in the two-successive-jobs scenario")
if args.automatic_gitea_setup and (not args.sdk_node or args.t23 or args.registration_contract):
    options.error("--automatic-gitea-setup requires the normal --sdk-node two-job scenario")
if (args.burst20 or args.matrix_supply_error) and (not args.sdk_node or args.automatic_gitea_setup):
    options.error("matrix and burst probes require the ordinary --sdk-node fixture")
if args.overview_split and not args.burst20:
    options.error("--overview-split requires --burst20")
if args.drop_completion and not args.burst20:
    options.error("--drop-completion requires --burst20")
if args.burst20 and args.matrix_supply_error:
    options.error("matrix fault and burst probes are independent samples")
is_windows = os.name == "nt"
if not is_windows and not sys.platform.startswith("linux"):
    options.error("this fixture supports Windows and Linux")
if not is_windows and os.getuid() == 0:
    options.error("run as an unprivileged user: Gitea will not start as root")
native_label = "windows-x64" if is_windows else "linux-x64"
step_shell = "pwsh" if is_windows else "bash"
def sleep_step(seconds):
    return f"Start-Sleep -Seconds {seconds}" if is_windows else f"sleep {seconds}"

hidden_flags = getattr(subprocess, "CREATE_NO_WINDOW", 0)
if args.hold_racing_claim and not args.claim_during_stop:
    options.error("--hold-racing-claim requires --claim-during-stop")
if args.claim_during_stop and (not args.t23 or args.abort_runner or args.restart_domains):
    options.error("--claim-during-stop requires --t23 and runs separately from abort and restart")
if args.lose_create_reply and not args.withdraw_before_start:
    options.error("--lose-create-reply requires --withdraw-before-start")
if args.abort_runner and not args.t23:
    options.error("--abort-runner requires --t23")
if args.withdraw_before_start and args.t23:
    options.error("--withdraw-before-start is a separate, single-slot scenario")
if args.restart_domains and not args.t23:
    options.error("--restart-domains requires --t23")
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
ALLOWED_HOST_LIST=127.0.0.1/32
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

gateway = None
allow_fetch = threading.Event()
normal_runner_uuids = set()
hold_fetch_for = None
fetch_held = threading.Event()
release_fetch = threading.Event()

class Gate(http.server.BaseHTTPRequestHandler):
    unfiltered_history_reads = 0
    queue_reads = 0
    queued_reads = 0
    job_point_reads = 0
    block_job_points = False
    runner_reads = 0
    fetch_allowed = 0
    fetch_held_empty = 0
    lost_hook_receipts = 0
    hook_posts = 0
    version_reads = 0
    callback_upstream = None
    dropped_job_id = None
    """Stage native FetchTask before it reaches only the disposable loopback CE."""
    def log_message(self, *_):
        pass

    def proxy(self):
        if args.automatic_gitea_setup and self.path == "/api/v1/version":
            Gate.version_reads += 1
            self.send_error(404)
            return
        if args.automatic_gitea_setup and self.command == "POST" and self.path == "/api/v1/admin/hooks":
            Gate.hook_posts += 1
            if Gate.hook_posts == 1:
                self.rfile.read(int(self.headers.get("Content-Length", "0")))
                self.send_error(502)  # request never reached Gitea
                return
        if self.command == "GET" and self.path.startswith("/api/v1/admin/actions/jobs"):
            Gate.queue_reads += 1
            status = urllib.parse.parse_qs(urllib.parse.urlsplit(self.path).query).get("status")
            if status is None:
                Gate.unfiltered_history_reads += 1
            if status == ["queued"]:
                Gate.queued_reads += 1
        if self.command == "GET" and self.path.startswith("/api/v1/repos/rmprobe/rmprobe/actions/jobs/"):
            Gate.job_point_reads += 1
            if Gate.block_job_points:
                self.send_error(503)
                return
        if self.command == "GET" and self.path.startswith("/api/v1/admin/actions/runners"):
            Gate.runner_reads += 1
        body = self.rfile.read(int(self.headers.get("Content-Length", "0"))) if self.command != "GET" else None
        headers = {k:v for k,v in self.headers.items() if k.lower() in {
            "authorization", "content-type", "accept", "connect-protocol-version",
            "connect-timeout-ms", "x-runner-uuid", "x-runner-token", "x-runner-version",
        }}
        headers["Host"] = self.headers["Host"]
        if args.t23 and self.path.endswith("/FetchTask"):
            if not allow_fetch.is_set() or self.headers.get("x-runner-uuid") not in normal_runner_uuids:
                # Connect unary FetchTask with no eligible task is a successful
                # empty response, not an infrastructure failure. A 503 can age
                # an ephemeral Runner out before the fixture opens its gate.
                self.__class__.fetch_held_empty += 1
                request_type = self.headers.get_content_type()
                if request_type not in {"application/proto", "application/json"}:
                    self.send_error(415)
                    return
                empty = b"{}" if request_type == "application/json" else b""
                self.send_response(200)
                self.send_header("Content-Type", request_type)
                self.send_header("Content-Length", str(len(empty)))
                self.end_headers()
                self.wfile.write(empty)
                return
            self.__class__.fetch_allowed += 1
        destination = url + self.path
        if self.path.startswith("/api/webhooks/gitea?") and Gate.callback_upstream:
            if args.drop_completion and self.headers.get("X-Gitea-Event") == "workflow_job":
                event = json.loads(body)
                job = event.get("workflow_job", {})
                if event.get("action") == "completed" and job.get("name") == "local-00":
                    Gate.dropped_job_id = job["id"]
                    self.send_response(202)
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
            destination = Gate.callback_upstream + "?" + urllib.parse.urlsplit(self.path).query
            headers = {k:v for k,v in self.headers.items() if k.lower().startswith("x-gitea-")
                       or k.lower() == "content-type"}
        target = urllib.request.Request(destination, data=body, headers=headers, method=self.command)
        try:
            with urllib.request.urlopen(target, timeout=8) as response:
                payload, status, ctype = response.read(), response.status, response.headers.get("Content-Type")
        except urllib.error.HTTPError as error:
            payload, status, ctype = error.read(), error.code, error.headers.get("Content-Type")
        if (status == 200 and self.path.endswith("/FetchTask") and hold_fetch_for
                and self.headers.get("x-runner-uuid") == hold_fetch_for):
            fetch_held.set()
            if not release_fetch.wait(55):
                return
        if (args.automatic_gitea_setup and self.command == "POST"
                and self.path == "/api/v1/admin/hooks" and status == 201
                and not self.__class__.lost_hook_receipts):
            self.__class__.lost_hook_receipts += 1
            self.send_error(502)
            return
        try:
            self.send_response(status)
            if ctype:
                self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)
        except OSError:
            pass

    do_GET = do_POST = do_DELETE = do_PATCH = proxy

def cancel_run(path, password):
    cookies = http.cookiejar.CookieJar()
    web = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(cookies))
    login_url = url+"/user/login"
    web.open(login_url, timeout=8).read()
    data = urllib.parse.urlencode({"user_name":"rmprobe","password":password}).encode()
    web.open(urllib.request.Request(login_url, data=data,
        headers={"Origin":url,"Referer":login_url}), timeout=8).read()
    run_page = web.open(url+path, timeout=8)
    if "/user/login" in run_page.geturl():
        raise RuntimeError("isolated administrator did not sign in")
    run_page.read()
    web.open(urllib.request.Request(url+path+"/cancel", data=b"",
        headers={"Origin":url,"Referer":url+path}), timeout=8).read()

driver = r"""
import asyncio
import hmac
import json
import os
import time
from pathlib import Path
from atelier_sdk import AtelierDomain

domain = AtelierDomain("probe_driver")
async def call(handler, data):
    return (await domain.request(handler, "SmokeProbe", data=data, timeout=25))["data"]

async def deliver_jobs(filename, action="queued"):
    for job in json.loads(Path(filename).read_text(encoding="utf-8")):
        raw = json.dumps({"action":action, "workflow_job":job,
                          "repository":{"html_url":os.environ["RM_URL"]+"/rmprobe/rmprobe"}})
        signature = hmac.digest(os.environ["RM_HOOK"].encode(), raw.encode(), "sha256").hex()
        ack = await call("cluster.handle_gitea_webhook", {
            "event":"workflow_job", "delivery_id":f"fixture-{action}-{job['id']}",
            "signature":signature, "raw_body":raw,
        })
        assert ack["accepted"], ack

async def rows(owner, category, **kwargs):
    if owner == "cluster" and category == "allocation" and Path("allocation-history-ready").exists():
        kwargs.setdefault("filter", {"provider_id": "provider_local"})
    response = await domain.storage_query(domain=owner, category=category, limit=100, **kwargs)
    return [x.get("data", x) for x in response["items"]]

async def test():
    result = Path("test-result")
    try:
        automatic = bool(os.environ.get("RM_AUTO_CALLBACK"))
        cfg = {"gitea_url": os.environ["RM_URL"], "admin_api_token": os.environ["RM_ADMIN"]}
        if automatic:
            cfg["webhook_callback_url"] = os.environ["RM_AUTO_CALLBACK"]
        else:
            cfg.update(default_registration_token=os.environ["RM_SCOPED_REG"],
                       allow_instance_token_lookup=True, webhook_secret=os.environ["RM_HOOK"])
        for _ in range(20):
            try:
                await call("provider_local.get_config", {})
                await call("provider_local.set_config", {"values":{"runner_binary": os.environ["RM_RUNNER"],
                    "runner_supervisor": os.environ["RM_SUPERVISOR"], "workspace_root": str(Path("provider-runtime").resolve())}})
                if automatic and not Path("hook-created").exists():
                    denied = (await call("cluster.set_config", {"values": {
                        **cfg, "admin_api_token": "invalid-disposable-pat",
                    }}))["values"]
                    assert denied["gitea_setup_error"] == "gitea_setup_admin_permission"
                view = (await call("cluster.set_config", {"values": cfg}))["values"]
                if automatic:
                    assert view["gitea_hook_status"] == "awaiting_signed_event", view["gitea_hook_status"]
                    assert not view["gitea_setup_error"]
                    Path("hook-created").touch()
                    while not Path("hook-cluster-restarted").exists():
                        await asyncio.sleep(.1)
                    for _ in range(40):
                        try:
                            view = (await call("cluster.get_config", {}))["values"]
                            if view["gitea_hook_status"] == "awaiting_signed_event":
                                break
                        except Exception:
                            pass
                        await asyncio.sleep(.25)
                    else:
                        raise AssertionError("Cluster startup did not recover the managed hook")
                    view = (await call("cluster.set_config", {"values": cfg}))["values"]
                    assert view["gitea_hook_status"] == "awaiting_signed_event", view["gitea_hook_status"]
                    assert view["gitea_token_status"] == "configured"
                    assert not any(view[k] for k in ("admin_api_token","default_registration_token","webhook_secret"))
                if any(Path(p).exists() for p in ("t23", "registration-contract", "burst20")):
                    capacity = 4 if not Path("registration-contract").exists() else 1
                    await call("provider_local.set_config", {"values":{"spec_capacities":[
                        {"spec_id":os.environ["RM_LABEL"],"host":"localhost","capacity":capacity,"enabled":True}
                    ]}})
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
        if not automatic:
            await call("cluster.reconcile", {})
            assert not await rows("cluster", "supply_request"), "manual reconcile recovered an undelivered event"
            await deliver_jobs("first-queued.json")
            rejected = await call("cluster.reconcile", {})
            assert any(str(x).startswith("gitea_registration_unverified:") for x in rejected["incomplete_actions"]), rejected
            assert not await rows("cluster", "allocation") and not await rows("provider_local", "resource")
            await call("cluster.set_config", {"values":{"default_registration_token":os.environ["RM_REG"]}})
        if Path("registration-contract").exists():
            from probe_registration_contract import verify_cluster
            await verify_cluster(call, rows, result)
            return
        if Path("a02-start-fault").exists() and Path("a02-start-fault").read_text() == "rejected":
            for _ in range(240):
                allocations = await rows("cluster", "allocation")
                resources = await rows("provider_local", "resource")
                supplied = await rows("cluster", "supply_request")
                if (len(allocations) == len(resources) == len(supplied) == 1
                        and allocations[0]["session_phase"] == "closed"
                        and supplied[0]["status"] == "failed"):
                    break
                await asyncio.sleep(.25)
            else:
                raise AssertionError((allocations, resources, supplied))
            [request] = supplied
            [allocation] = allocations
            [resource] = resources
            assert request["allocation_id"] == allocation["allocation_id"] == resource["client_ref"]
            assert resource["state"] == "released" and resource["runner_runtime"]["phase"] == "never_started"
            assert "start" not in resource["runner_runtime"]["operations"]
            Path("rejection-closed").touch()
            while not Path("trigger-rejected-replay").exists():
                await asyncio.sleep(.1)
            await deliver_jobs("first-queued.json")
            await call("cluster.reconcile", {})
            assert await rows("cluster", "supply_request") == [request]
            assert len(await rows("cluster", "allocation")) == len(await rows("provider_local", "resource")) == 1
            result.write_text("passed")
            return
        if Path("prestart").exists():
            while not Path("deliver-prestart-cancel").exists():
                await asyncio.sleep(.1)
            await deliver_jobs("prestart-job.json", "completed")
            Path("prestart-cancelled").touch()
            for _ in range(300):
                allocs = await rows("cluster", "allocation")
                resources = await rows("provider_local", "resource")
                if allocs and all(a["session_phase"] == "closed" for a in allocs):
                    break
                await asyncio.sleep(.25)
            else:
                raise AssertionError("Pre-start withdrawal did not converge")
            assert len(allocs) == len(resources) == 1, (allocs, resources)
            assert resources[0]["state"] == "released" and resources[0]["runner_runtime"]["phase"] == "never_started"
            assert "start" not in resources[0]["runner_runtime"]["operations"]
            [request] = await rows("cluster", "supply_request")
            assert request["status"] == "cancelled"
            result.write_text("passed")
            return
        if Path("a02-crossed").exists():
            for phase in ("active", "terminal"):
                while not Path("crossed-"+phase).exists():
                    await asyncio.sleep(.15)
                if phase == "terminal":
                    await deliver_jobs("crossed-cancel.json", "completed")
                await call("cluster.reconcile", {})
                Path("crossed-"+phase+"-observed").touch()
            return
        if Path("t23").exists():
            if Path("slow-preparation").exists():
                async def config_latency():
                    while not Path("slow-start-entered").exists():
                        await asyncio.sleep(.03)
                    before = time.monotonic()
                    await domain.request("provider_local.get_config", "SmokeProbe", data={}, timeout=38)
                    Path("config-seconds").write_text(str(time.monotonic() - before))
                latency = asyncio.create_task(config_latency())
                for _ in range(370):
                    if len(await rows("cluster", "allocation")) == 4:
                        break
                    await asyncio.sleep(.2)
                else:
                    raise AssertionError("Slow start did not converge to four allocations")
                await latency
            else:
                deadline = time.monotonic() + 150
                last_rpc = None
                while time.monotonic() < deadline:
                    found = await rows("cluster", "allocation")
                    if len(found) == 4:
                        break
                    try:
                        last_rpc = await call("cluster.reconcile", {})
                    except TimeoutError:
                        # A waiter can expire while the committed reconcile
                        # still advances; check its persisted allocations.
                        last_rpc = "reconcile receipt timeout"
                    await asyncio.sleep(.35)
                else:
                    raise AssertionError(f"T23 allocation gate: {len(found)}/4; last reconcile={last_rpc}")
            Path("four-allocated").touch()
            while not Path("work-cancelled").exists():
                await asyncio.sleep(.1)
            rid = int(Path("idle-gitea-id").read_text())
            if Path("observe-pending").exists():
                await call("cluster.reconcile", {})  # one external wake to observe the cancellation
            for _ in range(500):
                try:
                    if not Path("observe-pending").exists():
                        await call("cluster.reconcile", {})
                except Exception:
                    if not int(os.environ["RM_FAULT_RESTART"]):
                        raise
                    await asyncio.sleep(.25)
                    continue
                allocations = await rows("cluster", "allocation")
                resources = await rows("provider_local", "resource")
                exempt = next((Path(p) for p in ("abnormal-id", "upstream-held-id") if Path(p).exists()), None)
                victim = int(exempt.read_text()) if exempt else None
                cleanups = [a for a in allocations if a.get("cleanup_pending") and a.get("gitea_runner_id") != victim]
                if len(allocations) == 4 and all(a["session_phase"] == "closed" for a in allocations) and not cleanups:
                    break
                await asyncio.sleep(.2)
            else:
                raise AssertionError((allocations, resources, cleanups))
            assert len(resources) == 4 and all(r["state"] == "released" for r in resources)
            assert len({r["client_ref"] for r in resources}) == 4
            idle = next(a for a in allocations if a.get("gitea_runner_id") == rid)
            retired = next(row for row in resources if row["resource_id"] == idle["resource_id"])
            assert retired["runner_runtime"]["phase"] == "exited"
            witness = Path("provider-runtime")/"managed-v1"/"control"/idle["resource_id"]
            assert (witness/"graceful_signaled").is_file() and (witness/"exited").is_file()
            assert not (witness/"stop_requested").exists(), "ordinary shrink used a hard kill"
            result.write_text("passed")
            return
        seen = set()
        for ordinal, marker in enumerate(("job-finished", "second-job-finished"), 1):
            if ordinal == 2:
                if automatic:
                    while not Path("hook-deleted").exists():
                        await asyncio.sleep(.1)
                    cfg["webhook_callback_url"] = os.environ["RM_URL"] + "/api/webhooks/gitea"
                    for _ in range(2):
                        view = (await call("cluster.set_config", {"values": cfg}))["values"]
                        assert not view["gitea_setup_error"]
                        assert view["gitea_hook_status"] == "awaiting_signed_event"
                    Path("hook-rebuilt").touch()
                while not Path("trigger-second").exists():
                    await asyncio.sleep(.1)
            if not automatic and ordinal == 2 and not int(os.environ["RM_REAL_WEBHOOK"]):
                await deliver_jobs("second-queued.json")
            while not Path(marker).exists():
                await asyncio.sleep(.15)
            gid, jid = map(int, Path(marker).read_text().split(","))
            for _ in range(220):
                if Path("allocation-history-ready").exists():
                    allocations = await rows("cluster", "allocation", filter={"gitea_runner_id": gid})
                else:
                    allocations = await rows("cluster", "allocation")
                resources = await rows("provider_local", "resource")
                allocation = next((a for a in allocations if a.get("gitea_runner_id") == gid), None)
                if allocation and allocation["session_phase"] == "closed":
                    break
                await asyncio.sleep(.25)
            else:
                raise AssertionError("Exact terminal job did not close Allocation")
            assert len(allocations) == len(resources) == ordinal
            request = next(r for r in await rows("cluster", "supply_request") if r["job_id"] == jid)
            assert request["status"] == "completed" and request["allocation_id"] == allocation["allocation_id"], (request["status"], allocation["start_outcome"])
            resource = next(r for r in resources if r["resource_id"] == allocation["resource_id"])
            assert resource["state"] == "released"
            assert resource["client_ref"] == allocation["allocation_id"]
            assert resource["runner_runtime"]["gitea_runner_id"] == gid == allocation["gitea_runner_id"]
            assert resource["runner_runtime"]["phase"] == "exited"
            assert "assigned_gitea_job_id" not in allocation
            assert resource["resource_id"] not in seen
            seen.add(resource["resource_id"])
            assert not await rows("cluster", "runner"), "Created an unnecessary reusable Runner row"
            if int(os.environ["RM_REAL_WEBHOOK"]) and (automatic or ordinal == 2):
                ref = {key: allocation[key] for key in ("allocation_id", "provider_id", "resource_id")}
                for _ in range(32):
                    found = (await call("cluster.get_resource_jobs", {"resources": [ref]}))["jobs"]
                    if found:
                        break
                    await asyncio.sleep(.25)
                assert len(found) == 1, found
                assert found[0]["job_id"] == jid and found[0]["runner_id"] == gid, found
                assert found[0]["status"] == "completed" and found[0]["conclusion"] == "success", found
                assert isinstance(found[0]["duration_ms"], int) and found[0]["duration_ms"] >= 0, found
                assert not (await call("cluster.get_resource_jobs", {
                    "resources": [{**ref, "resource_id": "not-this-resource"}],
                }))["jobs"]

            Path(f"ledger-{ordinal}-closed").touch()
            if ordinal == 1 and any(Path(p).exists() for p in ("burst20", "matrix-supply-error")):
                os._exit(0)  # Burst only observes real requests; no background driver left.

        result.write_text("passed")
    except Exception as exc:
        result.write_text(type(exc).__name__ + ": " + str(exc))

async def on_start():
    asyncio.create_task(test())

asyncio.run(domain.run_async(on_start=on_start))
"""




server = kernel = registration = None
runner_url = url
if args.t23 or args.automatic_gitea_setup or args.drop_completion or args.a02_redelivery:
    gateway = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Gate)
    runner_url = f"http://127.0.0.1:{gateway.server_port}"
    ini.write_text(ini.read_text().replace(f"ROOT_URL={url}/", f"ROOT_URL={runner_url}/"))
    threading.Thread(target=gateway.serve_forever, daemon=True).start()
try:
    with (root/"server.log").open("wb") as log:
        server = subprocess.Popen(gitea + ["web"], cwd=root, stdout=log, stderr=log)
    def ready():
        try:
            return request("/api/v1/version")[0] == 200
        except OSError:
            return False
    wait_for(ready)
    password = secrets.token_urlsafe(28)
    run(gitea+["admin","user","create","--username","rmprobe","--email","runner@example.invalid",
        "--admin","--password",password,"--must-change-password=false"])
    token = run(gitea+["admin","user","generate-access-token","--username","rmprobe",
                      "--token-name","disposable","--scopes","all","--raw"]).splitlines()[-1]
    registration = run(gitea+["actions","generate-runner-token"]).splitlines()[-1]
    assert request("/api/v1/user/repos","POST",{"name":"rmprobe","private":True,"default_branch":"master"})[0]==201
    status, row = request("/api/v1/repos/rmprobe/rmprobe/actions/runners/registration-token", "POST")
    assert status == 200 and row["token"] != registration
    scoped_registration = row["token"]
    external_runners = []
    if args.automatic_gitea_setup:
        for i in range(2):
            instance = root / f"external-{i}"
            instance.mkdir()
            run([str(runner_bin), "register", "--no-interactive", "--instance", url,
                 "--token", registration, "--name", "debian", "--labels", "fixture-unrelated:host"], cwd=instance)
        code, listing = request("/api/v1/admin/actions/runners")
        assert code == 200
        external_runners = sorted((row["id"], row["name"]) for row in listing["runners"])
        assert len(external_runners) == 2 and {name for _, name in external_runners} == {"debian"}
    storage = root/"cluster-data"
    storage.mkdir()
    provider = root/"provider.py"
    provider.write_text(driver,encoding="utf-8")
    if args.registration_contract:
        fixture = pathlib.Path(__file__).with_name("probe_registration_contract.py")
        shutil.copyfile(fixture, root / fixture.name)
        (root/"registration-contract").write_text(args.registration_contract)
    boot = root/"boot.json"
    launcher = root / "launcher.py"
    launcher.write_text(
        "import pathlib, subprocess, sys\n"
        "pidfile = pathlib.Path(sys.argv[1]); child = subprocess.Popen(sys.argv[2:])\n"
        "tmp = pidfile.with_suffix('.tmp'); tmp.write_text(str(child.pid)); tmp.replace(pidfile)\n"
        "raise SystemExit(child.wait())\n",
        encoding="utf-8")
    def d(name, executable, args_, env):
        restart = ((args.restart_domains and name in {"cluster", "provider_local"})
                   or (args.registration_contract in {"unknown", "resume"} and name == "provider_local")
                   or ((args.automatic_gitea_setup or args.a02_crossed or args.a02_redelivery or args.a02_start_fault == "rejected") and name == "cluster"))
        exe, argv = (sys.executable, [str(launcher), str(root / f"{name}.pid"), str(executable), *args_]) if restart else (executable, args_)
        return dict(domain_id=name,command=str(exe),args=argv,working_dir=str(root),auto_restart=restart,env=env)
    sdk_path = str(args.sdk_python.resolve(strict=True))
    if args.withdraw_before_start:
        (root/"prestart").touch()
    if args.lose_create_reply:
        (root/"lose-create-reply").touch()
    if args.claim_during_stop:
        (root/"claim-during-stop").touch()
    if args.t23:
        (root/"t23").touch()
    if args.a02_crossed:
        (root/"a02-crossed").touch()
    if args.a02_start_fault:
        (root/"a02-start-fault").write_text(args.a02_start_fault)
    if args.burst20:
        (root / "burst20").touch()
    if args.matrix_supply_error:
        (root / "matrix-supply-error").touch()
    hook_secret = secrets.token_hex(32)
    driver_env = dict(RM_LABEL=native_label, RM_REAL_WEBHOOK=str(int(bool(args.sdk_node))), RM_FAULT_RESTART=str(int(args.restart_domains)), PYTHONPATH=sdk_path, RM_URL=runner_url, RM_ADMIN=token, RM_REG=registration, RM_SCOPED_REG=scoped_registration,
                      RM_RUNNER=str(runner_bin), RM_SUPERVISOR=str(args.supervisor.resolve(strict=True)), RM_HOOK=hook_secret)
    domains = [
        d("cluster", args.cluster.resolve(strict=True), [], {}),
        d("probe_driver", sys.executable, [str(provider)], driver_env),
    ]
    if args.overview_split in ("benchmark", "indexed", "ledger"):
        seeder = root / "provider_history.py"
        seeder.write_text("""
import asyncio
from pathlib import Path
from atelier_sdk import AtelierDomain

domain = AtelierDomain("provider_history")

@domain.handler("get_config")
async def get_config(_msg):
    return {"values": {}}

async def seed():
    await domain.storage_insert("state", "provider_meta", {
        "status": "ready", "enabled": False, "resource_state_contract": 2,
    })
    await domain.storage_insert("current", "quota", {"status": "unknown"})
    found = 0
    for target in (100, 1000, 10000):
        if Path(f"history-ready-{target}").exists():
            found = target
            continue
        while not Path(f"history-target-{target}").exists():
            await asyncio.sleep(.1)
        async def insert(n):
            rid = f"hist-{n:05d}"
            await domain.storage_insert("res:" + rid, "resource", {
                "resource_id": rid,
                "state": ("released", "stopped", "failed")[n % 3] if Path("indexed-history").exists() else "released",
                "spec_id": "retired-spec",
                "resource_occupied": False,
                "updated_at": f"2026-01-01T{n // 3600:02d}:{n // 60 % 60:02d}:{n % 60:02d}Z",
                "fixture_payload": "x" * 160,
            })
        for start in range(found, target, 20):
            await asyncio.gather(*(insert(n) for n in range(start, min(start + 20, target))))
        found = target
        Path(f"history-ready-{target}").touch()

async def start():
    asyncio.create_task(seed())

asyncio.run(domain.run_async(on_start=start))
""", encoding="utf-8")
        domains.append(d("provider_history", sys.executable, [str(seeder)], {"PYTHONPATH": sdk_path}))
    if args.matrix_supply_error:
        broken = root / "provider_broken.py"
        broken.write_text("""
import asyncio
from pathlib import Path
from atelier_sdk import AtelierDomain

domain = AtelierDomain("provider_broken")

@domain.handler("get_config")
async def get_config(_msg):
    return {"values": {}}

async def fault():
    await domain.storage_insert("state", "provider_meta", {"status":"ready","enabled":True})
    await domain.storage_insert("current", "quota", {"status":"unknown"})
    while not Path("inject-supply-error").exists():
        await asyncio.sleep(.1)
    await domain.storage_insert("res:broken", "resource", {"resource_id":"broken", "state":"invalid"})
    Path("supply-error-injected").touch()
    while not Path("done-with-supply-error").exists():
        await asyncio.sleep(.1)
    await domain.storage_delete(record_id="res:broken")

async def start():
    asyncio.create_task(fault())

asyncio.run(domain.run_async(on_start=start))
""")
        domains.append(d("provider_broken", sys.executable, [str(broken)], {"PYTHONPATH": sdk_path}))
    src_dir = args.real_local_provider_src.resolve(strict=True)
    if not (src_dir/"provider_local"/"domain.py").is_file():
        raise ValueError("Expected the RunnerMeld src directory")
    if args.sdk_node:
        web_src = root / "web"
        web_src.mkdir()
        for file in (src_dir / "web").glob("*.mjs"):
            shutil.copyfile(file, web_src / file.name)
        package_dir = web_src / "node_modules" / "atelier-sdk"
        package_dir.mkdir(parents=True)
        with tarfile.open(args.sdk_node.resolve(strict=True), "r:gz") as package:
            for entry in package.getmembers():
                if entry.isfile() and entry.name.startswith("package/"):
                    path = pathlib.PurePosixPath(entry.name).relative_to("package")
                    if not path.parts or ".." in path.parts or any(":" in part or "\\" in part for part in path.parts):
                        raise ValueError("unsafe SDK archive entry")
                    dest = package_dir.joinpath(*path.parts)
                    dest.parent.mkdir(parents=True, exist_ok=True)
                    dest.write_bytes(package.extractfile(entry).read())
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            web_port = sock.getsockname()[1]
        web_url = f"http://127.0.0.1:{web_port}/api/webhooks/gitea"
        if args.automatic_gitea_setup:
            # d() stores this dictionary by reference until the boot JSON is written.
            driver_env["RM_AUTO_CALLBACK"] = web_url
        if args.automatic_gitea_setup or args.drop_completion:
            Gate.callback_upstream = web_url
        web_domain = d("web", shutil.which("node"), [str(web_src / "domain.mjs")], {})
        web_domain["ports"] = [{"name":"http", "listen":f"127.0.0.1:{web_port}"}]
        domains.append(web_domain)
    provider_args = ["-m", "provider_local.domain"]
    if args.registration_contract:
        provider_args = [str(root / "probe_registration_contract.py")]
    if args.restart_domains:
        (root/"lose-release-reply").touch()
    if args.observe_pending:
        (root/"observe-pending").touch()
    if args.slow_preparation:
        (root/"slow-preparation").touch()
    if args.restart_domains or args.withdraw_before_start or args.claim_during_stop or args.slow_preparation or args.a02_start_fault:
        entry = root / "local_faults.py"
        entry.write_text(r"""
import asyncio
import json
from pathlib import Path
from atelier_sdk import DomainExecutionFailed
from provider_local import domain as local

if Path("slow-preparation").exists():
    import time
    from runnermeld_provider_base.host_runtime import HostRuntime
    real_spawn = HostRuntime.spawn
    spawned = 0
    def slow_spawn(self, *args):
        global spawned
        spawned += 1
        if spawned == 2:
            Path("slow-start-entered").touch()
            time.sleep(26)
        return real_spawn(self, *args)
    HostRuntime.spawn = slow_spawn

# Wrap the real SDK wire handlers, preserving envelope authorization.
create_original = local.domain._handlers["create_resource"]
start_original = local.domain._handlers["start_resource"]

async def start_with_fault(msg):
    path = Path("a02-start-fault")
    if not path.exists():
        return await start_original(msg)
    fault = path.read_text()
    first = not Path("a02-start-fault-injected").exists()
    Path("a02-start-fault-injected").touch()
    with open("a02-start-operations", "a", encoding="ascii") as out:
        out.write(msg.data["operation_id"] + "\n")
    if first and fault == "rejected":
        raise DomainExecutionFailed({"error":{"code":"capacity_unavailable", "retryable":False}})
    reply = await start_original(msg)
    if first and fault == "lost":
        raise DomainExecutionFailed({"error":{"code":"fixture_start_ack_lost", "retryable":True}})
    return reply

stop_original = local.domain._handlers["stop_resource"]
release_original = local.domain._handlers["release_resource"]

async def create_with_held_reply(msg):
    if Path("a02-start-fault").exists():
        with open("a02-create-operations", "a", encoding="ascii") as out:
            out.write(msg.data["operation_id"] + "\n")
    row = await create_original(msg)
    if Path("prestart").exists():
        Path("provider-reserved").touch()
        for _ in range(150):
            if Path("prestart-cancelled").exists():
                break
            await asyncio.sleep(.1)
        else:
            raise RuntimeError("fixture did not cancel queued demand")
        if Path("lose-create-reply").exists():
            raise DomainExecutionFailed({"error":{"code":"fixture_create_ack_lost", "retryable":True}})
    return row

async def stop_after_controlled_claim(msg):
    if Path("claim-during-stop").exists() and msg.data.get("mode") == "graceful":
        Path("idle-selected").touch()
        for _ in range(150):
            if Path("new-job-entered").exists():
                break
            await asyncio.sleep(.1)
        else:
            raise RuntimeError("fixture did not start a new job on the selected Runner")
    return await stop_original(msg)

def count(name):
    with Path(name).open("a", encoding="utf-8") as out:
        out.write("1\n")

if Path("observe-pending").exists():
    notify_changed = local.provider._notify_changed
    async def track_notice(category, record_id=None, **kwargs):
        if category == "resource":
            count("resource-notices")
        return await notify_changed(category, record_id, **kwargs)
    local.provider._notify_changed = track_notice

async def release_with_lost_reply(msg):
    if Path("observe-pending").exists():
        count("release-calls")
    row = await release_original(msg)
    target = Path("idle-gitea-id")
    if Path("lose-release-reply").exists() and target.exists() and row.get("state") == "released" and row["runner_runtime"].get("gitea_runner_id") == int(target.read_text()):
        file = Path("lost-release.json")
        actual = [msg.data["client_ref"], msg.data["resource_id"], msg.data["operation_id"]]
        if not file.exists():
            file.write_text(json.dumps(actual))
            raise DomainExecutionFailed({"error":{"code":"fixture_ack_lost", "retryable":True}})
        assert actual == json.loads(file.read_text())
        Path("release-reobserved").touch()
    return row

local.domain._handlers.update({
    "start_resource": start_with_fault, "create_resource": create_with_held_reply,
    "stop_resource": stop_after_controlled_claim, "release_resource": release_with_lost_reply,
})
asyncio.run(local.domain.run_async(on_start=local._on_start, on_close=local._on_close))
""",encoding="utf-8")
        provider_args = [str(entry)]
    domains.append(d("provider_local", sys.executable, provider_args,
                     {"PYTHONPATH": os.pathsep.join((str(src_dir), sdk_path)),
                      "PYTHONDONTWRITEBYTECODE": "1", "TEMP": str(root), "TMP": str(root),
                      **({"LAB_ASYNC_REG": registration, "LAB_ASYNC_ADMIN": token}
                         if args.registration_contract == "resume" else {})}))
    boot.write_text(json.dumps({"db_path": str(storage/"test.db"), "project_root": str(storage),
                                "domains": domains}), encoding="utf-8")
    if args.overview_split in ("indexed", "ledger"):
        (root / "indexed-history").touch()
        for h in (100, 1000, 10000):
            (root / f"history-target-{h}").touch()
        seed_boot = root / "seed-only.json"
        seed_domains = [info for info in domains if info["domain_id"] == "provider_history"]
        if args.overview_split == "ledger":
            cluster_seed = root / "cluster_history.py"
            cluster_seed.write_text("""
import asyncio
from pathlib import Path
from atelier_sdk import AtelierDomain

domain = AtelierDomain("cluster")

@domain.handler("fixture_noop")
async def fixture_noop(_msg):
    return {}

async def seed():
    async def insert(n):
        id = f"alloc-history-{n:05d}"
        await domain.storage_insert("alloc:" + id, "allocation", {
            "allocation_id": id, "runner_id": id, "provider_id": "provider_history", "spec_id": "retired-spec",
            "labels": [], "create_op_id": "old-" + id, "create_authorized": True, "start_authorized": True,
            "session_phase": "closed", "start_outcome": "confirmed", "cleanup_pending": False, "started_at": "2026-01-01T00:00:00Z",
        })
    for start in range(0, 10000, 20):
        await asyncio.gather(*(insert(n) for n in range(start, start + 20)))
    Path("allocation-history-ready").touch()

async def start():
    asyncio.create_task(seed())

asyncio.run(domain.run_async(on_start=start))
""", encoding="utf-8")
            seed_domains.append(d("cluster", sys.executable, [str(cluster_seed)], {"PYTHONPATH": sdk_path}))
        seed_boot.write_text(json.dumps({"db_path": str(storage/"test.db"), "project_root": str(storage),
            "domains": seed_domains}), encoding="utf-8")
        kernel_bin = str(args.kernel.resolve(strict=True))
        with (root / "seed-only.log").open("wb") as seed_log:
            seed_process = subprocess.Popen([kernel_bin, "--config", str(seed_boot), "--headless"],
                                            cwd=root, stdout=seed_log, stderr=seed_log)
            try:
                deadline = time.monotonic() + 360
                while True:
                    ready = (root / "history-ready-10000").exists()
                    if args.overview_split == "ledger":
                        ready = ready and (root / "allocation-history-ready").exists()
                    if ready:
                        break
                    if seed_process.poll() is not None or time.monotonic() >= deadline:
                        raise AssertionError("disposable history seed failed")
                    time.sleep(.25)
            finally:
                shutdown_kernel(seed_process)
        subprocess.run([kernel_bin, "--config", str(seed_boot), "--rebuild-storage-indexes"],
                       cwd=root, check=True, capture_output=True, timeout=60)
        with closing(sqlite3.connect((storage/"test.db").as_uri()+"?mode=ro", uri=True)) as verify_db:
            ddl = [r[0] for r in verify_db.execute(
                "SELECT sql FROM sqlite_schema WHERE type='index' AND tbl_name='store_provider_history' AND sql IS NOT NULL")]
            assert all(any("json_extract(data" in sql and field in sql for sql in ddl)
                       for field in ("state", "resource_occupied")), ddl
            # Equivalent to v0.0.6's SQL predicate for a single indexed data key
            # and no matching key discovered in params for this isolated table.
            state = """json_extract(data, '$."state"')"""
            present = """json_type(data, '$."state"') IS NOT NULL"""
            plan = [r[3] for r in verify_db.execute(
                f"EXPLAIN QUERY PLAN SELECT record_id,message_id,category,message_type,params,data,created_at,updated_at "
                f"FROM store_provider_history WHERE category=?1 AND ({present} AND {state} IS ?2) "
                f"ORDER BY created_at ASC,record_id ASC", ("resource", "ready"))]
        print(json.dumps({"verified_state_index": True, "verified_occupied_expression_index": True,
                          "equivalent_state_query_plan": plan,
                          "seeded_closed_allocations": 10000 if args.overview_split == "ledger" else 0}), flush=True)
    log = root/"cluster.log"
    with log.open("wb") as out:
        kernel = subprocess.Popen([str(args.kernel.resolve(strict=True)),"--config",str(boot),"--headless"],
                                    cwd=root,stdout=out,stderr=out)
    result = root/"test-result"
    def marker(name):
        if result.exists() and result.read_text() != "passed":
            raise AssertionError(result.read_text())
        return (root/name).exists()
    if args.automatic_gitea_setup:
        def owned_hooks():
            status, hooks = request("/api/v1/admin/hooks")
            assert status == 200
            return [hook for hook in hooks if "rm_hook=" in hook["config"]["url"]]
        wait_for(lambda: marker("hook-created"))
        assert Gate.hook_posts == 2 and Gate.lost_hook_receipts == 1 and Gate.version_reads == 0
        [original] = owned_hooks()
        original_callback = original["config"]["url"]
        original_marker = urllib.parse.urlsplit(original_callback).query
        original_id = original["id"]
        status, unrelated = request("/api/v1/admin/hooks", "POST", {
            "type": "gitea", "active": False, "events": ["push"],
            "config": {"url":web_url, "content_type":"json", "secret":secrets.token_hex(24),
                       "is_system_webhook":"true"},
        })
        assert status == 201
        status, changed = request(f"/api/v1/admin/hooks/{original_id}", "PATCH", {
            "active": False, "events": ["push"],
            "config": {"url": web_url + "/changed?" + original_marker},
        })
        assert status == 200 and not changed["active"]
        cluster_pid = root/"cluster.pid"
        previous = int(cluster_pid.read_text())
        os.kill(previous, 15)
        wait_for(lambda: int(cluster_pid.read_text()) != previous)
        def startup_repaired():
            [hook] = owned_hooks()
            return (hook["id"] == original_id and hook["config"]["url"] == original_callback
                    and hook["active"] and set(hook["events"]) == {"workflow_job", "workflow_run"})
        wait_for(startup_repaired)
        assert Gate.hook_posts == 2, "startup repair must edit in place"
        (root/"hook-cluster-restarted").touch()
    wait_for(lambda: marker("cluster-ready"))
    if args.automatic_gitea_setup:
        def rejects_unsigned():
            try:
                urllib.request.urlopen(urllib.request.Request(
                    web_url, data=b"{}", headers={"X-Gitea-Event":"workflow_job",
                                                  "X-Gitea-Signature":"bad",
                                                  "X-Gitea-Delivery":"invalid-fixture"}), timeout=5)
            except urllib.error.HTTPError as error:
                assert error.code == 401, error.code
                return True
            except urllib.error.URLError:
                return False  # wait for the Web binding, which starts independently
            raise AssertionError("Web accepted an invalid webhook signature")
        wait_for(rejects_unsigned)
    if args.t23:
        before = Gate.queue_reads
        time.sleep(7)
        assert Gate.queue_reads == before, "idle recovery tick queried the Gitea job queue"
    print("Cluster observed idle with zero allocations",flush=True)
    source = root/"fixture"
    workflow = source/".gitea"/"workflows"
    workflow.mkdir(parents=True)
    (workflow/"acceptance.yml").write_text(f"""name: RunnerMeld local acceptance
on: [push]
jobs:
  windows:
    runs-on: {native_label}
    steps:
      - shell: {step_shell}
        run: {sleep_step(12)}
""",encoding="ascii")
    if args.t23:
        (workflow/"acceptance.yml").unlink()
        finish_marker = root / "t23-finish-body"
        if is_windows:
            wait_body = (f"$d = (Get-Date).AddMinutes(5); while (!(Test-Path -LiteralPath '{finish_marker}')) {{ "
                         "if ((Get-Date) -ge $d) { throw 'T23 fixture gate timed out' }; Start-Sleep -Milliseconds 500 }")
        else:
            wait_body = (f"deadline=$((SECONDS+300)); while [ ! -f '{finish_marker}' ]; do "
                         "[ $SECONDS -lt $deadline ] || exit 1; sleep 0.5; done")
        for n in range(4):
            (workflow/f"t23-{n}.yml").write_text(f"""name: T23 {n}
on: [push]
jobs:
  windows:
    runs-on: {native_label}
    steps:
      - shell: {step_shell}
        run: {wait_body}
""", encoding="ascii")
    git=["git","-C",str(source)]
    run(git+["init","-b","master"])
    run(git+["add","."])
    run(git+["-c","user.name=RunnerMeld lab","-c","user.email=runner@example.invalid","commit","-qm","synthetic native job"])
    basic=base64.b64encode(("rmprobe:"+token).encode()).decode()
    env={**os.environ,"GIT_CONFIG_COUNT":"2","GIT_CONFIG_KEY_0":"http.extraHeader","GIT_CONFIG_VALUE_0":f"Authorization: Basic {basic}",
         "GIT_CONFIG_KEY_1":"credential.helper","GIT_CONFIG_VALUE_1":"","GIT_TERMINAL_PROMPT":"0"}
    run(git+["push",url+"/rmprobe/rmprobe.git","master"],env=env)
    jobs="/api/v1/admin/actions/jobs"
    def queued_jobs(expected):
        actual = request(jobs+"?status=queued")[1].get("jobs", [])
        return actual if len(actual) >= expected else None
    if not args.automatic_gitea_setup:
        first_queued = wait_for(lambda: queued_jobs(4 if args.t23 else 1))
        (root/"first-queued.json").write_text(json.dumps(first_queued), encoding="utf-8")
    if args.a02_crossed:
        Gate.block_job_points = True
        point = runner_url + f"/api/v1/repos/rmprobe/rmprobe/actions/jobs/{first_queued[0]['id']}"
        try:
            urllib.request.urlopen(point, timeout=5).close()
            raise AssertionError("fixture Job endpoint was reachable")
        except urllib.error.HTTPError as error:
            assert error.code == 503, error.code
        before_crossed_supply = Gate.job_point_reads
    (root/"trigger").touch()
    if args.a02_start_fault == "rejected":
        wait_for(lambda: marker("rejection-closed"))
        cluster_pid = root/"cluster.pid"
        previous = int(cluster_pid.read_text())
        os.kill(previous, 15)
        wait_for(lambda: int(cluster_pid.read_text()) != previous)
        (root/"trigger-rejected-replay").touch()
        wait_for(lambda: marker("test-result"))
        assert len((root/"a02-create-operations").read_text().splitlines()) == 1
        assert len((root/"a02-start-operations").read_text().splitlines()) == 1
        assert len(request(jobs+"?status=queued")[1]["jobs"]) == 1
        assert not request("/api/v1/admin/actions/runners")[1]["runners"]
        print("Definite first start refusal: one create and one start on the original allocation, exact Local slot released, Gitea job still queued after restart/redelivery", flush=True)
        raise SystemExit(0)
    if args.registration_contract:
        wait_for(lambda: marker("waiting-registration"))
        queued = request(jobs+"?status=queued")[1]["jobs"]
        assert len(queued) == 1
        if args.registration_contract == "unknown":
            wait_for(lambda: marker("release-held"))
            assert request(jobs+"?status=queued")[1]["jobs"][0]["id"] == queued[0]["id"]
            print("Demand still queued: Cluster already sent stop and release", flush=True)
            pid_file = root / "provider_local.pid"
            prior = int(pid_file.read_text())
            # PID comes only from this disposable lab's own launcher.
            os.kill(prior, 15)
            wait_for(lambda: int(pid_file.read_text()) != prior)
            print("Restarted only the isolated Provider before external release confirmation", flush=True)
        if args.registration_contract == "resume":
            wait_for(lambda: marker("accepted-observed"))
            pid_file = root / "provider_local.pid"
            prior = int(pid_file.read_text())
            os.kill(prior, 15)
            wait_for(lambda: int(pid_file.read_text()) != prior)
            # Observe the original operation after process restart before delivering identity.
            wait_for(lambda: marker("accepted-reobserved"))
            (root/"deliver-registration").touch()
            wait_for(lambda: marker("test-result"))
            assert request(jobs+"?status=success")[1]["jobs"][0]["id"] == queued[0]["id"]
            print((root/"registration-evidence").read_text(), flush=True)
            raise SystemExit(0)
        run_path = urllib.parse.urlparse(queued[0]["run_url"]).path
        match = re.search(r"^(?:/api/v1)?(/(?:repos/)?rmprobe/rmprobe/actions/runs/\d+)", run_path)
        assert match, run_path
        cancel_path = match[1].removeprefix("/repos")
        if request("/api/v1/repos" + cancel_path + "/cancel", "POST", {})[0] == 404:
            cancel_run(cancel_path, password)
        wait_for(lambda: request(f"/api/v1/repos/rmprobe/rmprobe/actions/jobs/{queued[0]['id']}")[1].get("conclusion") in {"cancelled", "canceled"})
        (root/"demand-withdrawn").touch()
        wait_for(lambda: marker("test-result"))
        print((root/"registration-evidence").read_text(), flush=True)
        raise SystemExit(0)
    if args.withdraw_before_start:
        wait_for(lambda: marker("provider-reserved"))
        queued = request(jobs+"?status=queued")[1]["jobs"]
        assert len(queued) == 1
        run_path = urllib.parse.urlparse(queued[0]["run_url"]).path
        match = re.search(r"^(?:/api/v1)?(/(?:repos/)?rmprobe/rmprobe/actions/runs/\d+)", run_path)
        assert match, run_path
        cancel_path = match[1].removeprefix("/repos")
        if request("/api/v1/repos" + cancel_path + "/cancel", "POST", {})[0] == 404:
            cancel_run(cancel_path, password)
        def cancelled_detail():
            _, detail = request(f"/api/v1/repos/rmprobe/rmprobe/actions/jobs/{queued[0]['id']}")
            return detail if detail.get("conclusion") == "cancelled" else None
        detail = wait_for(cancelled_detail)
        (root/"prestart-job.json").write_text(json.dumps([detail]), encoding="utf-8")
        (root/"deliver-prestart-cancel").touch()
        wait_for(lambda: marker("test-result"))
        assert not request("/api/v1/admin/actions/runners")[1]["runners"]
        print("Pre-start withdrawal: reserved one slot, canceled queued job, no Runner registered, exact slot returned", flush=True)
        raise SystemExit(0)
    if args.a02_crossed:
        def records(category, owner="cluster"):
            with closing(sqlite3.connect((storage/"test.db").as_uri()+"?mode=ro", uri=True)) as db:
                return [json.loads(data) for (data,) in db.execute(
                    f"SELECT data FROM store_{owner} WHERE category=?", (category,))]
        def paired():
            by_id = {a["allocation_id"]:a for a in records("allocation")}
            supplied = records("supply_request")
            if len(supplied) != 4 or any(row["status"] != "completed" for row in supplied):
                return None
            if not all(by_id[row["allocation_id"]]["gitea_runner_id"] for row in supplied):
                return None
            return {row["job_id"]:by_id[row["allocation_id"]] for row in supplied}
        original = wait_for(paired)
        assert Gate.job_point_reads == before_crossed_supply
        Gate.block_job_points = False  # Actual-job history works through its own API path.
        print("Four native allocations reached running with the source Job endpoint returning 503 and zero Cluster point GETs", flush=True)
        all_jobs = sorted(original)
        first, second, third, fourth = all_jobs
        with closing(sqlite3.connect((root/"lab.sqlite").as_uri()+"?mode=ro", uri=True)) as db:
            uuids = dict(db.execute("SELECT id, uuid FROM action_runner"))
        def admitted(job):
            rid = original[job]["gitea_runner_id"]
            normal_runner_uuids.add(uuids[rid])
            return rid
        prior = int((root/"cluster.pid").read_text())
        os.kill(prior, 15)
        wait_for(lambda: int((root/"cluster.pid").read_text()) != prior)
        # Open the real Gitea fetch gate for the second request's Runner first.
        expected = {first:admitted(second)}
        allow_fetch.set()
        def active():
            return {job["id"]:job["runner_id"] for job in request(jobs+"?status=in_progress")[1]["jobs"]}
        wait_for(lambda: active() == expected)
        expected[second] = admitted(first)
        wait_for(lambda: active() == expected)
        expected[third] = admitted(third)
        wait_for(lambda: active() == expected)
        print("Actual crossed Gitea assignments", sorted(expected.items()), flush=True)
        (root/"crossed-active").touch()
        wait_for(lambda: marker("crossed-active-observed"))
        assert {(row["job_id"], row["runner_id"]) for row in records("resource_jobs")} == set(expected.items())
        cancel = request(f"/api/v1/repos/rmprobe/rmprobe/actions/jobs/{fourth}")[1]
        assert request(f"/api/v1/repos/rmprobe/rmprobe/actions/runs/{cancel['run_id']}/cancel","POST",{})[0] == 200
        cancelled_job = request(f"/api/v1/repos/rmprobe/rmprobe/actions/jobs/{fourth}")[1]
        assert cancelled_job["conclusion"] == "cancelled", cancelled_job
        (root/"crossed-cancel.json").write_text(json.dumps([cancelled_job]), encoding="utf-8")
        assert active() == expected
        finish_marker.touch()
        wait_for(lambda: len(request(jobs+"?status=success")[1]["jobs"]) == 3)
        (root/"crossed-terminal").touch()
        wait_for(lambda: marker("crossed-terminal-observed"))
        actual = records("resource_jobs")
        assert {(row["job_id"], row["runner_id"]) for row in actual if row["status"] == "completed"} == set(expected.items())
        assert {row["allocation_id"] for row in actual} == {original[j]["allocation_id"] for j in (first,second,third)}
        idle = original[fourth]
        def busy_allocations_closed():
            rows = records("allocation")
            return len(rows) == 4 and all(
                row["session_phase"] == "closed" for row in rows if row["allocation_id"] != idle["allocation_id"])
        wait_for(busy_allocations_closed)
        resources = records("resource", "provider_local")
        assert len(resources) == 4
        states = {row["resource_id"]:row["state"] for row in resources}
        assert all(states[original[j]["resource_id"]] == "released" for j in (first,second,third))
        assert states[idle["resource_id"]] == "ready"
        assert sorted((row["job_id"],row["allocation_id"]) for row in records("supply_request")) == sorted(
            (job,row["allocation_id"]) for job,row in original.items())
        assert all(row["status"] == "completed" and not row["cancel_requested"] for row in records("supply_request"))
        print("Four stable supply requests across restart; three real claims completed and released; unclaimed stock Runner still active at observation", flush=True)
        raise SystemExit(0)
    if args.t23:
        if args.slow_preparation:
            wait_for(lambda: marker("slow-start-entered"))
            assert any(row.get("status") == "online" for row in
                request("/api/v1/admin/actions/runners")[1].get("runners", []))
            wait_for(lambda: marker("config-seconds"))
            delay = float((root/"config-seconds").read_text())
            print(f"Config latency during 26s Local preparation: {delay:.3f}s", flush=True)
            if args.slow_preparation == "fixed":
                assert delay < 2, delay
            else:
                assert delay > 20, delay
        wait_for(lambda: marker("four-allocated"))
        def registrations():
            with closing(sqlite3.connect(root/"lab.sqlite")) as db:
                return db.execute("select id,uuid from action_runner order by id").fetchall()
        def online_registrations():
            expected = registrations()
            actual = request("/api/v1/admin/actions/runners")[1].get("runners", [])
            ready = {r["id"] for r in actual if r.get("status") == "online"}
            if len(expected) == 4 and {ident for ident, _ in expected} <= ready:
                return expected
        runners = wait_for(online_registrations)
        print(f"T23: four allocated and online; opening FetchTask gate for three", flush=True)
        idle_id = runners[-1][0]
        normal_runner_uuids.update(uid for _,uid in runners[:3])
        allow_fetch.set()
        def three_started():
            live = request(jobs+"?status=in_progress")[1].get("jobs",[])
            return len(live)==3 and idle_id not in [j["runner_id"] for j in live]
        try:
            wait_for(three_started)
        except RuntimeError as error:
            live = request(jobs+"?status=in_progress")[1].get("jobs", [])
            linked = [(j.get("id"), j.get("runner_id")) for j in live]
            raise RuntimeError(f"T23 claim gate: {linked}; allowed fetches={Gate.fetch_allowed};"
                               f" empty fetches={Gate.fetch_held_empty}") from error
        print("T23: three authorized runners claimed jobs; cancelling the fourth queued job", flush=True)
        pending = request(jobs+"?status=queued")[1].get("jobs",[])
        assert len(pending) == 1, pending
        queued_id = pending[0]["id"]
        run_path = urllib.parse.urlparse(pending[0]["run_url"]).path
        match = re.search(r"^(?:/api/v1)?(/(?:repos/)?rmprobe/rmprobe/actions/runs/\d+)", run_path)
        assert match, run_path
        cancel_path = match[1].removeprefix("/repos")
        if request("/api/v1/repos" + cancel_path + "/cancel", "POST", {})[0] == 404:
            cancel_run(cancel_path, password)
        def cancelled():
            status, job = request(f"/api/v1/repos/rmprobe/rmprobe/actions/jobs/{queued_id}")
            return status==200 and job.get("conclusion") in {"cancelled", "canceled"}
        wait_for(cancelled)
        (root/"idle-gitea-id").write_text(str(idle_id), encoding="ascii")
        (root/"work-cancelled").touch()
        finish_marker.touch()
        if args.claim_during_stop:
            wait_for(lambda: marker("idle-selected"))
            for original in workflow.glob("t23-*.yml"):
                original.unlink()
            marker_path = root / "race-body-entered"
            race_marker_command = f"New-Item -ItemType File -Path '{marker_path}' -Force" if is_windows else f"touch '{marker_path}'"
            (workflow/"racing.yml").write_text(f"""name: Starts before graceful stop
on: [push]
jobs:
  windows:
    runs-on: {native_label}
    steps:
      - shell: {step_shell}
        run: |
          {race_marker_command}
          {sleep_step(25)}
""", encoding="utf-8")
            run(git+["add","."])
            run(git+["-c","user.name=RunnerMeld lab","-c","user.email=runner@example.invalid","commit","-qm","racing fixture job"])
            run(git+["push",url+"/rmprobe/rmprobe.git","master"],env=env)
            if args.hold_racing_claim:
                hold_fetch_for = runners[-1][1]
                (root/"upstream-held-id").write_text(str(idle_id))
            normal_runner_uuids.add(runners[-1][1])
            wait_for(lambda: any(j["runner_id"] == idle_id for j in request(jobs+"?status=in_progress")[1]["jobs"]))
            if args.hold_racing_claim:
                assert fetch_held.wait(5) and not (root/"race-body-entered").exists()
                held_job = next(j["id"] for j in request(jobs+"?status=in_progress")[1]["jobs"] if j["runner_id"] == idle_id)
            else:
                wait_for(lambda: marker("race-body-entered"))
            (root/"new-job-entered").touch()
            if args.hold_racing_claim:
                def idle_compute_closed():
                    with closing(sqlite3.connect(storage/"test.db")) as ledger:
                        row = ledger.execute("select json_extract(data,'$.session_phase') from store_cluster "
                            "where category='allocation' and json_extract(data,'$.gitea_runner_id')=?", (idle_id,)).fetchone()
                    return row == ("closed",)
                wait_for(idle_compute_closed)
                assert not (root/"race-body-entered").exists()
                assert any(j["id"] == held_job and j["runner_id"] == idle_id
                           for j in request(jobs+"?status=in_progress")[1]["jobs"])
                if args.observe_pending:
                    def counters():
                        return (Gate.queue_reads, Gate.runner_reads) + tuple(
                            (root/name).read_text().count("\n") if (root/name).exists() else 0
                            for name in ("release-calls", "resource-notices")
                        )
                    before = counters()
                    time.sleep(10)
                    delta = tuple(b-a for a,b in zip(before, counters()))
                    print("Pending identity in 10s: queue reads, runner reads, release RPCs, resource notices =", delta, flush=True)
                    if args.observe_pending == "fixed":
                        assert delta[0] <= 4 and delta[2] <= 4 and delta[3] <= 2, delta
                    else:
                        assert delta[0] > 4 and delta[2] > 4, delta
                release_fetch.set()
                print("A06: committed FetchTask reply withheld; Runner did not execute; compute closed while Gitea was in_progress", flush=True)
        if args.restart_domains:
            def signaled():
                return list((root / "provider-runtime" / "managed-v1" / "control").glob("*/graceful_signaled"))
            wait_for(signaled)
            for name in ("cluster", "provider_local"):
                pid_file = root / f"{name}.pid"
                prior = int(pid_file.read_text())
                # This PID is written only by our private fixture launcher.
                os.kill(prior, 15)
                wait_for(lambda: int(pid_file.read_text()) != prior)
            print("Restarted both fixture domain processes", flush=True)
        if args.abort_runner:
            active = request(jobs+"?status=in_progress")[1]["jobs"]
            victim = next(j for j in active if j["runner_id"] != idle_id)
            victim_id = victim["runner_id"]
            (root/"abnormal-id").write_text(str(victim_id))
            for identity in (root/"provider-runtime"/"managed-v1"/"work").glob("loc-*/.runner"):
                if json.loads(identity.read_text())["id"] == victim_id:
                    witness = root/"provider-runtime"/"managed-v1"/"control"/identity.parent.name
                    break
            else:
                raise AssertionError("missing fixture Runner identity")
            subprocess.run([str(args.supervisor.resolve(strict=True)), "force", str(witness)],
                           check=True, timeout=5, creationflags=hidden_flags)
            def abnormal_closed():
                with closing(sqlite3.connect(storage/"test.db")) as ledger:
                    rows = ledger.execute(
                        "select json_extract(data,'$.session_phase') from store_cluster "
                        "where category='allocation' and json_extract(data,'$.gitea_runner_id')=?",
                        (victim_id,)).fetchall()
                return rows == [("closed",)]
            wait_for(abnormal_closed)
            assert any(j["id"] == victim["id"] for j in request(jobs+"?status=in_progress")[1]["jobs"]), (
                "fixture did not preserve the upstream in_progress window")
            print("Abnormal exit: Cluster closed the exact resource while its job remained in progress upstream", flush=True)
        wait_for(lambda: marker("result-check") or result.exists())
        success = request(jobs+"?status=success")[1].get("jobs",[])
        if args.claim_during_stop and not args.hold_racing_claim:
            assert len(success) == 4 and idle_id in [j["runner_id"] for j in success], success
            print("A05: selected Runner took a job before Ctrl-Break and completed it before resource release", flush=True)
        else:
            assert len(success)==(2 if args.abort_runner else 3) and idle_id not in [j["runner_id"] for j in success]
        if args.restart_domains:
            assert (root / "lost-release.json").exists()
            assert (root / "release-reobserved").exists()
        print("T23: four native allocations closed; idle Runner exited via " + ("Ctrl-Break" if is_windows else "SIGTERM"),flush=True)
        raise SystemExit(0)

    def done():
        if result.exists():
            raise AssertionError(result.read_text())
        return request(jobs+"?status=success")[1].get("jobs",[])
    finished = wait_for(done)[0]
    code, detail = request(f"/api/v1/repos/rmprobe/rmprobe/actions/jobs/{finished['id']}")
    assert code == 200 and detail["status"] == "completed" and detail["conclusion"] == "success", detail
    assert detail["runner_id"] == finished["runner_id"]
    if detail.get("runner_name") and finished.get("runner_name"):
        assert detail["runner_name"] == finished["runner_name"]
    (root/"job-finished").write_text(f"{detail['runner_id']},{detail['id']}", encoding="ascii")
    wait_for(lambda: marker("ledger-1-closed"))
    print("First native job finished; exact one-shot allocation and real Local slot released", flush=True)
    if args.automatic_gitea_setup:
        [before_delete] = owned_hooks()
        assert before_delete["id"] == original_id and before_delete["config"]["url"] == original_callback
        with closing(sqlite3.connect(root/"cluster-data"/"test.db")) as db:
            earlier = json.loads(db.execute("select data from store_cluster where record_id='global'").fetchone()[0])
        assert earlier["managed_hook"]["verified"]
        assert request(f"/api/v1/admin/hooks/{original_id}", "DELETE")[0] == 204
        (root/"hook-deleted").touch()
        wait_for(lambda: marker("hook-rebuilt"))
        [rebuilt] = owned_hooks()
        hook_id = rebuilt["id"]
        new_url = runner_url + "/api/webhooks/gitea?" + original_marker
        assert hook_id != original_id and rebuilt["config"]["url"] == new_url
        assert Gate.hook_posts == 3, "repeat save must not duplicate a hook"
        assert request(f"/api/v1/admin/hooks/{unrelated['id']}")[1] == unrelated
        assert request("/api/v1/admin/actions/runners/registration-token", "POST")[1]["token"] == registration
    elif args.sdk_node:
        status, hook = request("/api/v1/admin/hooks", "POST", {
            "type": "gitea", "active": True, "events": ["workflow_job", "workflow_run"],
            "config": {"url": runner_url + "/api/webhooks/gitea?fault=complete" if args.drop_completion else web_url,
                       "content_type":"json", "secret":hook_secret, "is_system_webhook":"true"},
        })
        assert status == 201 and hook.get("id"), (status, {k:v for k,v in hook.items() if k != "config"})
        hook_id = hook["id"]
    if args.matrix_supply_error:
        (root / "inject-supply-error").touch()
        wait_for(lambda: marker("supply-error-injected"))
        overview_url = web_url.removesuffix("/webhooks/gitea") + "/overview"
        last_sources = []
        for _ in range(20):
            with urllib.request.urlopen(overview_url, timeout=30) as response:
                overview = json.load(response)
            last_sources = overview["unavailable_sources"]
            slots = overview["cluster"]["matrix_slots"]
            if ("cluster.supply.provider_broken" in last_sources
                and any(r["provider_id"] == "provider_local" for r in slots)):
                break
            time.sleep(.25)
        else:
            raise AssertionError({"unavailable": last_sources,
                                  "online_providers": [p["provider_id"] for p in overview["providers"]]})
        assert not any(r["provider_id"] == "provider_broken" for r in slots), slots
        (root / "done-with-supply-error").touch()
        print("Faulty provider was excluded; valid Local matrix and independent facts remained visible",
              flush=True)
        raise SystemExit(0)
    if args.burst20:
        base = web_url.removesuffix("/webhooks/gitea")
        overview_url = base + "/overview"
        gathered = []
        connected = threading.Event()
        if args.overview_split:
            def read_sse():
                with urllib.request.urlopen(base + "/events", timeout=35) as stream:
                    kind = ""
                    for raw in stream:
                        line = raw.decode().strip()
                        if line.startswith("event: "):
                            kind = line[7:]
                            if kind == "connected":
                                connected.set()
                        elif kind == "invalidate" and line.startswith("data: "):
                            event = json.loads(line[6:])
                            gathered.append((event.get("source"), event.get("category"),
                                             event.get("history_changed"), event.get("include_archive")))
            threading.Thread(target=read_sse, daemon=True).start()
            assert connected.wait(10)
            sizes = {"benchmark": (100, 1000, 10000), "indexed": (10000,), "ledger": (10000,)}
            for size in sizes.get(args.overview_split, ()):
                (root / f"history-target-{size}").touch()
                wait_for(lambda: marker(f"history-ready-{size}"))
                samples = {"full": [], "live": []}
                for _ in range(7):
                    for scope in samples:
                        tick = time.monotonic()
                        with urllib.request.urlopen(overview_url + ("?scope=live" if scope == "live" else ""), timeout=35) as response:
                            body = response.read()
                        elapsed = (time.monotonic() - tick) * 1000
                        view = json.loads(body)
                        assert view["view_status"] == "complete", view["unavailable_sources"]
                        history = [r for r in view["resources"] if r["provider_id"] == "provider_history"]
                        if scope == "full":
                            assert 49 <= len(history) <= 50 and history[0]["resource_id"] == f"hist-{size - 1:05d}", {
                                "size": size, "history_rows": len(history),
                                "first": [r["resource_id"] for r in history[:3]],
                                "providers": [p["provider_id"] for p in view["providers"]],
                            }
                            assert "logs" in view
                        else:
                            assert not history and "logs" not in view
                        samples[scope].append((round(elapsed, 1), len(body)))
                print(json.dumps({"history_rows": size, "state_index_built": args.overview_split in ("indexed", "ledger"), "http_views": {
                    k: {"p50_ms": sorted(x[0] for x in v)[3], "max_ms": max(x[0] for x in v),
                        "max_bytes": max(x[1] for x in v)} for k, v in samples.items()
                }}), flush=True)
            overview_url += "?scope=live"
        blocks = ["name: RunnerMeld 20-job baseline", "on: [push]", "jobs:"]
        for n in range(20):
            command = sleep_step(10)
            if args.drop_completion and n == 0:
                command += "; exit 1"
            blocks += [f"  local-{n:02d}:", f"    runs-on: {native_label}", "    steps:",
                       f"      - shell: {step_shell}", f"        run: {command}"]
        (workflow / "acceptance.yml").write_text("\n".join(blocks) + "\n", encoding="ascii")
        run(git + ["add", "."])
        run(git + ["-c", "user.name=RunnerMeld lab", "-c", "user.email=runner@example.invalid",
                   "commit", "-qm", "twenty synthetic native jobs"])
        started = time.monotonic()
        run(git + ["push", url + "/rmprobe/rmprobe.git", "master"], env=env)
        counts = {}
        maximum_in_progress = maximum_occupied = 0
        observation_samples = incomplete = 0
        phase_order = {phase: index for index, phase in enumerate(("creating", "busy", "releasing", "released"))}
        phases = {}
        busy_samples = set()
        overview_ms = []
        completed = set()
        began = time.monotonic()
        while time.monotonic() - began < 900:
            running = request(jobs + "?status=in_progress&limit=50")[1].get("jobs", [])
            success = request(jobs + "?status=success&limit=50")[1].get("jobs", [])
            failed = request(jobs + "?status=failure&limit=50")[1].get("jobs", []) if args.drop_completion else []
            conclusions = {j["id"]: ("success", j["runner_id"]) for j in success if j["id"] != finished["id"]}
            conclusions.update({j["id"]: ("failure", j["runner_id"]) for j in failed})
            completed = {runner for _, runner in conclusions.values()}
            maximum_in_progress = max(maximum_in_progress, len(running))
            read_started = time.monotonic()
            with urllib.request.urlopen(overview_url, timeout=35) as response:
                overview = json.load(response)
            overview_ms.append(round((time.monotonic() - read_started) * 1000, 1))
            incomplete += overview.get("view_status") == "incomplete"
            observation_samples += 1
            for row in overview.get("cluster", {}).get("runners", []):
                phase = row.get("matrix_state")
                allocation_id = row.get("active_allocation_id")
                assert phase in phase_order and phase_order[phase] >= phases.get(allocation_id, 0), row
                phases[allocation_id] = phase_order[phase]
                if phase == "busy":
                    busy_samples.add(allocation_id)
            # Inspect only the disposable fixture, never write SQL or use it
            # to take scheduling decisions. State comes from the actual domains.
            with closing(sqlite3.connect(root/"cluster-data"/"test.db")) as ledger:
                allocs = [json.loads(r[0]) for r in ledger.execute(
                    "SELECT data FROM store_cluster WHERE category='allocation' AND record_id NOT LIKE 'alloc:alloc-history-%'")]
                resources = [json.loads(r[0]) for r in ledger.execute(
                    "SELECT data FROM store_provider_local WHERE category='resource'")]
            counts = {"closed": sum(a["session_phase"] == "closed" for a in allocs),
                      "allocations": len(allocs), "resources": len(resources),
                      "released": sum(r["state"] == "released" for r in resources),
                      "cleanup_pending": sum(bool(a.get("cleanup_pending")) for a in allocs)}
            maximum_occupied = max(maximum_occupied, counts["allocations"] - counts["closed"])
            if (len(completed) == 20 and counts["closed"] == counts["allocations"]
                and counts["released"] == counts["resources"] and not counts["cleanup_pending"]):
                break
            time.sleep(1)
        else:
            raise AssertionError({"successful": len(completed), **counts})
        assert counts == dict(closed=21, allocations=21, resources=21, released=21, cleanup_pending=0), counts
        assert maximum_occupied <= 4
        for rid in completed:
            assert request(f"/api/v1/admin/actions/runners/{rid}")[0] == 404
        with closing(sqlite3.connect(root/"lab.sqlite")) as db:
            signed = db.execute("SELECT count(*) FROM hook_task WHERE hook_id=? AND is_succeed=1",
                                (hook_id,)).fetchone()[0]
            started_assignments = db.execute(
                "SELECT count(*) FROM hook_task WHERE hook_id=? AND is_succeed=1 "
                "AND event_type='workflow_job' AND json_extract(payload_content,'$.action')='in_progress' "
                "AND json_extract(payload_content,'$.workflow_job.runner_id')>0", (hook_id,)).fetchone()[0]
        assert signed > 0
        if args.drop_completion:
            assert Gate.dropped_job_id in conclusions, (Gate.dropped_job_id, conclusions)
            assert conclusions[Gate.dropped_job_id][0] == "failure"
        def released_history():
            cursor = None
            observed = {}
            while True:
                suffix = "?" + urllib.parse.urlencode({"cursor":cursor}) if cursor else ""
                with urllib.request.urlopen(base + "/history" + suffix, timeout=10) as response:
                    page = json.load(response)
                for row in page["jobs"]:
                    if row["job_id"] in conclusions:
                        observed[row["job_id"]] = (row["conclusion"], row["runner_id"], row["phase"])
                cursor = page["next_cursor"]
                if cursor is None:
                    break
            return len(observed) == 20 and all(
                observed[jid] == (conclusion, runner, "released")
                for jid, (conclusion, runner) in conclusions.items())
        wait_for(released_history)
        if args.overview_split:
            for essential in (("provider_local", "resource", False, False), ("provider_local", "resource", True, True),
                              ("cluster", "resource_jobs", False, False), ("cluster", "resource_jobs", True, True)):
                assert essential in gathered, (essential, sorted(set(map(str, gathered))))
            print(json.dumps({"observed_sse_history_hints": len([
                hint for hint in gathered if isinstance(hint[2], bool)
            ])}), flush=True)
        ordered = sorted(overview_ms)
        print(json.dumps({"scenario": "isolated_native_burst20", "successful": sum(outcome == "success" for outcome, _ in conclusions.values()),
            "failed": sum(outcome == "failure" for outcome, _ in conclusions.values()),
            "dropped_completion_job_id": Gate.dropped_job_id,
            "released_history_rows": len(conclusions),
            "elapsed_s": round(time.monotonic() - started, 1), "peak_running_sampled": maximum_in_progress,
            "peak_occupied_sampled": maximum_occupied, "signed_deliveries": signed,
            "signed_start_events_with_runner_id": started_assignments,
            "overview_samples": observation_samples, "incomplete_overview_samples": incomplete,
            "allocation_ids_seen": len(phases), "allocation_ids_seen_busy": len(busy_samples),
            "overview_p50_ms": ordered[len(ordered)//2],
            "overview_p95_ms": ordered[(95 * len(ordered) - 1)//100],
            "temporary_gitea_identities_removed": len(completed)}, indent=2), flush=True)
        raise SystemExit(0)
    if args.a02_redelivery:
        before_signed = (Gate.queued_reads, Gate.job_point_reads)
        Gate.block_job_points = True
    run(git+["-c","user.name=RunnerMeld lab","-c","user.email=runner@example.invalid",
             "commit","--allow-empty","-qm","second synthetic native job"])
    run(git+["push",url+"/rmprobe/rmprobe.git","master"],env=env)
    if not args.sdk_node:
        second_queued = wait_for(lambda: queued_jobs(1))
        (root/"second-queued.json").write_text(json.dumps(second_queued), encoding="utf-8")
    (root/"trigger-second").touch()
    if args.a02_redelivery:
        def second_supply_completed():
            with closing(sqlite3.connect((storage/"test.db").as_uri()+"?mode=ro", uri=True)) as db:
                return db.execute(
                    "SELECT count(*) FROM store_cluster WHERE category='supply_request' "
                    "AND json_extract(data,'$.job_id')<>? AND json_extract(data,'$.status')='completed'",
                    (finished["id"],),
                ).fetchone()[0]
        wait_for(second_supply_completed)
        delta = (Gate.queued_reads - before_signed[0], Gate.job_point_reads - before_signed[1])
        assert delta == (0, 0), delta
        print("Normal signed queued job through confirmed supply: zero queued-list GETs and zero source Job GETs", flush=True)
        Gate.block_job_points = False
    def other_finished():
        if result.exists():
            raise AssertionError(result.read_text())
        return next((job for job in request(jobs+"?status=success")[1].get("jobs",[])
                     if job["id"] != finished["id"]), None)
    second = wait_for(other_finished)
    code, exact = request(f"/api/v1/repos/rmprobe/rmprobe/actions/jobs/{second['id']}")
    assert code == 200 and exact["conclusion"] == "success"
    assert exact["runner_id"] != detail["runner_id"]
    if exact.get("runner_name") and detail.get("runner_name"):
        assert exact["runner_name"] != detail["runner_name"]
    (root/"second-job-finished").write_text(f"{exact['runner_id']},{exact['id']}", encoding="ascii")
    wait_for(lambda: marker("test-result"))
    assert result.read_text() == "passed"
    if args.sdk_node:
        with closing(sqlite3.connect(root/"lab.sqlite")) as db:
            delivered = db.execute(
                "select event_type, response_content from hook_task where hook_id=? and is_succeed=1",
                (hook_id,),
            ).fetchall()
        assert any(event in ("workflow_job", "workflow_run") and
                   json.loads(response).get("status") == 202 for event, response in delivered), delivered
        assert Gate.unfiltered_history_reads == 0, "Resource job history scanned all Gitea jobs"
        print("Real Gitea system hook delivered a signed event to Web (HTTP 202); no synthetic second-job wake", flush=True)
    if args.automatic_gitea_setup:
        for rid, name in external_runners:
            status, observed = request(f"/api/v1/admin/actions/runners/{rid}")
            assert status == 200 and observed["name"] == name and not observed["busy"]
        with closing(sqlite3.connect(root/"cluster-data"/"test.db")) as db:
            cfg = json.loads(db.execute("select data from store_cluster where record_id='global'").fetchone()[0])
            assert cfg["managed_hook"]["id"] == hook_id and cfg["managed_hook"]["verified"]
            assert cfg["default_registration_token"] == registration
        assert earlier["webhook_secret"] == cfg["webhook_secret"]
        assert earlier["managed_hook"]["owner"] == cfg["managed_hook"]["owner"]
        print("Automatic setup: real permission error; version route unused; failed and lost creates recovered; startup repaired in place; deleted hook rebuilt with new callback; unrelated hook and Runners unchanged", flush=True)
    if args.a02_start_fault:
        starts = (root/"a02-start-operations").read_text().splitlines()
        assert len(starts) == 2, starts
        assert len(set(starts)) == len(starts)
        print("First start fault resolved without another successful allocation", args.a02_start_fault, flush=True)
    if args.a02_redelivery:
        from concurrent.futures import ThreadPoolExecutor
        def supply_snapshot():
            with closing(sqlite3.connect((storage/"test.db").as_uri()+"?mode=ro", uri=True)) as db:
                return db.execute("SELECT record_id, data FROM store_cluster WHERE category IN ('supply_request','allocation') ORDER BY record_id").fetchall()
        with closing(sqlite3.connect((root/"lab.sqlite").as_uri()+"?mode=ro",uri=True)) as db:
            [(captured, delivery)] = db.execute(
                "SELECT payload_content, uuid FROM hook_task WHERE hook_id=? AND event_type='workflow_job' "
                "AND json_extract(payload_content,'$.action')='queued'", (hook_id,)).fetchall()
        raw = captured.encode()
        witness = supply_snapshot()
        assert len(witness) == 4
        pid_file = root/"cluster.pid"
        prior = int(pid_file.read_text())
        os.kill(prior,15)
        wait_for(lambda: int(pid_file.read_text()) != prior)
        import hmac
        signature = hmac.digest(hook_secret.encode(), raw, "sha256").hex()
        def replay(i):
            req = urllib.request.Request(web_url, data=raw, method="POST", headers={
                "Content-Type":"application/json", "X-Gitea-Event":"workflow_job",
                "X-Gitea-Signature":signature, "X-Gitea-Delivery":delivery if i % 2 else f"replay-{i}",
            })
            try:
                with urllib.request.urlopen(req,timeout=10) as resp:
                    return resp.status == 202
            except urllib.error.HTTPError:
                return False
        wait_for(lambda: replay(1))
        with ThreadPoolExecutor(max_workers=8) as pool:
            assert all(pool.map(replay, range(16)))
        assert supply_snapshot() == witness
        print("Restart plus 16 concurrent signed replays left request and allocation rows byte-identical", flush=True)
    print("Second job used a distinct one-shot Runner, Allocation and real Local slot; both closed", flush=True)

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
    if gateway is not None:
        allow_fetch.set()
        release_fetch.set()
        gateway.shutdown()
        gateway.server_close()
    if kernel is not None and kernel.poll() is None:
        shutdown_kernel(kernel)
    if root.exists():
        # Lab-only finalizer. The helper only targets children it owns.
        supervisor = str(args.supervisor.resolve(strict=True))
        for witness in (root / "provider-runtime" / "managed-v1" / "control").glob("loc-*"):
            if witness.is_dir() and not (witness / "exited").exists() and not (witness / "never_started").exists():
                subprocess.run([supervisor,"force",str(witness)], capture_output=True,
                               timeout=5, creationflags=hidden_flags)
    if server is not None and server.poll() is None:
        server.terminate()
        server.wait(timeout=10)
    sandbox.cleanup()
