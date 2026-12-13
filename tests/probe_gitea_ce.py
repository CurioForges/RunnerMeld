"""Disposable real-Gitea contract probe, not a Cluster end-to-end test.

Use official, independently verified Gitea CE and act_runner binaries. The
probe works entirely on loopback with two synthetic host-mode jobs.
"""
import argparse
import base64
import json
import http.server
import threading
import os
import pathlib
import signal
import sys
import socket
import subprocess
import tempfile
import secrets
import time
import uuid
import urllib.error
import urllib.request
from urllib.parse import urlparse

options = argparse.ArgumentParser(description=__doc__)
options.add_argument("--gitea", type=pathlib.Path, required=True)
options.add_argument("--runner", type=pathlib.Path, required=True)
options.add_argument("--host-idle", action="store_true", help="Exercise autonomous native idle expiry and an in-flight Gitea claim")
options.add_argument("--a02-events", action="store_true", help="Capture target-version signed queued, replay, rerun and cancel events")
options.add_argument("--graceful", action="store_true",
                     help="Check native signal delivery and completion of work already executing")
options.add_argument("--hold-claim-response", action="store_true",
                     help="Also test native shutdown while the isolated server's claim reply is undelivered")
options.add_argument("--work-root", type=pathlib.Path, help="Parent for the disposable lab")
options.add_argument("--cluster-supervisor", type=pathlib.Path, help="Use the production Local supervisor to deliver native shutdown")
options.add_argument("--provider-supervisor", type=pathlib.Path,
                     help="Use the standalone Local Provider helper (not a full Provider chain)")
options.add_argument("--local-provider", action="store_true",
                     help="Exercise Local Provider with a fixture store and real CE/native Runner")
args = options.parse_args()
if args.local_provider and not args.provider_supervisor:
    options.error("--local-provider requires --provider-supervisor")
if args.cluster_supervisor and args.provider_supervisor:
    options.error("Choose a single supervisor")
supervisor = args.provider_supervisor or args.cluster_supervisor
if args.host_idle and not args.provider_supervisor:
    options.error("--host-idle uses the shared --provider-supervisor")
if (args.hold_claim_response or supervisor) and not (args.graceful or args.host_idle):
    options.error("--hold-claim-response and supervisor options require --graceful")

# cmd.exe/CI may have no console. A hidden private console ensures the
# Ctrl-Break targets only a test-owned Runner process group.
if args.graceful and not supervisor and os.name == "nt" and os.environ.get("RM_TEST_PRIVATE_CONSOLE") != "1":
    startup = subprocess.STARTUPINFO()
    startup.dwFlags |= subprocess.STARTF_USESHOWWINDOW
    startup.wShowWindow = subprocess.SW_HIDE
    raise SystemExit(subprocess.call(
        [sys.executable, str(pathlib.Path(__file__).resolve()), *sys.argv[1:]],
        env={**os.environ, "RM_TEST_PRIVATE_CONSOLE":"1"},
        creationflags=subprocess.CREATE_NEW_CONSOLE, startupinfo=startup,
        stdout=sys.stdout, stderr=sys.stderr,
    ))

supervisor_children = {}
def launch_daemon(argv, dest, log):
    if supervisor:
        runtime = root / "supervised"
        rid = f"local-alloc-{uuid.uuid4()}"
        witness = runtime / "runners" / (rid + ".launch")
        executable = str(supervisor.resolve(strict=True))
        flags = subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0
        if args.provider_supervisor:
            subprocess.run([executable, "prepare", str(witness)], check=True, creationflags=flags)
            command = [executable, "run", str(witness), argv[0], argv[-1]]
        else:
            witness.mkdir(parents=True)
            (witness / "lock").touch()
            command = [executable, "--supervise-local", rid, argv[0], argv[-1]]
        process = subprocess.Popen(command,
            cwd=dest, stdout=log, stderr=log, creationflags=flags,
            env={**os.environ, "RUNNERMELD_CLUSTER_RUNTIME_DIR":str(runtime)})
        supervisor_children[process.pid] = witness
        return process
    flags = subprocess.CREATE_NEW_PROCESS_GROUP if args.graceful and os.name == "nt" else 0
    return subprocess.Popen(argv, cwd=dest, stdout=log, stderr=log, creationflags=flags)

def assert_supervised_exit(process):
    if witness := supervisor_children.get(process.pid):
        assert (witness / "graceful_signaled").exists(), "supervisor did not record signal delivery"
        assert (witness / "exited").exists(), "supervisor did not observe child exit"
        assert not (witness / "stop_requested").exists(), "ordinary withdrawal requested hard stop"

def native_shutdown(process):
    if process.poll() is not None:
        raise AssertionError("Runner was not alive at signal delivery")
    if witness := supervisor_children.get(process.pid):
        assert (witness / "graceful_capable").exists()
        if args.provider_supervisor:
            flags = subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0
            subprocess.run([str(args.provider_supervisor.resolve(strict=True)), "graceful", str(witness)],
                           check=True, creationflags=flags)
        else:
            (witness / "graceful_requested").touch()
        return
    if os.name == "nt":
        import ctypes
        kernel = ctypes.WinDLL("kernel32", use_last_error=True)
        api = kernel.GenerateConsoleCtrlEvent
        api.argtypes = (ctypes.c_uint, ctypes.c_uint)
        api.restype = ctypes.c_int
        if not api(signal.CTRL_BREAK_EVENT, process.pid):
            raise ctypes.WinError(ctypes.get_last_error())
    else:
        process.send_signal(signal.SIGTERM)

gitea_bin = args.gitea.resolve(strict=True)
runner_bin = args.runner.resolve(strict=True)
os.umask(0o077)
sandbox = tempfile.TemporaryDirectory(prefix="runnermeld-ce-contract-", dir=args.work_root)
root = pathlib.Path(sandbox.name).resolve()
home = root / "disposable-home"
home.mkdir()
os.environ["HOME"] = str(home)
with socket.socket() as sock:
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
url = f"http://127.0.0.1:{port}"
ini = root / "lab.ini"
ini.write_text(f"""
APP_NAME=RunnerMeld disposable verification lab
RUN_MODE=prod
[database]
DB_TYPE=sqlite3
PATH={root}/lab.sqlite
[server]
HTTP_ADDR=127.0.0.1
HTTP_PORT={port}
ROOT_URL={url}/
DISABLE_SSH=true
SSH_ROOT_PATH={root}/disposable-home/.ssh
APP_DATA_PATH={root}/data
[repository]
ROOT={root}/repos
DEFAULT_REPO_UNITS=repo.code,repo.actions
[security]
INSTALL_LOCK=true
[service]
DISABLE_REGISTRATION=true
[webhook]
ALLOWED_HOST_LIST=127.0.0.1/32
[actions]
ENABLED=true
[log]
MODE=console
LEVEL=warn
""".strip())
gitea = [str(gitea_bin), "--work-path", str(root), "--custom-path", str(root/"custom"), "-c", str(ini)]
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
    for _ in range(120):
        val = func()
        if val:
            return val
        time.sleep(0.25)
    raise RuntimeError("timed out")
children = []
runner_processes = {}
transport = None
capture = None
deliver_reply = threading.Event()
observed_fetch = threading.Event()

class FixtureTransport(http.server.BaseHTTPRequestHandler):
    """Delay only successful FetchTask replies from this loopback test server."""
    def log_message(self, *_):
        pass

    def do_POST(self):
        if not self.path.startswith("/api/actions/"):
            self.send_error(404)
            return
        data = self.rfile.read(int(self.headers.get("Content-Length", "0")))
        allowed = {"accept", "authorization", "content-type", "connect-protocol-version",
                   "connect-timeout-ms", "x-runner-uuid", "x-runner-token", "x-runner-version"}
        headers = {key: val for key, val in self.headers.items() if key.lower() in allowed}
        req = urllib.request.Request(url+self.path, headers=headers, data=data, method="POST")
        try:
            with urllib.request.urlopen(req, timeout=7) as upstream:
                body = upstream.read()
                status = upstream.status
                content_type = upstream.headers.get("Content-Type", "application/proto")
        except urllib.error.HTTPError as error:
            status, body = error.code, error.read()
            content_type = error.headers.get("Content-Type", "application/json")
        if status == 200 and self.path.endswith("/FetchTask"):
            observed_fetch.set()
            if not deliver_reply.wait(40):
                return
        try:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        except OSError:
            pass

try:
    with (root/"server.log").open("wb") as log:
        children.append(subprocess.Popen(gitea + ["web"], cwd=root, stdout=log, stderr=log))
    def ready():
        try:
            status, data = request("/api/v1/version")
            return data if status == 200 else None
        except OSError:
            return None
    print("server", wait_for(ready), flush=True)
    password = secrets.token_urlsafe(28)
    run(gitea+["admin", "user", "create", "--username", "rmprobe", "--email", "runner@example.invalid",
        "--admin", "--password", password, "--must-change-password=false"])
    token = run(gitea+["admin", "user", "generate-access-token", "--username", "rmprobe",
        "--token-name", "disposable", "--scopes", "all", "--raw"]).splitlines()[-1]
    runner_token = run(gitea+["actions", "generate-runner-token"]).splitlines()[-1]
    jobs_api = '/api/v1/admin/actions/jobs'
    runner_api = '/api/v1/admin/actions/runners'
    print("admin endpoints", {p:request(p)[0] for p in (jobs_api, runner_api)}, flush=True)
    print("global registration token read endpoint", request(runner_api+"/registration-token")[0], flush=True)
    if request(jobs_api)[0] != 200 or request(runner_api)[0] != 200:
        raise RuntimeError("this real CE does not provide the required admin endpoints")
    rc, _ = request("/api/v1/user/repos", "POST", {"name":"rmprobe","private":True,"default_branch":"master"})
    if rc != 201:
        raise RuntimeError(f"fixture repository create HTTP {rc}")
    print("runner", run([str(runner_bin), "--version"]), flush=True)
    print("fixture created; registration mode: ephemeral", flush=True)
    if args.host_idle:
        sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / "src"))
        from runnermeld_provider_base.host_runtime import HostRuntime, require_idle_runner
        from runnermeld_provider_base.host_bundle import host_target
        from runnermeld_provider_base.host_control import read
        from provider_circleci.native_host import FACT_PREFIX, encode_grant, run_one_shot
        from provider_circleci.session import HostIdentity

        require_idle_runner(runner_bin)
        os.environ["RUNNERMELD_IDLE_CLAIM_SECONDS"] = "8"
        helper = args.provider_supervisor.resolve(strict=True)

        def native_host(name):
            return HostRuntime(root/name, root/(name+"-witness"), helper, runner_bin)

        # Real Gitea, real signed CircleCI host payload and shared bootstrap.
        # CircleCI's API and VM are outside this loopback case.
        class CircleLoopbackHost(HostRuntime):
            # Preserve the grant's HTTPS requirement without adding a machine-wide
            # root certificate. The real native exchange runs against loopback CE.
            def register(self, target, token):
                assert target["url"] == url.replace("http:", "https:", 1)
                super().register({**target, "url": url}, token)

            def identity(self, target):
                return super().identity({**target, "url": url})

        host = CircleLoopbackHost(root/"circleci-idle", root/"circleci-idle-witness", helper, runner_bin)
        scope = HostIdentity(str(uuid.uuid4()), str(uuid.uuid4()), 1, "1"*40, "cci-"+("2"*32), "op-start-idle")
        key = os.urandom(32)
        idle_target = {"url":url.replace("http:", "https:", 1),"labels":["rm-idle"],"name":"rm-idle","mode":"ephemeral"}
        facts = []
        run_one_shot(host, scope, encode_grant(scope,key,idle_target,runner_token), publish=facts.append)
        decoded = [read(wire.removeprefix(FACT_PREFIX), key, **scope.scope(), lane="fact") for wire in facts]
        assert [phase for _, phase, _ in decoded] == ["registered","running","exited"], (
            decoded, (host.work/"daemon.log").read_text(encoding="utf-8"))
        assert (host.witness/"exited").is_file()
        assert not (host.witness/"graceful_requested").exists() and not (host.witness/"stop_requested").exists()
        assert "idle claim deadline expired" in (host.work/"daemon.log").read_text(encoding="utf-8")
        print("CircleCI host path: signed registered/running/native exited at its own idle deadline", flush=True)

        # Delay delivery of a real FetchTask response after Gitea has committed
        # it. The timeout elapses while the native RPC is still in flight.
        transport = http.server.ThreadingHTTPServer(("127.0.0.1",0), FixtureTransport)
        threading.Thread(target=transport.serve_forever, daemon=True).start()
        relay = f"http://127.0.0.1:{transport.server_port}"
        work = root / "idle-race-source"
        workflow = work/".gitea/workflows/claim.yml"
        workflow.parent.mkdir(parents=True)
        marker = (root/"claimed-job-running").as_posix()
        if os.name == "nt":
            shell = "pwsh"
            steps = f"New-Item -ItemType File -Path '{marker}' -Force\n          Start-Sleep -Seconds 4"
        else:
            shell = "bash"
            steps = f"touch '{marker}'\n          sleep 4"
        workflow.write_text(f"""name: native idle race
on: [push]
jobs:
  claim:
    runs-on: rm-idle-race
    steps:
      - shell: {shell}
        run: |
          {steps}
""", encoding="utf-8")
        git = ["git","-C",str(work)]
        for argv in (["init","-b","master"],["add","."],["-c","user.name=Local lab","-c","user.email=lab@example.invalid","commit","-qm","native claim"]):
            run(git+argv)
        auth = base64.b64encode(("rmprobe:"+token).encode()).decode()
        env = {**os.environ,"GIT_CONFIG_COUNT":"2","GIT_CONFIG_KEY_0":"http.extraHeader",
               "GIT_CONFIG_VALUE_0":"Authorization: Basic "+auth,"GIT_CONFIG_KEY_1":"credential.helper",
               "GIT_CONFIG_VALUE_1":"","GIT_TERMINAL_PROMPT":"0"}
        run(git+["push",url+"/rmprobe/rmprobe.git","master"],env=env)
        [queued] = wait_for(lambda: request(jobs_api+"?status=queued")[1]["jobs"])
        race = native_host("real-race")
        race.register({"url":relay,"labels":["rm-idle-race"],"name":"rm-idle-race","mode":"ephemeral"},runner_token)
        race.control("prepare")
        process = race.spawn(*host_target())
        children.append(process)
        assert observed_fetch.wait(40)
        claimed = wait_for(lambda: request(jobs_api+"?status=in_progress")[1]["jobs"])[0]
        assert claimed["id"] == queued["id"] and claimed["runner_id"] > 0
        time.sleep(9)
        assert process.poll() is None and not pathlib.Path(marker).exists()
        deliver_reply.set()
        wait_for(lambda: pathlib.Path(marker).exists())
        assert process.poll() is None
        finished = wait_for(lambda: request(jobs_api+"?status=success")[1]["jobs"])[0]
        assert finished["id"] == queued["id"] and finished["runner_id"] == claimed["runner_id"]
        assert process.wait(timeout=10) == 0 and (race.witness/"exited").is_file()
        assert not (race.witness/"graceful_requested").exists() and not (race.witness/"stop_requested").exists()
        print(f"Gitea committed Job {queued['id']} before expiry; delayed response crossed the deadline and completed on the same native Runner", flush=True)
        raise SystemExit(0)

    if args.a02_events:
        import hmac
        from http.cookiejar import CookieJar
        from urllib.parse import urlencode

        secret = secrets.token_hex(24)
        seen = []

        class Capture(http.server.BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def do_POST(self):
                raw = self.rfile.read(int(self.headers["Content-Length"]))
                assert hmac.compare_digest(hmac.digest(secret.encode(), raw, "sha256").hex(),
                                           self.headers["X-Gitea-Signature"])
                kind = self.headers["X-Gitea-Event"]
                payload = json.loads(raw)
                status = 202
                if kind == "workflow_job" and payload["action"] == "queued" and not seen:
                    status = 503
                if kind == "workflow_job":
                    seen.append((payload, raw, self.headers["X-Gitea-Delivery"], status))
                self.send_response(status)
                self.end_headers()

        capture = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Capture)
        threading.Thread(target=capture.serve_forever, daemon=True).start()
        repo = "/api/v1/repos/rmprobe/rmprobe"
        hook_status, hook = request(repo + "/hooks", "POST", {"type":"gitea","active":True,
            "events":["workflow_job","workflow_run"],"config":{
                "url":f"http://127.0.0.1:{capture.server_port}/gitea",
                "content_type":"json","secret":secret,
            }})
        assert hook_status == 201
        source = root / "event-source"
        workflow = source / ".gitea/workflows/a02.yml"
        workflow.parent.mkdir(parents=True)
        workflow.write_text("name: a02\non: [push]\njobs:\n  sample:\n    runs-on: [a02-x64, a02-match]\n"
                            "    steps:\n      - run: echo isolated-a02\n", encoding="utf-8")
        git = ["git", "-C", str(source)]
        run(git+["init","-b","master"])
        run(git+["add","."])
        run(git+["-c","user.name=A02 lab","-c","user.email=runner@example.invalid","commit","-qm","isolated jobs"])
        basic = base64.b64encode(("rmprobe:"+token).encode()).decode()
        env = {**os.environ,"GIT_CONFIG_COUNT":"2","GIT_CONFIG_KEY_0":"http.extraHeader",
               "GIT_CONFIG_VALUE_0":f"Authorization: Basic {basic}","GIT_CONFIG_KEY_1":"credential.helper",
               "GIT_CONFIG_VALUE_1":"","GIT_TERMINAL_PROMPT":"0"}
        run(git+["push",url+"/rmprobe/rmprobe.git","master"],env=env)
        payload, raw, delivery, status = wait_for(lambda: seen)[0]
        job = payload["workflow_job"]
        assert status == 503 and payload["action"] == "queued" and job["status"] == "queued"
        assert job["labels"] == ["a02-x64", "a02-match"]
        assert payload["repository"]["html_url"] == url + "/rmprobe/rmprobe"
        [listed] = request(jobs_api+"?status=queued")[1]["jobs"]
        point = request(repo+f"/actions/jobs/{job['id']}")[1]
        for key in ("id","status","labels","run_attempt"):
            assert point[key] == listed[key] == job[key]
        browser = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(CookieJar()))
        login = url + "/user/login"
        browser.open(login, timeout=8).read()
        browser.open(urllib.request.Request(login, headers={"Origin":url,"Referer":login},
            data=urlencode({"user_name":"rmprobe","password":password}).encode()),timeout=8).read()
        page = f"{url}/rmprobe/rmprobe/settings/hooks/{hook['id']}"
        with browser.open(page, timeout=8) as response:
            assert "/user/login" not in response.geturl()
            response.read()
        time.sleep(3)  # Observe whether the rejected delivery reappears before explicit replay.
        retry_count = sum(event[1] == raw for event in seen)
        with browser.open(urllib.request.Request(page+"/replay/"+delivery,
                headers={"Origin":url,"Referer":page},data=b""),timeout=8) as response:
            response.read()
        replay = wait_for(lambda: [event for event in seen[1:] if event[1] == raw])[0]
        assert replay[3] == 202
        print("queued delivery copies before explicit replay", retry_count,
              "replay body identical; delivery ID reused", replay[2] == delivery, flush=True)
        native = root / "event-runner"
        native.mkdir()
        cfg = native / "runner.yaml"
        cfg.write_text("runner:\n  fetch_interval: 1s\ncache:\n  enabled: false\n", encoding="utf-8")
        exe = str(runner_bin)
        run([exe,"register","--no-interactive","--instance",url,"--token",runner_token,
             "--name","a02-external","--labels","a02-x64:host,a02-match:host","--ephemeral","-c",str(cfg)],cwd=native)
        with (native/"runner.log").open("wb") as log:
            proc = launch_daemon([exe,"daemon","-c",str(cfg)],native,log)
            children.append(proc)
        def event_for(action, job_id):
            return next((p["workflow_job"] for p, _, _, _ in seen
                         if p["action"] == action and p["workflow_job"]["id"] == job_id),None)
        claimed = wait_for(lambda: event_for("in_progress",job["id"]))
        ended = wait_for(lambda: event_for("completed",job["id"]))
        assert claimed["runner_id"] > 0 and ended["runner_id"] == claimed["runner_id"] and ended["conclusion"] == "success"
        assert proc.wait(timeout=12) == 0
        run_path = f"{repo}/actions/runs/{job['run_id']}"
        assert request(run_path+"/rerun","POST",{})[0] == 201
        repeated = wait_for(lambda: next((p["workflow_job"] for p,_,_,_ in seen
            if p["action"] == "queued" and p["workflow_job"]["id"] != job["id"]),None))
        assert repeated["run_id"] == job["run_id"] and repeated["run_attempt"] == job["run_attempt"] + 1
        assert request(run_path+"/cancel","POST",{})[0] == 200
        cancelled = wait_for(lambda: event_for("completed",repeated["id"]))
        assert cancelled["status"] == "completed" and cancelled["conclusion"] == "cancelled" and cancelled["runner_id"] == 0
        assert request(run_path+f"/jobs/{repeated['id']}/rerun","POST",{})[0] == 201
        rerun_job = wait_for(lambda: next((p["workflow_job"] for p,_,_,_ in seen
            if p["action"] == "queued" and p["workflow_job"]["id"] not in {job["id"], repeated["id"]}),None))
        assert rerun_job["run_id"] == job["run_id"] and rerun_job["run_attempt"] == repeated["run_attempt"] + 1
        assert request(run_path+"/cancel","POST",{})[0] == 200
        print("queued, claimed, successful, rerun queued, cancelled, single-job rerun", json.dumps([
            {key:row.get(key) for key in ("id","run_id","run_attempt","labels","status","conclusion","runner_id")}
            for row in (job,claimed,ended,repeated,cancelled,rerun_job)]),flush=True)
        raise SystemExit(0)
    if args.local_provider:
        import asyncio
        from copy import deepcopy
        sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / "src"))
        from provider_local.domain import LocalComputeProvider
        from test_provider_local import FakeSdk

        class RestartableStore(FakeSdk):
            # Avoid sharing mutable record dictionaries across reads/restarts.
            async def storage_query(self, *a, **kw):
                return deepcopy(await super().storage_query(*a, **kw))

            async def storage_insert(self, record_id, category, data, upsert=True):
                return await super().storage_insert(record_id, category, deepcopy(data), upsert)

        async def provider_probe():
            sdk = RestartableStore()
            provider = LocalComputeProvider(sdk)
            await provider.bootstrap()
            cfg = {"workspace_root": str(root / "local-provider"), "runner_binary": str(runner_bin),
                   "runner_supervisor": str(args.provider_supervisor.resolve(strict=True))}
            settings = (await provider.get_redacted_config())["values"]
            sid = settings["spec_capacities"][0]["spec_id"]
            await provider.set_config({"values": cfg})
            common = {"runner_contract": 1, "client_ref": "alloc-provider-probe"}
            create = {**common, "operation_id": "create", "spec_id": sid}
            reserve = await provider.create_resource(create)
            rid = reserve["resource_id"]
            common["resource_id"] = rid
            start = {**common, "operation_id": "start", "registration_token": runner_token,
                     "admin_api_token": token, "runner": {"url": url, "name": "rm-provider-probe",
                     "labels": ["rm-provider-idle"], "mode": "ephemeral"}}
            stop = {**common, "operation_id": "stop", "mode": "graceful"}
            release = {**common, "operation_id": "release", "admin_api_token": token}
            try:
                record = await provider.start_resource(start)
                assert record["runner_runtime"]["phase"] in {"start_authorized", "running"}, record
                gids = record["runner_runtime"]["gitea_runner_id"]
                for _ in range(100):
                    record = await provider.store.load_resource(rid)
                    await provider.managed.observe(record, cfg)
                    code, row = request(f"{runner_api}/{gids}")
                    if record["runner_runtime"]["phase"] == "running" and code == 200 and row.get("status") == "online":
                        break
                    await asyncio.sleep(.2)
                else:
                    raise AssertionError("native Local Provider Runner did not become online")
                assert (await provider.release_resource(release))["state"] == "ready", "no trustworthy exit yet"
                # Recreate Provider over the same store; the standalone helper still owns the child.
                provider = LocalComputeProvider(sdk)
                await provider.bootstrap()
                assert (await provider.create_resource(create))["resource_id"] == rid
                await provider.stop_resource(stop)
                await provider.stop_resource(stop)
                for _ in range(100):
                    record = await provider.release_resource(release)
                    if record["state"] == "released":
                        break
                    await asyncio.sleep(.2)
                else:
                    raise AssertionError(f"Local Provider did not confirm release: {record}")
                assert record["runner_runtime"]["phase"] == "exited"
                assert record["runner_runtime"]["gitea_runner_id"] == gids
                # Gitea still reports an idle stopped Runner online until the
                # server expires its heartbeat. That must not occupy compute.
                for _ in range(100):
                    if record["runner_runtime"]["cleanup"] == "complete":
                        break
                    assert record["state"] == "released"
                    await asyncio.sleep(1)
                    record = await provider.release_resource(release)
                else:
                    raise AssertionError(f"identity cleanup did not settle: {record}; Gitea status={request(f'{runner_api}/{gids}')[1].get('status')}")
                assert request(f"{runner_api}/{gids}")[0] == 404
                assert str(token) not in json.dumps(sdk.store) and str(runner_token) not in json.dumps(sdk.store)
                print("Local Provider: real registration/start, stable identity across reconstruction, graceful stop, exact exit and release, cleanup confirmed", flush=True)
            finally:
                record = await provider.store.load_resource(rid)
                if record and record["runner_runtime"]["phase"] not in {"reserved", "never_started", "exited"}:
                    try:
                        provider.managed.host(cfg, record).control("force")
                        for _ in range(100):
                            if provider.managed.host(cfg, record).control("inspect") in {"exited", "never_started"}:
                                break
                            await asyncio.sleep(.1)
                    except (OSError, subprocess.SubprocessError):
                        pass

        asyncio.run(provider_probe())
    names = ("alpha", "beta", "idle") if args.graceful else ("alpha", "beta")
    for name in names:
        dest = root / name
        dest.mkdir()
        exe = str(runner_bin)
        label = "rm-idle-only" if name == "idle" else "rm-ce-lab"
        argv = [exe, "daemon"]
        if args.graceful:
            cfg = dest / "runner.yaml"
            cfg.write_text("runner:\n  shutdown_timeout: 60s\n", encoding="utf-8")
            argv.extend(("-c", str(cfg)))
        run([exe, "register", "--no-interactive", "--instance", url, "--token", runner_token,
             "--name", f"rmprobe-{name}", "--labels", label + ":host", "--ephemeral"], cwd=dest)
        with (dest/"runner.log").open("wb") as log:
            process = launch_daemon(argv, dest, log)
            runner_processes[name] = process
            children.append(process)
    def runners():
        return request(runner_api)[1].get("runners", [])
    registered = wait_for(lambda: runners() if len(runners()) == len(names) else None)
    if args.graceful:
        def logs(name):
            return (root/name/"runner.log").read_text(encoding="utf-8", errors="replace")
        wait_for(lambda: "declare successfully" in logs("idle"))
        native_shutdown(runner_processes["idle"])
        assert runner_processes["idle"].wait(timeout=8) == 0
        assert_supervised_exit(runner_processes["idle"])
        assert "shutdown initiated" in logs("idle")
        print("native signal: idle Runner observed shutdown and exited normally", flush=True)
    print("registered", [(r['id'], r['name'], r.get('status'), r.get('ephemeral')) for r in registered], flush=True)
    alpha = next(r for r in registered if r['name']=='rmprobe-alpha')
    path = f"{runner_api}/{alpha['id']}"
    code, _ = request(path, "PATCH", {"disabled":True})
    print("pause status", code, "pause readback", request(path)[1].get('disabled'), flush=True)
    if code not in (200,204) or request(path)[1].get("disabled") is not True:
        raise RuntimeError("real pause API did not commit/read back disabled state")
    source = root/"fixture"
    (source/".gitea"/"workflows").mkdir(parents=True)
    marker_paths = [root/"job-one-started", root/"job-two-started"]
    workflow = "name: RunnerMeld local acceptance\non: [push]\njobs:\n"
    for name, marker in zip(("one", "two"), marker_paths):
        marker_path = marker.as_posix()
        if os.name == "nt":
            start = "New-Item -ItemType File -Path '" + marker_path.replace("'", "''") + "'"
            shell = "pwsh"
            pause = "Start-Sleep -Seconds 20"
        else:
            import shlex
            start = "touch " + shlex.quote(marker_path)
            shell = "bash"
            pause = "sleep 20"
        workflow += f"  {name}:\n    runs-on: rm-ce-lab\n    steps:\n      - shell: {shell}\n        run: |\n          {start}\n          {pause}\n"
    (source/".gitea"/"workflows"/"dual.yml").write_text(workflow, encoding="utf-8")
    git=["git","-C",str(source)]
    run(git+["init","-b","master"])
    run(git+["add", "."])
    run(git+["-c","user.name=RunnerMeld lab","-c","user.email=runner@example.invalid","commit","-qm","synthetic dual runner jobs"])
    basic=base64.b64encode(("rmprobe:"+token).encode()).decode()
    env={**os.environ,"GIT_CONFIG_COUNT":"1","GIT_CONFIG_KEY_0":"http.extraHeader","GIT_CONFIG_VALUE_0":f"Authorization: Basic {basic}"}
    run(git+["push",url+"/rmprobe/rmprobe.git","master"],env=env)
    def view(status):
        return request(jobs_api+"?status="+status)[1].get("jobs", [])
    active=wait_for(lambda: view("in_progress"))
    print("with alpha paused",[(j['id'],j.get('runner_name'),j.get('status')) for j in active],
          "queued", [(j['id'],j.get('labels')) for j in view("queued")],flush=True)
    assert all(j.get('runner_name')=="rmprobe-beta" for j in active)
    if args.graceful:
        status, observed_idle = request(path)
        assert status == 200 and observed_idle["id"] == alpha["id"] and not observed_idle["busy"]
        print("native signal race: idle snapshot before the selected Runner began its job", flush=True)
    assert request(path,"PATCH",{"disabled":False})[0] in (200,204)
    def both_running():
        active = view("in_progress")
        return active if len(active) == 2 else None
    both = wait_for(both_running)
    assert {j.get('runner_name') for j in both}=={"rmprobe-alpha","rmprobe-beta"}
    runner_ids = {r["name"]: r["id"] for r in registered}
    for j in both:
        assert j["runner_id"] == runner_ids[j["runner_name"]]
        repo = (j.get("repository") or {}).get("full_name")
        urls = [urlparse(j.get(key, "")).path for key in ("url", "html_url", "run_url")]
        assert repo == "rmprobe/rmprobe" or any("/rmprobe/rmprobe/" in path for path in urls)
    print("overlapping assignments", [(j["id"], j["runner_name"], j["runner_id"]) for j in both], flush=True)
    assert request(path, "PATCH", {"disabled": True})[0] in (200, 204)
    after_pause = view("in_progress")
    assert {j["id"] for j in after_pause} == {j["id"] for j in both}
    print("pause did not cancel already-running jobs", sorted(j["id"] for j in after_pause), flush=True)
    if args.graceful:
        wait_for(lambda: all(marker.exists() for marker in marker_paths))
        native_shutdown(runner_processes["alpha"])
        wait_for(lambda: "shutdown initiated" in logs("alpha"))
        assert runner_processes["alpha"].poll() is None, "active job did not retain its Runner"
    def both_succeeded():
        done = view("success")
        return done if len(done) == 2 else None
    done = wait_for(both_succeeded)
    assigned = {j["id"]: (j["runner_id"], j["runner_name"]) for j in both}
    for j in done:
        job_status, exact = request(f"/api/v1/repos/rmprobe/rmprobe/actions/jobs/{j['id']}")
        assert job_status == 200 and exact["id"] == j["id"]
        rid, name = assigned[j["id"]]
        assert exact["runner_id"] == j["runner_id"] == rid
        assert all(not row.get("runner_name") or row["runner_name"] == name for row in (j, exact))
        assert exact["status"] == "completed" and exact["conclusion"] == "success"
    if args.graceful:
        assert runner_processes["alpha"].wait(timeout=10) == 0
        assert_supervised_exit(runner_processes["alpha"])
        assert "cancelled in progress jobs during shutdown" not in logs("alpha")
        print("native signal: already executing job finished successfully before its Runner exited", flush=True)
    print("completed", [(j["id"], j.get("status"), j.get("runner_name")) for j in done], flush=True)
    if args.hold_claim_response:
        delayed_marker = (root/"held-job-ran").as_posix()
        delayed_workflow = (workflow.replace("rm-ce-lab", "rm-held-claim")
                             .replace(marker_paths[0].as_posix(), delayed_marker))
        delayed_workflow = delayed_workflow.split("  two:\n", 1)[0]
        (source/".gitea"/"workflows"/"dual.yml").write_text(delayed_workflow, encoding="utf-8")
        run(git+["add", "."])
        run(git+["-c","user.name=RunnerMeld lab","-c","user.email=runner@example.invalid",
                 "commit","-qm","synthetic delayed response"])
        run(git+["push",url+"/rmprobe/rmprobe.git","master"],env=env)
        pending = wait_for(lambda: view("queued"))
        assert len(pending) == 1
        job_id = pending[0]["id"]
        transport = http.server.ThreadingHTTPServer(("127.0.0.1", 0), FixtureTransport)
        threading.Thread(target=transport.serve_forever, daemon=True).start()
        relay = f"http://127.0.0.1:{transport.server_port}"
        dest = root/"delayed"
        dest.mkdir()
        cfg = dest/"runner.yaml"
        cfg.write_text("runner:\n  shutdown_timeout: 60s\n  fetch_timeout: 30s\n", encoding="utf-8")
        exe = str(runner_bin)
        run([exe, "register", "--no-interactive", "--instance", relay, "--token", runner_token,
             "--name", "rmprobe-held", "--labels", "rm-held-claim:host", "--ephemeral"], cwd=dest)
        with (dest/"runner.log").open("wb") as log:
            proc = launch_daemon([exe, "daemon", "-c", str(cfg)], dest, log)
            children.append(proc)
        assert observed_fetch.wait(12), "no successful fixture FetchTask upstream"
        job = wait_for(lambda: next((job for job in view("in_progress")
                                     if job["id"] == job_id and job.get("runner_name") == "rmprobe-held"), None))
        assert job["runner_id"] > 0 and not deliver_reply.is_set()
        native_shutdown(proc)
        assert proc.wait(timeout=8) == 0
        assert_supervised_exit(proc)
        assert "shutdown initiated" in logs("delayed")
        assert not (root/"held-job-ran").exists()
        assert any(j["id"] == job_id and j["runner_id"] == job["runner_id"] for j in view("in_progress"))
        deliver_reply.set()
        print("native signal: committed assignment stayed in progress immediately after Runner exited without receiving its reply", flush=True)
finally:
    if capture is not None:
        capture.shutdown()
        capture.server_close()
    deliver_reply.set()
    if transport is not None:
        transport.shutdown()
        transport.server_close()
    for proc in reversed(children):
        if proc.poll() is None:
            if witness := supervisor_children.get(proc.pid):
                (witness / "stop_requested").touch()
            else:
                proc.terminate()
    for proc in reversed(children):
        try:
            proc.wait(timeout=3)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
    sandbox.cleanup()
