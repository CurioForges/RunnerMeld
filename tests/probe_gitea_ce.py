"""Disposable real-Gitea contract probe, not a Cluster end-to-end test.

Use official, independently verified Gitea CE and act_runner binaries. The
probe works entirely on loopback with two synthetic host-mode jobs.
"""
import argparse
import base64
import json
import os
import pathlib
import socket
import subprocess
import tempfile
import time
import urllib.error
import urllib.request
from urllib.parse import urlparse

options = argparse.ArgumentParser(description=__doc__)
options.add_argument("--gitea", type=pathlib.Path, required=True)
options.add_argument("--runner", type=pathlib.Path, required=True)
args = options.parse_args()
gitea_bin = args.gitea.resolve(strict=True)
runner_bin = args.runner.resolve(strict=True)
os.umask(0o077)
sandbox = tempfile.TemporaryDirectory(prefix="runnermeld-ce-contract-")
root = pathlib.Path(sandbox.name)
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
[actions]
ENABLED=true
[log]
MODE=console
LEVEL=warn
""".strip())
gitea = [str(gitea_bin), "-c", str(ini)]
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
try:
    with (root/"server.log").open("wb") as log:
        children.append(subprocess.Popen(gitea + ["web"], stdout=log, stderr=log))
    def ready():
        try:
            status, data = request("/api/v1/version")
            return data if status == 200 else None
        except OSError:
            return None
    print("server", wait_for(ready), flush=True)
    run(gitea+["admin", "user", "create", "--username", "rmprobe", "--email", "runner@example.invalid",
        "--admin", "--random-password", "--must-change-password=false"])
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
    for name in ("alpha", "beta"):
        dest = root / name
        dest.mkdir()
        exe = str(runner_bin)
        run([exe, "register", "--no-interactive", "--instance", url, "--token", runner_token,
             "--name", f"rmprobe-{name}", "--labels", "rm-ce-lab:host", "--ephemeral"], cwd=dest)
        with (dest/"runner.log").open("wb") as log:
            children.append(subprocess.Popen([exe, "daemon"],cwd=dest,stdout=log,stderr=log))
    def runners():
        return request(runner_api)[1].get("runners", [])
    registered = wait_for(lambda: runners() if len(runners())==2 else None)
    print("registered", [(r['id'], r['name'], r.get('status'), r.get('ephemeral')) for r in registered], flush=True)
    alpha = next(r for r in registered if r['name']=='rmprobe-alpha')
    path = f"{runner_api}/{alpha['id']}"
    code, _ = request(path, "PATCH", {"disabled":True})
    print("pause status", code, "pause readback", request(path)[1].get('disabled'), flush=True)
    if code not in (200,204) or request(path)[1].get("disabled") is not True:
        raise RuntimeError("real pause API did not commit/read back disabled state")
    source = root/"fixture"
    (source/".gitea"/"workflows").mkdir(parents=True)
    (source/".gitea"/"workflows"/"dual.yml").write_text("""name: RunnerMeld local acceptance
on: [push]
jobs:
  one:
    runs-on: rm-ce-lab
    steps:
      - run: sleep 15
  two:
    runs-on: rm-ce-lab
    steps:
      - run: sleep 15
""")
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
    def both_succeeded():
        done = view("success")
        return done if len(done) == 2 else None
    done = wait_for(both_succeeded)
    for j in done:
        job_status, exact = request(f"/api/v1/repos/rmprobe/rmprobe/actions/jobs/{j['id']}")
        assert job_status == 200 and exact["id"] == j["id"]
        assert exact["runner_name"] == j["runner_name"] and exact["runner_id"] == runner_ids[j["runner_name"]]
        assert exact["status"] == "completed" and exact["conclusion"] == "success"
    print("completed", [(j["id"], j.get("status"), j.get("runner_name")) for j in done], flush=True)
finally:
    for proc in reversed(children):
        proc.terminate()
    for proc in reversed(children):
        try:
            proc.wait(timeout=3)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
    sandbox.cleanup()
