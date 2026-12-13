"""Exercise the A02 scheduler on Kernel 0.0.7 with disposable fixture messages."""

import argparse
import asyncio
from contextlib import closing
from hashlib import sha256
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
from uuid import uuid4

BULK = 300
UNKNOWN = 1
TAIL = 1000
PROVIDER = "provider_local"
SPEC = "linux-x64"
STAMP = "2026-01-01T00:00:00Z"


def seed(url):
    from atelier_sdk import AtelierDomain

    domain = AtelierDomain("cluster")

    @domain.handler("fixture_noop")
    async def noop(_):
        return {}

    async def write():
        await domain.storage_insert("global", "config", {
            "gitea_url": url, "admin_api_token": "lab-admin",
            "default_registration_token": "lab-registration", "allow_instance_token_lookup": True,
        })

        async def row(job, status, labels, phase=None):
            key = "supply:" + sha256(f"{url}\n{job}".encode()).hexdigest()
            alloc = f"alloc-fixture-{job}"
            if phase:
                await domain.storage_insert("alloc:"+alloc, "allocation", {
                    "allocation_id": alloc, "runner_id": alloc, "provider_id": PROVIDER, "spec_id": SPEC,
                    "labels": [], "create_op_id": "op-cr-"+alloc, "create_authorized": True,
                    "start_authorized": phase == "closed", "start_outcome": "pending", "session_phase": phase,
                    "gitea_url": url, "cleanup_pending": False, "started_at": STAMP,
                })
            await domain.storage_insert(key, "supply_request", {
                "request_id": key, "job_id": job, "run_attempt": 1, "gitea_url": url,
                "repository": ["fixture", "fixture"], "labels": labels, "status": status,
                "cancel_requested": False, "allocation_id": alloc, "created_at": STAMP, "updated_at": STAMP,
                "pending": True, "inflight": status != "waiting",
            })

        # Exact durable crash state, with no Provider receipt or resource.
        await row(UNKNOWN, "allocating", ["local"], "requesting")
        for offset in range(0, BULK*2, 16):
            await asyncio.gather(*(row(n+100, "waiting" if n%2 else "recovering",
                ["unavailable-"+"x"*10000], "closed" if n%2 == 0 else None)
                for n in range(offset, min(BULK*2, offset+16))))
        await row(TAIL, "waiting", ["local", "linux-x64"])
        Path("seeded").touch()

    async def start():
        asyncio.create_task(write())

    asyncio.run(domain.run_async(on_start=start))


def provider():
    from atelier_sdk import AtelierDomain, DomainExecutionFailed

    domain = AtelierDomain(PROVIDER)
    rows = {}

    def log(name, data):
        with Path(name).open("a", encoding="utf-8") as out:
            out.write(json.dumps(data)+"\n")

    async def save(row):
        await domain.storage_insert("res:"+row["resource_id"], "resource", row, upsert=True)

    @domain.handler("get_cluster_supply")
    async def supply(_):
        return {"version":1, "provider_id":PROVIDER, "display_name":"Fixture", "enabled":True,
                "pools":[], "occupied":[], "linked":{}, "quota":{"status":"unknown","dimensions":[]},
                "specs":[{"spec_id":SPEC,"os":"linux","arch":"x64","managed_runner":True,
                          "enabled":True,"allocatable":True,"supply_stage":"healthy","capacity":1,
                          "active_count":len(rows),"pool_id":None,"gpu":None}]}

    @domain.handler("create_resource")
    async def create(message):
        data = message.data
        client, op = data["client_ref"], data["operation_id"]
        log("creates", [client, op])
        if client == f"alloc-fixture-{UNKNOWN}":
            # The original managed contract has no durable negative receipt.
            raise DomainExecutionFailed({"error":{"code":"capacity_unavailable","retryable":True}})
        if client not in rows:
            rows[client] = {"client_ref":client, "resource_id":"fixture-resource", "spec_id":SPEC,
                            "runner_contract":1, "state":"ready", "lifecycle_mode":"ephemeral",
                            "runner_runtime":{"phase":"reserved","cleanup":"none","operations":{"create":{"id":op}}}}
            await save(rows[client])
        return rows[client]

    @domain.handler("start_resource")
    async def launch(message):
        data = message.data
        row = rows[data["client_ref"]]
        runtime = row["runner_runtime"]
        log("starts", [data["client_ref"], data["operation_id"]])
        runtime.update(phase="start_authorized", target=data["runner"], gitea_runner_id=73)
        runtime["operations"]["start"] = {"id":data["operation_id"]}
        await save(row)
        return row

    @domain.handler("confirm_fixture")
    async def confirm(_):
        row, = rows.values()
        row["runner_runtime"]["phase"] = "running"
        await save(row)
        return {}

    asyncio.run(domain.run_async())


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
        if self.path.startswith("/api/v1/repos/fixture/fixture/actions/jobs/"):
            self.respond({"id":int(self.path.rsplit("/", 1)[1]), "status":"queued"})
        elif self.path.startswith("/api/v1/admin/actions/jobs?") and "in_progress" in self.path:
            self.respond({"jobs":[]})
        elif self.path.startswith("/api/v1/admin/actions/runners?"):
            self.respond({"runners":[]})
        else:
            self.send_error(404)

    def do_POST(self):
        if self.path == "/api/v1/admin/actions/runners/registration-token":
            self.respond({"token":"lab-registration"})
        else:
            self.send_error(404)


def eventually(read, accept=bool, seconds=75):
    end = time.monotonic()+seconds
    last = None
    while time.monotonic() < end:
        try:
            last = read()
            if accept(last):
                return last
        except (OSError, ValueError, subprocess.SubprocessError) as error:
            last = error
        time.sleep(.15)
    raise AssertionError(last)


def probe(kernel, cluster, sdk, directory, url):
    db = directory/"probe.db"
    pipe = f"a02-scope-{uuid4().hex}"
    env = {**os.environ, "ATELIER_CONTROL_TOKEN":uuid4().hex, "PYTHONPATH":str(sdk),
           "TMP":str(directory), "TEMP":str(directory), "TMPDIR":str(directory)}

    def command(*args):
        completed = subprocess.run([kernel, *args], cwd=directory, env=env, capture_output=True, timeout=25)
        value = json.loads(completed.stdout or b"{}")
        if completed.returncode:
            raise ValueError(value or completed.stderr.decode(errors="replace"))
        return value

    def control(action, *args):
        return command("control", action, *args, "--pipe", pipe)["data"]

    def attach(name, executable, arguments):
        spec = directory/f"{name}.json"
        spec.write_text(json.dumps({"domain_id":name,"command":str(executable),"args":arguments,
                                    "working_dir":str(directory),"auto_restart":False}))
        control("attach", "--spec", spec)

    def call(target):
        return command("call", target, "{}", "--db", db)["data"]

    def ledger(category):
        with closing(sqlite3.connect(db.as_uri()+"?mode=ro", uri=True)) as conn:
            return [json.loads(row[0]) for row in conn.execute("SELECT data FROM store_cluster WHERE category=?", (category,))]

    def requests():
        return {row["job_id"]:row for row in ledger("supply_request")}

    def calls(file):
        return list(map(json.loads,(directory/file).read_text().splitlines()))

    with (directory/"kernel.log").open("wb") as log:
        proc = subprocess.Popen([kernel,"--control-pipe",pipe,"--control-token",env["ATELIER_CONTROL_TOKEN"],
                                 "--db",db,"--root",directory,"--headless"],
                                cwd=directory,env=env,stdout=log,stderr=log)
        try:
            eventually(lambda: control("ping"), lambda v: v is not None)
            script = str(Path(__file__).resolve())
            attach("cluster", sys.executable, [script,"--seed",url])
            eventually(lambda: (directory/"seeded").is_file())
            control("detach", "cluster")
            attach(PROVIDER, sys.executable, [script,"--fixture-provider"])
            eventually(lambda: call(PROVIDER+".get_cluster_supply"))
            attach("cluster", cluster, [])
            eventually(lambda: call("cluster.get_config"))
            eventually(lambda: requests()[TAIL], lambda row: row["status"] == "recovering")
            assert len(requests()) == BULK*2+2
            for status in ("waiting","recovering"):
                assert sum(len(json.dumps(row)) for row in requests().values() if row["status"] == status) > 2*1024*1024
            assert calls("starts") == [[f"alloc-fixture-{TAIL}",f"op-start-alloc-fixture-{TAIL}"]]
            unknown_identity = [f"alloc-fixture-{UNKNOWN}", f"op-cr-alloc-fixture-{UNKNOWN}"]
            eventually(lambda: calls("creates"), lambda attempts: unknown_identity in attempts)
            before = calls("creates").count(unknown_identity)
            control("detach", "cluster")
            attach("cluster", cluster, [])
            eventually(lambda: calls("creates").count(unknown_identity) > before)
            assert requests()[TAIL]["status"] == "recovering"
            call(PROVIDER+".confirm_fixture")
            eventually(lambda: call("cluster.reconcile"), lambda _: requests()[TAIL]["status"] == "completed")
            diagnostics = call("cluster.reconcile")["incomplete_actions"]
            assert len(diagnostics) == 33 and len(set(diagnostics)) == 33, diagnostics
            assert diagnostics[-1] == f"additional_pending_requests:{BULK*2+1-32}", diagnostics
            retained = requests()[UNKNOWN]
            assert retained["status"] == "recovering" and retained["allocation_id"] == unknown_identity[0]
            assert {tuple(x) for x in calls("creates")} == {tuple(unknown_identity),
                    (f"alloc-fixture-{TAIL}",f"op-cr-alloc-fixture-{TAIL}")}
            assert len([entry for entry in calls("creates") if entry[0] != unknown_identity[0]]) == 1
            assert len(calls("starts")) == 1
            print(f"Native bounded cursor over {BULK*2+2} rows; compatible tail reserved once and completed only on running")
            print("Ordinary create rejection after restart retained the original Provider, client_ref and operation ID")
        finally:
            proc.terminate()
            proc.wait(timeout=10)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kernel",type=Path)
    parser.add_argument("--cluster",type=Path)
    parser.add_argument("--sdk-python",type=Path)
    parser.add_argument("--work-root",type=Path)
    parser.add_argument("--seed",help=argparse.SUPPRESS)
    parser.add_argument("--fixture-provider",action="store_true",help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.seed:
        seed(args.seed)
        return
    if args.fixture_provider:
        provider()
        return
    if not (args.kernel and args.cluster and args.sdk_python and args.work_root):
        parser.error("kernel, cluster, sdk-python and work-root are required")
    with tempfile.TemporaryDirectory(prefix="a02-scope-",dir=args.work_root.resolve()) as temp, \
         ThreadingHTTPServer(("127.0.0.1",0),ActionsFixture) as server:
        worker = threading.Thread(target=server.serve_forever,daemon=True)
        worker.start()
        directory = Path(temp)
        try:
            probe(args.kernel.resolve(),args.cluster.resolve(),args.sdk_python.resolve(),directory,
                  f"http://127.0.0.1:{server.server_port}")
        except Exception:
            if (directory/"kernel.log").exists():
                print((directory/"kernel.log").read_text(errors="replace")[-4500:],file=sys.stderr)
            raise
        finally:
            server.shutdown()
            worker.join()


if __name__ == "__main__":
    main()
