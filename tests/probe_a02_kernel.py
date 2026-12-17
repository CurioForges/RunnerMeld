"""Exercise the A02 scheduler on Kernel 0.0.7 with disposable fixture messages."""

import argparse
import asyncio
from contextlib import closing
from hashlib import sha256
import hmac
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
HOOK_SECRET = "a02-fixture-signature"


def seed(url, backlog):
    from atelier_sdk import AtelierDomain

    domain = AtelierDomain("cluster")

    @domain.handler("fixture_noop")
    async def noop(_):
        return {}

    async def write():
        await domain.storage_insert("global", "config", {
            "gitea_url": url, "admin_api_token": "lab-admin",
            "default_registration_token": "lab-registration", "allow_instance_token_lookup": True,
            "webhook_secret": HOOK_SECRET,
        })
        if not backlog:
            Path("seeded").touch()
            return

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
    rejected = False

    def reject_once(action):
        nonlocal rejected
        fault = Path("provider-rejection")
        if not rejected and fault.exists() and fault.read_text() == action:
            rejected = True
            raise DomainExecutionFailed({"error":{"code":"capacity_unavailable","retryable":False}})

    def log(name, data):
        with Path(name).open("a", encoding="utf-8") as out:
            out.write(json.dumps(data)+"\n")

    async def save(row):
        await domain.storage_insert("res:"+row["resource_id"], "resource", row, upsert=True)

    @domain.handler("get_cluster_supply")
    async def supply(message):
        fault = Path("supply-failures")
        if not fault.exists() and message.source_domain == "cluster":
            Path("initial-supply-read").touch()
        if fault.exists():
            remaining = int(fault.read_text())
            log("supply-attempts", [time.monotonic(), remaining > 0])
            if remaining:
                fault.write_text(str(remaining - 1))
                raise DomainExecutionFailed({"error":{"code":"storage_error","retryable":True}})
        specs = [SPEC, SPEC+"-alternative"] if Path("provider-rejection").exists() else [SPEC]
        return {"version":1, "provider_id":PROVIDER, "display_name":"Fixture", "enabled":True,
                "pools":[], "occupied":[], "linked":{}, "quota":{"status":"unknown","dimensions":[]},
                "specs":[{"spec_id":sid,"os":"linux","arch":"x64","managed_runner":True,
                          "enabled":True,"allocatable":True,"supply_stage":"healthy","capacity":1,
                          "active_count":sum(row["spec_id"] == sid and row["state"] != "released"
                                             for row in rows.values()),"pool_id":None,"gpu":None}
                         for sid in specs]}

    @domain.handler("create_resource")
    async def create(message):
        data = message.data
        client, op = data["client_ref"], data["operation_id"]
        log("creates", [client, op])
        reject_once("create")
        if client == f"alloc-fixture-{UNKNOWN}":
            # The original managed contract has no durable negative receipt.
            raise DomainExecutionFailed({"error":{"code":"capacity_unavailable","retryable":True}})
        if client not in rows:
            rows[client] = {"client_ref":client, "resource_id":"fixture-resource-"+client, "spec_id":data["spec_id"],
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
        reject_once("start")
        runtime.update(phase="start_authorized", target=data["runner"], gitea_runner_id=73)
        runtime["operations"]["start"] = {"id":data["operation_id"]}
        await save(row)
        return row

    @domain.handler("stop_resource")
    async def stop(message):
        data = message.data
        row = rows[data["client_ref"]]
        row["runner_runtime"]["phase"] = "never_started"
        await save(row)
        return row

    @domain.handler("release_resource")
    async def release(message):
        data = message.data
        row = rows[data["client_ref"]]
        row["state"] = "released"
        row["runner_runtime"]["operations"]["release"] = {"id":data["operation_id"]}
        await save(row)
        log("releases", [data["client_ref"], data["operation_id"]])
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
            self.server.job_point_reads += 1
            self.send_error(503)
        elif self.path.startswith("/api/v1/admin/actions/jobs?") and "in_progress" in self.path:
            self.respond({"jobs":[]})
        elif self.path.startswith("/api/v1/admin/actions/runners?"):
            self.respond({"runners":[]})
        else:
            self.send_error(404)

    def do_POST(self):
        if self.path == "/api/v1/admin/actions/runners/registration-token":
            failing = self.server.token_failures > 0
            self.server.token_attempts.append((time.monotonic(), failing))
            if failing:
                self.server.token_failures -= 1
                self.send_error(503)
                return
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


def probe(kernel, cluster, sdk, directory, server, supply_failures, write_fault, provider_rejection, token_failures):
    url = f"http://127.0.0.1:{server.server_port}"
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

    def call(target, data=None):
        return command("call", target, json.dumps(data or {}), "--db", db)["data"]

    def deliver(job, action):
        document = {"id":job, "status":action}
        if action == "queued":
            document["labels"] = ["local", "linux-x64"]
        else:
            document["conclusion"] = "cancelled"
        raw = json.dumps({"action":action,"workflow_job":document,
                          "repository":{"html_url":url+"/fixture/fixture"}})
        result = call("cluster.handle_gitea_webhook", {
            "event":"workflow_job", "delivery_id":f"fixture-{action}-{job}", "raw_body":raw,
            "signature":hmac.digest(HOOK_SECRET.encode(), raw.encode(), "sha256").hex(),
        })
        assert result["accepted"], result
        return result["accepted"]

    def ledger(category):
        with closing(sqlite3.connect(db.as_uri()+"?mode=ro", uri=True)) as conn:
            return [json.loads(row[0]) for row in conn.execute("SELECT data FROM store_cluster WHERE category=?", (category,))]

    def requests():
        return {row["job_id"]:row for row in ledger("supply_request")}

    def calls(file):
        return list(map(json.loads,(directory/file).read_text().splitlines()))

    def exercise_supply_retry():
        eventually(lambda: (directory/"initial-supply-read").is_file())
        # Let the startup discovery wakes settle before delivering the only
        # demand event in this part of the test.
        time.sleep(1)
        (directory/"supply-failures").write_text(str(supply_failures))
        deliver(TAIL, "queued")
        eventually(lambda: calls("supply-attempts"), lambda trace: trace[0][1] is True)
        assert requests()[TAIL]["status"] == "waiting"
        assert not (directory/"creates").exists()
        # After the signed event, use only read-only ledger observations.
        # The fixture does not send anything to wake Cluster.
        eventually(lambda: calls("starts"))
        attempts = calls("supply-attempts")[:supply_failures+1]
        assert [failed for _, failed in attempts] == [True]*supply_failures + [False], attempts
        if supply_failures > 1:
            # The event can arrive just before a tick. Subsequent retries
            # during the same failure must be separated by the recovery tick.
            assert all(later[0] - earlier[0] >= 3.5
                       for earlier, later in zip(attempts[1:], attempts[2:])), attempts
        assert len(calls("creates")) == len(calls("starts")) == 1
        assert len(requests()) == 1 and requests()[TAIL]["status"] == "recovering"
        call(PROVIDER+".confirm_fixture")
        eventually(lambda: requests()[TAIL]["status"], lambda status: status == "completed")
        print(f"{supply_failures} failed snapshot(s) recovered on the existing tick with no new wake")
        deliver(2, "completed")
        deliver(2, "queued")
        assert set(requests()) == {TAIL}
        [tombstone] = ledger("supply_cancellation")
        assert tombstone["job_id"] == 2 and tombstone["cancel_requested"] is True
        assert len(calls("creates")) == 1
        print("Signed cancellation before queued blocked supply")

    def exercise_provider_rejection():
        (directory/"provider-rejection").write_text(provider_rejection)
        deliver(TAIL, "queued")
        [created] = eventually(lambda: calls("creates"))
        identity, op = created
        request = eventually(lambda: requests()[TAIL], lambda row: row["status"] == "failed"
                             or row["allocation_id"] != identity)
        assert request["status"] == "failed" and request["allocation_id"] == identity, (
            "Provider refusal did not terminate the original supply request", request)
        if provider_rejection == "start":
            eventually(lambda: calls("releases"))
            assert calls("starts") == [[identity, "op-start-"+identity]]
            assert calls("releases") == [[identity, "op-rel-"+identity]]
        else:
            assert not (directory/"starts").exists() and not (directory/"releases").exists()
        eventually(lambda: ledger("allocation"),
                   lambda rows: len(rows) == 1 and rows[0]["session_phase"] == "closed")
        assert any(s["allocatable"] and s["active_count"] < s["capacity"]
                   for s in call(PROVIDER+".get_cluster_supply")["specs"])
        deliver(TAIL, "queued")
        control("detach", "cluster")
        attach("cluster", cluster, [])
        eventually(lambda: deliver(TAIL, "queued"))
        call("cluster.reconcile")
        assert requests()[TAIL] == request
        assert calls("creates") == [[identity, op]]
        if provider_rejection == "start":
            assert len(calls("starts")) == len(calls("releases")) == 1
        else:
            assert not (directory/"starts").exists()
        print(f"Definite {provider_rejection} refusal: one create, original durable terminal result, and no replacement after release/restart/redelivery")

    def exercise_token_retry():
        eventually(lambda: (directory/"initial-supply-read").is_file())
        time.sleep(1)
        server.token_failures = token_failures
        deliver(TAIL, "queued")
        eventually(lambda: server.token_attempts, lambda records: records and records[0][1] is True)
        assert requests()[TAIL]["status"] == "waiting"
        assert not (directory/"creates").exists()
        try:
            eventually(lambda: calls("starts"), seconds=22)
        except AssertionError:
            print(f"After recovery ticks: {len(server.token_attempts)} token lookups, request={requests()[TAIL]['status']}, no Provider create/start", flush=True)
            raise
        attempts = server.token_attempts[:token_failures+1]
        assert [failed for _, failed in attempts] == [True]*token_failures+[False], attempts
        assert all(b[0]-a[0] >= 3.5 for a,b in zip(attempts[1:],attempts[2:])), attempts
        assert len(calls("creates")) == len(calls("starts")) == 1
        call(PROVIDER+".confirm_fixture")
        eventually(lambda: requests()[TAIL]["status"], lambda status: status == "completed")
        print(f"After {token_failures} registration-token HTTP 503 response(s), healthy supply resumed on existing ticks with no new events")

    def exercise_waiting_fault():
        eventually(lambda: (directory/"waiting-fault-injected").is_file())
        request = requests()[TAIL]
        identity = request["allocation_id"]
        assert request["status"] == "waiting", request
        assert not ledger("allocation")
        assert not (directory/"creates").exists() and not (directory/"starts").exists()
        print(f"{write_fault}: persisted waiting, zero Provider calls", flush=True)
        if write_fault == "waiting-ack":
            with closing(sqlite3.connect(db)) as conn, conn:
                conn.execute("DROP TRIGGER fixture_allocation_fault")
        # Observe only: no reconcile, redelivery, provider wake, or restart.
        eventually(lambda: calls("starts"), seconds=12)
        assert requests()[TAIL]["allocation_id"] == identity
        assert calls("creates") == [[identity, "op-cr-"+identity]]
        assert calls("starts") == [[identity, "op-start-"+identity]]
        call(PROVIDER+".confirm_fixture")
        eventually(lambda: requests()[TAIL]["status"], lambda status: status == "completed")
        print(f"{write_fault}: resumed on the existing tick with original ID and one create/start", flush=True)

    def exercise_allocation_write():
        eventually(lambda: (directory/"initial-supply-read").is_file())
        time.sleep(1)
        if write_fault in {"waiting-read", "locked-read", "waiting-write"}:
            deliver(TAIL, "queued")
            exercise_waiting_fault()
            return
        committed = write_fault == "lost-receipt"
        if not committed:
            with closing(sqlite3.connect(db)) as conn, conn:
                conn.execute("""
                    CREATE TRIGGER fixture_allocation_fault BEFORE INSERT ON store_cluster
                    WHEN NEW.category = 'allocation'
                        AND json_extract(NEW.data,'$.session_phase') = 'requesting'
                        AND json_extract(NEW.data,'$.create_authorized') = 1
                    BEGIN
                        SELECT RAISE(ABORT, 'fixture_allocation_fault');
                    END
                """)
        deliver(TAIL, "queued")
        if write_fault == "waiting-ack":
            exercise_waiting_fault()
            return
        if committed:
            withheld = eventually(lambda: (directory/"authorization-receipt-withheld").read_text())
        else:
            eventually(lambda: b"fixture_allocation_fault" in (directory/"kernel.log").read_bytes())
        request = requests()[TAIL]
        identity = request["allocation_id"]
        assert request["status"] == "allocating", request
        assert not (directory/"creates").exists() and not (directory/"starts").exists()
        allocations = ledger("allocation")
        if committed:
            [authorized] = allocations
            assert authorized["allocation_id"] == identity and authorized["create_authorized"]
            assert withheld == "alloc:"+identity
            control("detach", "cluster")
        else:
            assert not allocations, allocations
        print(f"{write_fault}: request is allocating, authorization row present={bool(allocations)}, create/start=0/0", flush=True)
        if write_fault == "cancel":
            deliver(TAIL, "completed")
            eventually(lambda: requests()[TAIL], lambda row: row["status"] == "cancelled")
        if committed:
            attach("cluster", cluster, [])
        else:
            with closing(sqlite3.connect(db)) as conn, conn:
                conn.execute("DROP TRIGGER fixture_allocation_fault")
        if write_fault == "cancel":
            deliver(TAIL, "queued")
            assert requests()[TAIL]["allocation_id"] == identity
            assert requests()[TAIL]["status"] == "cancelled"
            assert not ledger("allocation") and not (directory/"creates").exists() and not (directory/"starts").exists()
            print("Signed cancellation stopped the unsubmitted request; redelivery preserved its identity", flush=True)
            return

        # In the rejected-write case nothing wakes Cluster when the trigger is removed.
        if not committed:
            waiting = eventually(lambda: requests()[TAIL], lambda row: row["status"] == "waiting", seconds=9)
            assert waiting["allocation_id"] == identity
            assert not (directory/"creates").exists() and not (directory/"starts").exists()
        try:
            eventually(lambda: calls("starts"), seconds=18)
        except AssertionError:
            print(f"After recovery ticks: request={requests()[TAIL]['status']}, allocations={len(ledger('allocation'))}, "
                  f"create/start={int((directory/'creates').exists())}/{int((directory/'starts').exists())}", flush=True)
            raise
        assert calls("creates") == [[identity, "op-cr-"+identity]]
        assert calls("starts") == [[identity, "op-start-"+identity]]
        call(PROVIDER+".confirm_fixture")
        eventually(lambda: requests()[TAIL]["status"], lambda status: status == "completed")
        deliver(TAIL, "queued")
        control("detach", "cluster")
        attach("cluster", cluster, [])
        eventually(lambda: deliver(TAIL, "queued"))
        assert requests()[TAIL]["allocation_id"] == identity
        assert requests()[TAIL]["status"] == "completed"
        [allocation] = ledger("allocation")
        assert allocation["allocation_id"] == identity
        assert calls("creates") == [[identity, "op-cr-"+identity]]
        assert calls("starts") == [[identity, "op-start-"+identity]]
        print("Recovered on the original identity with exactly one Provider create and start, including restart/redelivery", flush=True)

    with (directory/"kernel.log").open("wb") as log:
        proc = subprocess.Popen([kernel,"--control-pipe",pipe,"--control-token",env["ATELIER_CONTROL_TOKEN"],
                                 "--db",db,"--root",directory,"--headless"],
                                cwd=directory,env=env,stdout=log,stderr=log)
        try:
            eventually(lambda: control("ping"), lambda v: v is not None)
            script = str(Path(__file__).resolve())
            seed_args = [script, "--seed", url, "--supply-failures", str(supply_failures)]
            if write_fault:
                seed_args += ["--allocation-write-fault", write_fault]
            if provider_rejection:
                seed_args += ["--provider-rejection", provider_rejection]
            if token_failures:
                seed_args += ["--token-failures", str(token_failures)]
            attach("cluster", sys.executable, seed_args)
            eventually(lambda: (directory/"seeded").is_file())
            control("detach", "cluster")
            attach(PROVIDER, sys.executable, [script,"--fixture-provider"])
            eventually(lambda: call(PROVIDER+".get_cluster_supply"))
            if write_fault and write_fault not in {"reject", "cancel"}:
                shim = str(Path(__file__).with_name("fixture_allocation_receipt_proxy.py").resolve())
                attach("cluster", sys.executable, [shim, str(cluster), write_fault])
            else:
                attach("cluster", cluster, [])
            eventually(lambda: call("cluster.get_config"))
            if provider_rejection:
                exercise_provider_rejection()
                return
            if token_failures:
                exercise_token_retry()
                return
            if write_fault:
                exercise_allocation_write()
                return
            if supply_failures:
                exercise_supply_retry()
                return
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
            deliver(TAIL, "completed")
            assert requests()[TAIL]["cancel_requested"] is True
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
            print("Signed cancellation after start authorization did not undo the eventual confirmed supply")
        finally:
            proc.terminate()
            proc.wait(timeout=10)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kernel",type=Path)
    parser.add_argument("--cluster",type=Path)
    parser.add_argument("--sdk-python",type=Path)
    parser.add_argument("--work-root",type=Path)
    parser.add_argument("--supply-failures",type=int,choices=(0,1,3),default=0,
                        help="Fail this many Provider supply reads before recovering without another wake")
    parser.add_argument("--allocation-write-fault", choices=("reject", "cancel", "lost-receipt", "waiting-read", "locked-read", "waiting-write", "waiting-ack"),
                        help="Reject the allocation write, cancel after rejection, or drop its successful receipt (Windows)")
    parser.add_argument("--provider-rejection", choices=("create", "start"))
    parser.add_argument("--token-failures", type=int, choices=(0, 1, 3), default=0)
    parser.add_argument("--seed",help=argparse.SUPPRESS)
    parser.add_argument("--fixture-provider",action="store_true",help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.seed:
        seed(args.seed, backlog=not (args.supply_failures or args.allocation_write_fault
                                    or args.provider_rejection or args.token_failures))
        return
    if args.fixture_provider:
        provider()
        return
    if args.allocation_write_fault not in {None, "reject", "cancel"} and os.name != "nt":
        parser.error("the receipt-drop fixture requires Windows named pipes")
    if not (args.kernel and args.cluster and args.sdk_python and args.work_root):
        parser.error("kernel, cluster, sdk-python and work-root are required")
    with tempfile.TemporaryDirectory(prefix="a02-scope-",dir=args.work_root.resolve()) as temp, \
         ThreadingHTTPServer(("127.0.0.1",0),ActionsFixture) as server:
        server.job_point_reads = 0
        server.token_failures = 0
        server.token_attempts = []
        worker = threading.Thread(target=server.serve_forever,daemon=True)
        worker.start()
        directory = Path(temp)
        try:
            probe(args.kernel.resolve(),args.cluster.resolve(),args.sdk_python.resolve(),directory,
                  server, args.supply_failures, args.allocation_write_fault, args.provider_rejection, args.token_failures)
            assert server.job_point_reads == 0, server.job_point_reads
            print("Source Job endpoint configured to return 503; zero point GETs")
        except Exception:
            if (directory/"kernel.log").exists():
                print((directory/"kernel.log").read_text(errors="replace")[-4500:],file=sys.stderr)
            raise
        finally:
            server.shutdown()
            worker.join()


if __name__ == "__main__":
    main()
