"""Measure the actual Kernel/SDK v0.0.6 query path on a disposable ledger.

No live DB or credentials are used. SQLite is opened read-only after shutdown
and only to report which indexes the Kernel created.
"""
import argparse
import asyncio
import json
import math
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import time

from probe_shutdown import stop_kernel

HISTORY = (100, 1000, 10000)
ACTIVE = (0, 20)
SDK_LIMIT = 2**32 - 1


async def run_worker(mode, domain):
    if mode == "seed":
        for h in HISTORY:
            for a in ACTIVE:
                category = f"cases_{h}_{a}"
                async def insert(n):
                    rid = f"{category}:{n:05}"
                    await domain.storage_insert(rid, category, {
                        "resource_id": rid, "state": "released" if n < h else "ready",
                        "spec_id": "linux-x64", "client_ref": f"alloc-{rid}",
                    })
                for offset in range(0, h + a, 16):
                    await asyncio.gather(*(insert(n) for n in range(offset, min(offset + 16, h + a))))
        await domain.storage_insert("missing", "semantics", {})
        await domain.storage_insert("null", "semantics", {"state": None})
        # Params can also satisfy a Kernel filter. Business readers must
        # separately validate which data field actually owns the fact.
        await domain.request("kernel.storage", "StorageInsert",
                          {"record_id": "params", "category": "semantics", "state": "ready"},
                          {"state": "released"})
        # Commit resource, but deliberately do not commit the rest of the
        # proposed supply update. The domain exits after this durable write.
        await domain.storage_insert("state", "provider_meta", {"revision": 1})
        await domain.storage_insert("current", "quota", {"free": 1})
        await domain.storage_insert("res:mixed", "resource", {"state": "ready"})
        return {"seeded": True}

    async def measure(**query):
        millis = []
        sample = None
        for _ in range(9):
            start = time.perf_counter()
            sample = await domain.storage_query(domain="provider_k00", **query)
            millis.append((time.perf_counter() - start) * 1000)
        rows = sample["items"]
        assert len(rows) == sample["count"]
        times = sorted(millis)
        return {"rows": len(rows),
                "json_payload_bytes": len(json.dumps(sample, separators=(",", ":")).encode()),
                "p50_ms": round(times[len(times) // 2], 2),
                "p95_ms": round(times[math.ceil(len(times) * .95) - 1], 2)}

    result = {}
    for h in HISTORY:
        for a in ACTIVE:
            category = f"cases_{h}_{a}"
            full = await measure(category=category, limit=SDK_LIMIT)
            live = await measure(category=category, limit=SDK_LIMIT, filter={"state": "ready"})
            exact = await measure(record_id=f"{category}:{h - 1:05}", limit=2)
            assert (full["rows"], live["rows"], exact["rows"]) == (h + a, a, 1)
            result[f"{h}/{a}"] = {"full": full, "active": live, "primary_key": exact}
    runtime = await domain.query_runtime()
    assert not any(row["domain_id"] == "provider_k00" and row["status"] == "active"
                   for row in runtime.get("domains", [])), runtime
    semantics = {}
    for key, match in (("null", None), ("params_only", "ready")):
        result_set = await domain.storage_query(domain="provider_k00", category="semantics",
                                                filter={"state": match})
        semantics[key] = [row["record_id"] for row in result_set["items"]]
    assert semantics["null"] == ["null"], semantics
    assert semantics["params_only"] == ["params"], semantics
    async def one(key):
        payload = await domain.storage_query(domain="provider_k00", record_id=key)
        [item] = payload["items"]
        return item["data"]

    head = await one("state")
    resource = await one("res:mixed")
    quota = await one("current")
    tail = await one("state")
    assert head == tail and resource["state"] == "ready" and quota["free"] == 1
    return {"scenarios": result, "cross_domain_offline_read": True, "filters": semantics,
            "mixed_publish": {"meta_before_equals_after": head == tail,
                              "resource": resource, "old_quota": quota}}


def child(mode):
    from atelier_sdk import AtelierDomain
    domain = AtelierDomain("provider_k00" if mode == "seed" else "reader_k00")

    async def check():
        try:
            result = await run_worker(mode, domain)
        except Exception as exc:
            result = {"error": repr(exc)}
        temp = Path("result.partial")
        temp.write_text(json.dumps(result))
        temp.replace("result.json")
        os._exit(int("error" in result))

    async def start():
        asyncio.create_task(check())

    asyncio.run(domain.run_async(on_start=start))


def parent():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--kernel", type=Path, required=True)
    p.add_argument("--sdk-python", type=Path, required=True)
    p.add_argument("--work-root", type=Path, required=True)
    args = p.parse_args()
    kernel = str(args.kernel.resolve(strict=True))
    sdk = str(args.sdk_python.resolve(strict=True))
    with tempfile.TemporaryDirectory(prefix="query-k00-", dir=args.work_root.resolve(strict=True)) as folder:
        root = Path(folder)
        config = root / "boot.json"
        db = root / "store.db"
        result_file = root / "result.json"

        def run(mode):
            result_file.unlink(missing_ok=True)
            config.write_text(json.dumps({
                "db_path": str(db), "project_root": folder, "domains": [{
                    "domain_id": "provider_k00" if mode == "seed" else "reader_k00",
                    "command": sys.executable, "args": [str(Path(__file__).resolve()), "--worker", mode],
                    "working_dir": folder, "auto_restart": False, "env": {"PYTHONPATH": sdk},
                }],
            }))
            log_path = root / "kernel.log"
            with log_path.open("wb") as log:
                proc = subprocess.Popen([kernel, "--config", str(config), "--headless"], cwd=root,
                                        stdout=log, stderr=log,
                                        creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
                try:
                    deadline = time.monotonic() + 420
                    while not result_file.exists() and proc.poll() is None and time.monotonic() < deadline:
                        time.sleep(.1)
                    if not result_file.exists():
                        raise RuntimeError(log_path.read_text(errors="replace")[-4000:])
                    result = json.loads(result_file.read_text())
                    assert "error" not in result, result
                    return result
                finally:
                    stop_kernel(proc)

        def indexes():
            with sqlite3.connect(db.as_uri() + "?mode=ro", uri=True) as conn:
                return [r[0] for r in conn.execute(
                    "SELECT sql FROM sqlite_master WHERE type='index' AND tbl_name='store_provider_k00' "
                    "AND sql IS NOT NULL ORDER BY name")]

        run("seed")
        output = {"before": run("read"), "indexes_before": indexes()}
        maintenance = subprocess.run([kernel, "--config", str(config), "--rebuild-storage-indexes"],
                                     cwd=root, check=True, capture_output=True, timeout=60)
        output.update(after=run("read"), indexes_after=indexes(),
                      maintenance=maintenance.stdout.decode().strip())
        print(json.dumps(output, indent=2))


if __name__ == "__main__":
    child(sys.argv[2]) if sys.argv[1:2] == ["--worker"] else parent()
