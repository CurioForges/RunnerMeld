"""Run the installed SDK against a disposable real Kernel ledger (>500 rows)."""
import argparse
import asyncio
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time


def child():
    from atelier_sdk import AtelierDomain
    from runnermeld_provider_base.store import ProviderStore, StorageReadError

    domain = AtelierDomain("provider_storage_audit")

    async def check():
        try:
            for i in range(520):
                rid = f"lab-{i:04}"
                await domain.storage_insert(f"res:{rid}", "resource",
                    {"resource_id":rid,"spec_id":"test","state":"ready" if i == 519 else "released"})
            sdk_default = await domain.storage_query(category="resource")
            full = await ProviderStore(domain, "provider_storage_audit").load_resources()
            filtered = await domain.storage_query(category="resource", filter={"state":"ready"}, limit=2)
            row, = filtered["items"]
            assert len(sdk_default["items"]) == 500 and sdk_default["count"] == 500
            assert "total" not in sdk_default and "has_more" not in sdk_default
            assert len(full) == 520 and full["lab-0519"]["state"] == "ready"
            assert row["record_id"] == "res:lab-0519"
            await domain.storage_insert("res:mismatched", "resource", {"resource_id":"lab-0001"})
            try:
                await ProviderStore(domain, "provider_storage_audit").load_resources()
            except StorageReadError:
                pass
            else:
                raise AssertionError("mismatched/duplicate identity was accepted")
            Path("result.json").write_text(json.dumps({"default_count":500,"explicit_count":520,
                "default_has_completion_indicator":False,"filtered_matching_id":row["record_id"],
                "rejected_corrupt_identity":True}))
        except Exception as exc:
            Path("result.json").write_text(json.dumps({"error":str(exc)}))

    async def start():
        asyncio.create_task(check())
    asyncio.run(domain.run_async(on_start=start))


def parent():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kernel", type=Path, required=True)
    parser.add_argument("--sdk-python", type=Path, required=True)
    parser.add_argument("--work-root", type=Path, required=True)
    args = parser.parse_args()
    from probe_shutdown import stop_kernel
    with tempfile.TemporaryDirectory(prefix="storage-audit-", dir=args.work_root.resolve(strict=True),
                                     ignore_cleanup_errors=True) as folder:
        root = Path(folder)
        cfg = root / "boot.json"
        cfg.write_text(json.dumps({"db_path":str(root/"store.db"),"project_root":folder,"domains":[{
            "domain_id":"provider_storage_audit", "command":sys.executable,
            "args":[str(Path(__file__).resolve()),"--worker"], "working_dir":folder, "auto_restart":False,
            "env":{"PYTHONPATH":os.pathsep.join([str(Path(__file__).resolve().parents[1]/"src"),
                                              str(args.sdk_python.resolve(strict=True))])}}]}))
        with (root/"kernel.log").open("wb") as log:
            proc = subprocess.Popen([str(args.kernel.resolve(strict=True)),"--config",str(cfg),"--headless"],
                                    cwd=root, stdout=log, stderr=log,
                                    creationflags=getattr(subprocess,"CREATE_NO_WINDOW",0))
            try:
                deadline = time.monotonic() + 65
                result = root / "result.json"
                while not result.exists() and proc.poll() is None and time.monotonic() < deadline:
                    time.sleep(.1)
                data = json.loads(result.read_text())
                assert "error" not in data, data
                print(json.dumps(data))
            finally:
                stop_kernel(proc)


if __name__ == "__main__":
    child() if sys.argv[1:] == ["--worker"] else parent()
