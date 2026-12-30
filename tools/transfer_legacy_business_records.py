"""One-time offline transfer of RunnerMeld-owned business records.

Do not run this as a business domain or against a running destination kernel.
The source is opened read-only; the database schema reference must be from the
validated new runtime. Keep the old database and its WAL as the historical
record. No old kernel tables, audit, logs or assembly are migrated.
"""
import argparse
import sqlite3
from pathlib import Path
import json

DOMAINS=("cluster","provider_local","provider_cnb","provider_circleci","provider_azure_pipelines")


def read_only(path):
    return sqlite3.connect(path.resolve().as_uri()+"?mode=ro",uri=True,timeout=10)


def transfer(source: Path, destination: Path, schema_db: Path):
    paths=[p.resolve() for p in (source,destination,schema_db)]
    if len(set(paths))!=3 or not all(p.is_file() for p in paths):
        raise ValueError("Three distinct existing databases are required")
    source, destination, schema_db=paths
    proof=[]
    with read_only(source) as old, read_only(schema_db) as schema, sqlite3.connect(destination,timeout=10) as dest:
        old.execute("BEGIN"); schema.execute("BEGIN")
        dest.execute("BEGIN IMMEDIATE")
        if dest.execute("SELECT count(*) FROM kernel_domain_assembly").fetchone()[0]:
            raise ValueError("Destination must be a newly initialized ABI2 instance with no domain assembly")
        # Web was stateless before and after the domain rename; never import its old identity.
        for web_table in ("store_web", "store_runnermeld_web"):
            if old.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (web_table,)).fetchone():
                if old.execute(f"SELECT count(*) FROM {web_table}").fetchone()[0]:
                    raise ValueError("Unexpected Web-owned business records: " + web_table)
        for domain in DOMAINS:
            table="store_"+domain; ident='"'+table+'"'
            old_cols=old.execute("PRAGMA table_info("+ident+")").fetchall()
            new_cols=schema.execute("PRAGMA table_info("+ident+")").fetchall()
            if old_cols!=new_cols or [c[1] for c in new_cols] != ["record_id","message_id","category","message_type","params","data","created_at","updated_at"]:
                raise ValueError("Business table does not match target schema: "+table)
            if dest.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",(table,)).fetchone():
                raise ValueError("Destination already has a business table: "+table)
            ddl=schema.execute("SELECT sql FROM sqlite_master WHERE type='table' AND name=?",(table,)).fetchone()[0]
            dest.execute(ddl)
            for sql, in schema.execute("SELECT sql FROM sqlite_master WHERE type='index' AND tbl_name=? AND sql IS NOT NULL",(table,)):
                dest.execute(sql)
            rows=old.execute("SELECT * FROM "+ident+" ORDER BY record_id").fetchall()
            dest.executemany("INSERT INTO "+ident+" VALUES (?,?,?,?,?,?,?,?)", rows)
            if dest.execute("SELECT * FROM "+ident+" ORDER BY record_id").fetchall()!=rows:
                raise ValueError("Transfer did not preserve every field: "+table)
            proof.append({"domain":domain,"rows":len(rows),"all_8_fields_equal":True})
        if dest.execute("PRAGMA integrity_check").fetchone()!=('ok',):
            raise ValueError("Destination integrity check failed")
    return proof

if __name__ == "__main__":
    p=argparse.ArgumentParser(description=__doc__)
    for option in ("source","destination","schema-db"):
        p.add_argument("--"+option,type=Path,required=True)
    a=p.parse_args()
    print(json.dumps(transfer(a.source,a.destination,a.schema_db),indent=2))
