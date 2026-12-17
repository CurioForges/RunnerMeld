"""Run with the Kernel executable, Cluster v1 executable, and v0.0.9 SDK wheel."""

import asyncio
from concurrent.futures import ThreadPoolExecutor
import hashlib
import hmac
from http.client import HTTPConnection
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time

SECRET = "isolated-cluster-fixture-secret"
GITEA_URL = "https://gitea.example.invalid"
LEGACY_CONFIG = {
    "gitea_url": f"{GITEA_URL}?token=fixture-url-secret#fixture-fragment",
    "webhook_secret": SECRET,
    "default_registration_token": "fixture-registration-key",
    "admin_api_token": "fixture-administrator-key",
    "allow_instance_token_lookup": True,
    "webhook_callback_url": f"{GITEA_URL}/api/webhooks/gitea?token=fixture-callback",
    "managed_hook": {"owner": "system", "id": 17, "verified": True},
    "gitea_setup_error": "fixture-diagnostic-secret",
}
PUBLIC_VALUES = {
    "gitea_url": GITEA_URL,
    "webhook_secret_configured": True,
    "admin_api_token_configured": True,
}
DOCS = Path(__file__).resolve().parents[4] / "docs"
SCRIPT = Path(__file__).resolve()


def send(port, *, action="queued", labels=("fixture-linux",), valid=True):
    body = json.dumps({
        "action": action,
        "repository": {"id": 17},
        "workflow_job": {"id": 1234, "labels": labels},
    }).encode()
    signature = hmac.new(SECRET.encode(), body, hashlib.sha256).hexdigest()
    conn = HTTPConnection("127.0.0.1", port, timeout=5)
    try:
        conn.request("POST", "/gitea/webhook", body, {
            "Content-Type": "application/json",
            "X-Gitea-Event": "workflow_job",
            "X-Gitea-Signature": signature if valid else "0" * 64,
        })
        response = conn.getresponse()
        return response.status, json.load(response)["code"]
    finally:
        conn.close()


async def inspect(domain, port, phase):
    from atelier_sdk import DomainRequestError

    registry = await domain.query_handlers(domain="cluster")
    handlers = {handler["target"]: handler for handler in registry["handlers"]}
    assert handlers.keys() == {
        "cluster.notify_provider_changed", "cluster.get_config_schema", "cluster.get_config",
    }, registry
    await inspect_config(domain, handlers, malformed=phase == "malformed")
    if phase == "malformed":
        return None
    declaration = json.loads((DOCS / "cluster-provider-v1.json").read_text())[
        "cluster"
    ]["notify_provider_changed"]
    handler = handlers["cluster.notify_provider_changed"]
    for key, value in declaration.items():
        assert handler["contract"][key] == value, key

    example = declaration["messages"][0]["example"]
    try:
        await domain.request(
            "cluster.notify_provider_changed", "NotifyProviderChanged",
            example["params"], example["data"],
        )
    except DomainRequestError as error:
        assert error.status == "execution_failed" and error.data["code"] == "not_implemented", error
    else:
        raise AssertionError("Unimplemented notification acknowledged a fact")

    async def intents():
        return (await domain.storage_query(domain="cluster", category="v1_request_intent"))["items"]

    if phase == "first":
        assert await asyncio.to_thread(send, port, valid=False) == (401, "invalid_signature")
        assert await asyncio.to_thread(send, port, action="completed") == (501, "action_not_implemented")
        assert await intents() == []
        with ThreadPoolExecutor(max_workers=2) as pool:
            results = await asyncio.gather(*(
                asyncio.get_running_loop().run_in_executor(pool, send, port)
                for _ in range(2)
            ))
        assert sorted(results) == [(200, "intent_already_recorded"), (202, "intent_recorded")]
    assert await asyncio.to_thread(send, port, labels=["changed"]) == (200, "intent_already_recorded")
    intent, = await intents()
    assert intent["data"] == {
        "request_id": intent["record_id"],
        "source_job_id": 1234,
        "gitea_url": GITEA_URL,
        "labels": ["fixture-linux"],
    }, intent
    return intent["record_id"]


async def inspect_config(domain, handlers, *, malformed):
    from atelier_sdk import DomainRequestError

    before = await domain.storage_query(domain="cluster")
    schema = (await domain.request(
        "cluster.get_config_schema", "GetConfigSchema", {}, {},
    ))["data"]
    handler = handlers["cluster.get_config_schema"]
    assert schema == handler["contract"]["messages"][0]["example"]["result"]
    fields = [field for section in schema["sections"] for field in section["fields"]]
    assert {field["key"] for field in fields} == PUBLIC_VALUES.keys(), fields
    assert all(field["readonly"] for field in fields), fields

    contract = handlers["cluster.get_config"]["contract"]["messages"][0]
    value_schema = contract["result_schema"]["properties"]["values"]
    assert value_schema["properties"].keys() == PUBLIC_VALUES.keys(), value_schema
    assert set(value_schema["required"]) == PUBLIC_VALUES.keys(), value_schema
    assert contract["example"]["result"]["values"].keys() == PUBLIC_VALUES.keys(), contract

    try:
        result = (await domain.request("cluster.get_config", "GetConfig", {}, {}))["data"]
    except DomainRequestError as error:
        assert malformed, error
        assert error.status == "execution_failed", error.status
        assert error.data == {
            "code": "storage_error",
            "message": "Saved Cluster configuration is unreadable",
            "retryable": False,
            "details": {},
        }, error.data
        result = error.data
    else:
        assert not malformed, result
        assert result == {"values": PUBLIC_VALUES}, result

    wire = json.dumps([schema, result])
    for secret in (
        SECRET, "fixture-registration-key", "fixture-administrator-key",
        "fixture-url-secret", "fixture-fragment", "fixture-callback",
        "fixture-diagnostic-secret", "fixture-malformed-secret",
    ):
        assert secret not in wire

    assert await domain.storage_query(domain="cluster") == before


async def run_domain(phase, result_path, port):
    from atelier_sdk import AtelierDomain

    domain = AtelierDomain("cluster" if phase.startswith("seed") else "cluster_fixture")
    @domain.handler("fixture_phase", {
        "purpose": "Report the current isolated fixture phase",
        "version": 1,
        "messages": [{
            "message_type": "FixturePhase",
            "params_schema": {"const": {}},
            "data_schema": {"const": {}},
            "result_schema": {"const": {"phase": phase}},
            "example": {"params": {}, "data": {}, "result": {"phase": phase}},
        }],
    })
    async def fixture_phase(_message):
        return {"phase": phase}

    async def on_start():
        result = {"ok": True}
        try:
            if phase.startswith("seed"):
                config = LEGACY_CONFIG.copy()
                if phase == "seed_malformed":
                    config["admin_api_token"] = {"bad": "fixture-malformed-secret"}
                await domain.storage_insert("global", "config", config, upsert=True)
            else:
                result["record_id"] = await inspect(domain, port, phase)
        except Exception as error:
            result = {"ok": False, "error": repr(error)}
        result_path.write_text(json.dumps(result), encoding="utf-8")

    await domain.run_async(on_start=on_start)


def run(kernel, cluster, wheel):
    with tempfile.TemporaryDirectory(prefix="cluster-v1-") as directory:
        root = Path(directory)
        config_path = root / "kernel_boot.json"
        previous_id = None
        for phase in ("seed", "first", "restart", "seed_malformed", "malformed"):
            with socket.socket() as reserved:
                reserved.bind(("127.0.0.1", 0))
                port = reserved.getsockname()[1]
            result_path = root / f"{phase}.json"
            fixture = {
                "domain_id": "cluster" if phase.startswith("seed") else "cluster_fixture",
                "command": sys.executable,
                "args": [str(SCRIPT), "--domain", phase, str(result_path), str(port)],
                "working_dir": str(root),
                "auto_restart": False,
            }
            app = {
                "domain_id": "cluster", "command": str(cluster),
                "working_dir": str(root), "auto_restart": False,
                "ports": [{"name": "webhook", "listen": f"127.0.0.1:{port}"}],
            }
            config_path.write_text(json.dumps({
                "db_path": str(root / "fixture.db"),
                "web_ui_enabled": False,
                "domains": [fixture] if phase.startswith("seed") else [app, fixture],
            }), encoding="utf-8")
            log_path = root / f"{phase}.log"
            env = {**os.environ, "PYTHONPATH": str(wheel)}
            with log_path.open("wb") as log:
                proc = subprocess.Popen(
                    [str(kernel), "--config", str(config_path)],
                    cwd=root, env=env, stdout=log, stderr=subprocess.STDOUT,
                )
                try:
                    deadline = time.monotonic() + 20
                    while proc.poll() is None and time.monotonic() < deadline:
                        if result_path.exists() and result_path.stat().st_size:
                            break
                        time.sleep(0.05)
                    assert result_path.exists(), log_path.read_text(errors="replace")
                    result = json.loads(result_path.read_text(encoding="utf-8"))
                    assert result["ok"], (result, log_path.read_text(errors="replace"))
                    if phase == "first":
                        previous_id = result["record_id"]
                    if phase == "restart":
                        assert result["record_id"] == previous_id
                    print(f"{phase}: passed", flush=True)
                finally:
                    proc.terminate()
                    proc.wait(timeout=10)


if __name__ == "__main__":
    if sys.argv[1] == "--domain":
        asyncio.run(run_domain(sys.argv[2], Path(sys.argv[3]), int(sys.argv[4])))
    else:
        run(*(Path(arg).resolve(strict=True) for arg in sys.argv[1:]))
