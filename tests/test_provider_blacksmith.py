"""Unit tests for provider_blacksmith monthly quota reconciliation and workflow_dispatch lifecycle."""

from __future__ import annotations

import asyncio
import sys
import unittest
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from provider_blacksmith.domain import BlacksmithComputeProvider  # noqa: E402


class FakeSdk:
    def __init__(self) -> None:
        self.store: dict[str, dict] = {}
        self.logger = self

    def info(self, *_a, **_kw):
        pass

    def warn(self, *_a, **_kw):
        pass

    async def storage_query(self, **_kw):
        return {"records": []}

    async def storage_insert(self, record_id, category, data, upsert=True):
        self.store[record_id] = {"category": category, "data": data}

    async def notify(self, *_a, **_kw):
        pass

    async def request(self, *_a, **_kw):
        return {}


class FakeBlacksmithClient:
    def __init__(self, **_kw) -> None:
        self.dispatches: list[dict] = []
        self.cancelled: list[str] = []
        self.runs: list[dict] = [
            {
                "id": 9001,
                "display_title": "Blacksmith Runner (blacksmith-6vcpu-macos-latest)",
                "status": "completed",
                "conclusion": "success",
                "run_started_at": datetime.now(timezone.utc).replace(day=1, hour=1, minute=0, second=0).isoformat(),
                "updated_at": datetime.now(timezone.utc).replace(day=1, hour=1, minute=2, second=0).isoformat(),
            }
        ]

    async def dispatch_workflow(self, repo_slug, workflow_file, *, ref="main", inputs=None):
        self.dispatches.append({"repo_slug": repo_slug, "workflow_file": workflow_file, "ref": ref, "inputs": inputs})
        self.runs.insert(
            0,
            {
                "id": 9002,
                "display_title": f"Blacksmith Runner ({(inputs or {}).get('resource_id', '')})",
                "status": "in_progress",
                "conclusion": None,
                "run_started_at": datetime.now(timezone.utc).isoformat(),
                "updated_at": datetime.now(timezone.utc).isoformat(),
            },
        )
        return {}

    async def list_workflow_runs(self, repo_slug, workflow_file, *, per_page=50):
        return list(self.runs)

    async def get_workflow_run(self, repo_slug, run_id):
        for r in self.runs:
            if str(r["id"]) == str(run_id):
                return r
        return {"id": run_id, "status": "completed", "conclusion": "success"}

    async def cancel_workflow_run(self, repo_slug, run_id):
        self.cancelled.append(str(run_id))
        return {}


class ProviderBlacksmithTests(unittest.TestCase):
    def test_quota_reconcile_and_dispatch_lifecycle(self) -> None:
        async def scenario():
            sdk = FakeSdk()
            fake_client = FakeBlacksmithClient()
            p = BlacksmithComputeProvider(sdk, client_factory=lambda **_kw: fake_client)
            await p.bootstrap()

            await p.set_config(
                {
                    "values": {
                        "github_token": "ghp_test_token_1234",
                        "repo_slug": "CurioForges/runner",
                        "workflow_file": "blacksmith-runner.yml",
                        "branch": "main",
                    }
                }
            )
            self.assertEqual(p.meta["status"], "ready")
            dim = p.quota["dimensions"][0]
            # 2 minutes * 20x macOS multiplier = 40 eq minutes used -> 2960 remaining
            self.assertEqual(dim["used"], 40.0)
            self.assertEqual(dim["remaining"], 2960.0)

            res = await p.create_resource(
                {
                    "operation_id": "op-bs-1",
                    "client_ref": "alloc-bs-1",
                    "spec_id": "macos-arm64",
                    "startup_env": {"RM_ENDPOINT": "https://example.invalid", "RM_TOKEN": "tok", "RM_LABELS": "macos-arm64"},
                    "startup_script": "#!/usr/bin/env bash\necho ok\n",
                }
            )
            self.assertEqual(res["spec_id"], "macos-arm64")
            self.assertEqual(len(fake_client.dispatches), 1)
            self.assertEqual(fake_client.dispatches[0]["inputs"]["runner_label"], "blacksmith-6vcpu-macos-latest")

            rel = await p.release_resource({"operation_id": "op-bs-rel-1", "resource_id": res["resource_id"]})
            self.assertEqual(rel["state"], "released")
            for t in list(p._bg_tasks):
                t.cancel()

        asyncio.run(scenario())


if __name__ == "__main__":
    unittest.main()
