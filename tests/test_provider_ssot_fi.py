"""FI-13 & FI-19 fault-injection tests for provider SSOT (R09) and strict authoritative reads (R14)."""

from __future__ import annotations

import copy
import unittest

from runnermeld_provider_base.abi import DomainExecutionFailed
from provider_azure_pipelines.domain import AzurePipelinesComputeProvider
from provider_circleci.domain import CircleCiComputeProvider
from provider_cnb.domain import CnbComputeProvider
from provider_local.domain import LocalComputeProvider
from runnermeld_provider_base.store import StorageReadError, extract_rows_strict


class FaultyFakeSdk:
    def __init__(self) -> None:
        self.store: dict[str, dict] = {}
        self.notifications: list[dict] = []
        self.requests: list[tuple] = []
        self.fail_insert_prefix: str | None = None
        self.override_query_response: dict | None = None

        class _Logger:
            def info(self, *_a, **_kw):
                pass

            def warn(self, *_a, **_kw):
                pass

        self.logger = _Logger()

    async def storage_insert(self, record_id, category, data, upsert=True):
        if self.fail_insert_prefix and str(record_id).startswith(self.fail_insert_prefix):
            raise RuntimeError(f"injected write failure on {record_id}")
        self.store[record_id] = {"record_id": record_id, "category": category, "data": copy.deepcopy(data)}
        return {"ok": True}

    async def storage_query(self, record_id=None, category=None, **_kw):
        if self.override_query_response is not None:
            return copy.deepcopy(self.override_query_response)
        rows = []
        for rid, rec in self.store.items():
            if record_id and rid != record_id:
                continue
            if category and rec["category"] != category:
                continue
            rows.append(copy.deepcopy(rec))
        return {"records": rows}

    async def storage_delete(self, record_id=None, **_kw):
        self.store.pop(record_id, None)
        return {"ok": True}

    async def notify(self, level, message, **kw):
        self.notifications.append({"level": level, "message": message, **kw})

    async def request(self, target, msg_type, params, data, **_kw):
        self.requests.append((target, msg_type, data))
        return {"status": "completed", "data": {"ok": True}}

    def on_observation(self, _cb):
        pass

    async def subscribe_observer(self):
        return {}


class ProviderSsotFaultInjectionTests(unittest.IsolatedAsyncioTestCase):
    def test_uncertain_resource_occupies_a_spec_for_all_providers(self):
        from provider_azure_pipelines import state as azure
        from provider_circleci import state as circle
        from provider_cnb import state as cnb
        from provider_local import state as local

        for module in (azure, circle, cnb, local):
            with self.subTest(provider=module.PROVIDER_ID):
                specs = module.default_specs()
                sid = next(iter(specs))
                cfg = module.default_config()
                resource = {"resource_id": "unconfirmed", "spec_id": sid, "state": "uncertain"}
                if module is local:
                    rows = {"unconfirmed": resource}
                    meta, _ = module.local_supply_facts(cfg, specs, rows).project(
                        cfg, specs, rows, module.PROVIDER_ID)
                elif module is cnb:
                    provider = CnbComputeProvider(FaultyFakeSdk())
                    meta, _ = provider.project(cfg, specs, {"unconfirmed": resource})
                elif module is azure:
                    provider = AzurePipelinesComputeProvider(FaultyFakeSdk())
                    meta, _ = provider.project(cfg, specs, {"unconfirmed": resource})
                else:
                    provider = CircleCiComputeProvider(FaultyFakeSdk())
                    meta, _ = provider.project(cfg, specs, {"unconfirmed": resource})
                self.assertEqual(specs[sid]["active_count"], 1)
                for pool in meta.get("shared_pools", []):
                    if sid in pool["spec_ids"]:
                        self.assertEqual(pool["active"], 1)
                        self.assertEqual(pool["reserved"], 0)

    async def test_fi13_all_four_providers_have_zero_resident_business_replicas(self):
        forbidden = ("config", "specs", "quota", "resources", "op_dedup", "meta")
        for cls in (
            LocalComputeProvider,
            CnbComputeProvider,
            AzurePipelinesComputeProvider,
            CircleCiComputeProvider,
        ):
            with self.subTest(provider=cls.__name__):
                sdk = FaultyFakeSdk()
                prov = cls(sdk)
                await prov.bootstrap()
                for attr in forbidden:
                    self.assertFalse(hasattr(prov, attr), f"{cls.__name__} must not keep resident replica .{attr}")

    async def test_fi13_partial_write_failure_does_not_publish_state_or_notify_cluster(self):
        for cls in (
            LocalComputeProvider,
            CnbComputeProvider,
            AzurePipelinesComputeProvider,
            CircleCiComputeProvider,
        ):
            with self.subTest(provider=cls.__name__):
                sdk = FaultyFakeSdk()
                prov = cls(sdk)
                await prov.bootstrap()
                before_state = copy.deepcopy(sdk.store["state"]["data"])
                sdk.notifications.clear()
                sdk.requests.clear()

                # Inject failure on `spec:` write (or `current` when no specs exist, e.g. unconfigured CNB)
                has_specs = any(k.startswith("spec:") for k in sdk.store)
                sdk.fail_insert_prefix = "spec:" if has_specs else "current"
                with self.assertRaises(RuntimeError):
                    await prov.set_enabled({"operation_id": "op-fail-partial", "enabled": not before_state["enabled"]})

                # `state` (provider_meta) MUST NOT have been published with uncommitted status,
                # and cluster MUST NOT have been notified.
                self.assertEqual(sdk.store["state"]["data"], before_state)
                self.assertEqual(sdk.notifications, [])
                self.assertEqual(sdk.requests, [])
                self.assertNotIn("op:op-fail-partial", sdk.store)

    async def test_fi13_restart_recovers_authoritative_state_without_memory_dependency(self):
        sdk = FaultyFakeSdk()
        p1 = LocalComputeProvider(sdk)
        await p1.bootstrap()
        sid = next(k.removeprefix("spec:") for k in sdk.store if k.startswith("spec:"))
        created = await p1.create_resource({"operation_id": "op-r1", "client_ref": "c1", "spec_id": sid})

        # Fresh provider instance simulating full process restart over same `store_provider_local`
        p2 = LocalComputeProvider(sdk)
        await p2.bootstrap()
        acc = await p2.acquire_access({"resource_id": created["resource_id"]})
        self.assertEqual(acc["state"], "ready")
        rel = await p2.release_resource({"operation_id": "op-rel-r1", "resource_id": created["resource_id"]})
        self.assertEqual(rel["state"], "released")
        self.assertEqual(sdk.store[f"spec:{sid}"]["data"]["active_count"], 0)

    async def test_fi19_strict_reads_reject_malformed_non_object_and_truncated_responses(self):
        self.assertEqual(extract_rows_strict({"records": []}, "empty", require_complete=True), [])
        for bad in (
            "not-a-dict",
            {},
            {"records": "bad"},
            {"records": [123]},
            {"records": [{"data": "not-obj"}]},
            {"records": [], "truncated": True},
            {"records": [], "has_more": True},
            {"records": [{"a": 1}], "total": 2},
        ):
            with self.subTest(bad=bad):
                with self.assertRaises(StorageReadError):
                    extract_rows_strict(bad, "test", require_complete=True)

        # Provider handler converts StorageReadError into retryable storage_error
        sdk = FaultyFakeSdk()
        prov = LocalComputeProvider(sdk)
        await prov.bootstrap()
        sdk.override_query_response = {"records": [], "truncated": True}
        with self.assertRaises(DomainExecutionFailed) as ctx:
            await prov.reconcile({})
        self.assertEqual(ctx.exception.payload["error"]["code"], "storage_error")
        self.assertTrue(ctx.exception.payload["error"]["retryable"])


if __name__ == "__main__":
    unittest.main()
