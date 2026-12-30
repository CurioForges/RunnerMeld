"""Tests for generic cross-domain registration & KernelObserver restart recovery."""

from __future__ import annotations

import asyncio
import sys
import unittest
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from runnermeld_provider_base.peer_link import PeerRegistrationLink, create_provider_peer_link  # noqa: E402


class FakeObserverSdk:
    def __init__(self) -> None:
        self.subscribed = False
        self.callbacks: list[Any] = []
        self.online_domains: dict[str, int] = {}
        self.requests: list[tuple[str, str, dict[str, Any]]] = []

    def on_observation(self, fn: Any) -> Any:
        self.callbacks.append(fn)
        return fn

    async def subscribe_observer(self) -> dict[str, Any]:
        self.subscribed = True
        return {"subscribed": True}

    async def query_runtime(self) -> dict[str, Any]:
        return {
            "domains": [
                {"domain_id": did, "generation": gen, "status": "active"}
                for did, gen in self.online_domains.items()
            ]
        }

    async def request(self, target: str, message_type: str, params: dict[str, Any], data: dict[str, Any], timeout: float = 3.0) -> dict[str, Any]:
        domain_id = target.split(".", 1)[0]
        if domain_id not in self.online_domains:
            raise RuntimeError(f"target_unavailable: {target}")
        self.requests.append((target, message_type, data))
        return {"ok": True}

    async def emit_observation(self, payload: dict[str, Any]) -> None:
        for cb in list(self.callbacks):
            res = cb(payload)
            if asyncio.iscoroutine(res):
                await res


class PeerRegistrationLinkTests(unittest.IsolatedAsyncioTestCase):
    async def test_unrelated_web_is_not_a_registration_target(self) -> None:
        sdk = FakeObserverSdk()
        sdk.online_domains["web"] = 1
        sdk.online_domains["runnermeld_web"] = 2
        link = create_provider_peer_link(sdk, "provider_cnb", lambda: {"group_title": "CNB"})
        await link.start()
        self.assertEqual(sdk.requests, [("runnermeld_web.register_settings_schema", "RegisterSettingsSchema", {"group_title": "CNB"})])
        self.assertEqual(link.registered_generation("runnermeld_web"), 2)

    async def test_startup_failure_waits_for_peer_online_and_reregisters_on_restart(self) -> None:
        sdk = FakeObserverSdk()
        # Neither `cluster` nor `runnermeld_web` is online at startup
        link = create_provider_peer_link(sdk, "provider_cnb", lambda: {"group_title": "CNB"})
        await link.start()

        self.assertTrue(sdk.subscribed)
        self.assertEqual(sdk.requests, [])
        self.assertIsNone(link.registered_generation("cluster"))
        self.assertIsNone(link.registered_generation("runnermeld_web"))

        # 1. `cluster` comes online at generation 1 -> automatically registers
        sdk.online_domains["cluster"] = 1
        await sdk.emit_observation(
            {
                "message_type": "DomainStatusChanged",
                "details": {"domain_id": "cluster", "generation": 1, "status": "active"},
            }
        )
        self.assertEqual(link.registered_generation("cluster"), 1)
        self.assertEqual(
            sdk.requests,
            [("cluster.register_provider", "RegisterProvider", {"provider_id": "provider_cnb"})],
        )

        # 2. Duplicate active snapshot at generation 1 -> idempotent, no duplicate registration
        await sdk.emit_observation(
            {
                "message_type": "DomainStateSnapshot",
                "details": {
                    "domains": [
                        {"domain_id": "cluster", "generation": 1, "status": "active"},
                        {"domain_id": "runnermeld_web", "generation": 1, "status": "active"},
                    ]
                },
            }
        )
        # Note: `runnermeld_web` wasn't online in sdk.online_domains yet, so its attempt failed silently
        self.assertEqual(len(sdk.requests), 1)
        self.assertIsNone(link.registered_generation("runnermeld_web"))

        # 3. `cluster` stops and restarts at generation 2 -> automatically re-registers
        sdk.online_domains.pop("cluster")
        await sdk.emit_observation(
            {
                "message_type": "DomainStatusChanged",
                "details": {"domain_id": "cluster", "generation": 1, "status": "stopped"},
            }
        )
        self.assertIsNone(link.registered_generation("cluster"))

        sdk.online_domains["cluster"] = 2
        await sdk.emit_observation(
            {
                "message_type": "DomainStatusChanged",
                "details": {"domain_id": "cluster", "generation": 2, "status": "active"},
            }
        )
        self.assertEqual(link.registered_generation("cluster"), 2)
        self.assertEqual(len(sdk.requests), 2)

        # 4. Missed offline event: snapshot jumps directly gen 2 -> gen 3 -> still re-registers!
        sdk.online_domains["cluster"] = 3
        await sdk.emit_observation(
            {
                "message_type": "DomainStateSnapshot",
                "details": {"domains": [{"domain_id": "cluster", "generation": 3, "status": "active"}]},
            }
        )
        self.assertEqual(link.registered_generation("cluster"), 3)
        self.assertEqual(len(sdk.requests), 3)

    async def test_failed_business_notification_resets_registration_for_recovery(self) -> None:
        sdk = FakeObserverSdk()
        sdk.online_domains["cluster"] = 1
        link = create_provider_peer_link(sdk, "provider_cnb", lambda: {"group_title": "CNB"})
        await link.start()
        self.assertEqual(link.registered_generation("cluster"), 1)

        # Business change succeeds while cluster is online
        ok = await link.notify_peer(
            "cluster",
            "cluster.notify_provider_changed",
            "NotifyProviderChanged",
            {"provider_id": "provider_cnb", "category": "quota"},
        )
        self.assertTrue(ok)
        self.assertEqual(link.registered_generation("cluster"), 1)

        # Cluster crashes before observer notifies -> business notify fails and clears registration
        sdk.online_domains.pop("cluster")
        ok = await link.notify_peer(
            "cluster",
            "cluster.notify_provider_changed",
            "NotifyProviderChanged",
            {"provider_id": "provider_cnb", "category": "quota"},
        )
        self.assertFalse(ok)
        self.assertIsNone(link.registered_generation("cluster"))

        # Cluster recovers at same or newer generation -> automatically re-registers
        sdk.online_domains["cluster"] = 2
        await sdk.emit_observation(
            {
                "message_type": "DomainStatusChanged",
                "details": {"domain_id": "cluster", "generation": 2, "status": "active"},
            }
        )
        self.assertEqual(link.registered_generation("cluster"), 2)

    async def test_stability_stress_30_peer_restart_cycles(self) -> None:
        sdk = FakeObserverSdk()
        link = PeerRegistrationLink(sdk, "provider_circleci")
        link.add_registration(
            "cluster",
            "cluster.register_provider",
            "RegisterProvider",
            lambda: {"provider_id": "provider_circleci"},
        )
        await link.start()

        for gen in range(1, 31):
            sdk.online_domains["cluster"] = gen
            # Fire concurrent duplicate active observations for the same generation
            await asyncio.gather(
                sdk.emit_observation(
                    {"details": {"domain_id": "cluster", "generation": gen, "status": "active"}}
                ),
                sdk.emit_observation(
                    {"details": {"domains": [{"domain_id": "cluster", "generation": gen, "status": "active"}]}}
                ),
            )
            self.assertEqual(link.registered_generation("cluster"), gen)
            sdk.online_domains.pop("cluster")
            await sdk.emit_observation(
                {"details": {"domain_id": "cluster", "generation": gen, "status": "stopped"}}
            )
            self.assertIsNone(link.registered_generation("cluster"))

        # Exactly 1 registration per generation across 30 restart cycles despite concurrent snapshots
        self.assertEqual(len(sdk.requests), 30)

    async def test_fi03_active_peer_recovers_after_transient_first_registration_failure(self) -> None:
        sdk = FakeObserverSdk()
        sdk.online_domains["cluster"] = 1
        fail_once = {"left": 1}
        orig_req = sdk.request

        async def flaky_request(target, mtype, params, data, timeout=3.0):
            if target == "cluster.register_provider" and fail_once["left"] > 0:
                fail_once["left"] -= 1
                raise RuntimeError("transient_rpc_timeout")
            return await orig_req(target, mtype, params, data, timeout=timeout)

        sdk.request = flaky_request  # type: ignore[method-assign]
        link = PeerRegistrationLink(sdk, "provider_cnb", retry_delays=(0.02, 0.05, 0.1))
        link.add_registration("cluster", "cluster.register_provider", "RegisterProvider", lambda: {"provider_id": "provider_cnb"})
        await link.start()
        self.assertIsNone(link.registered_generation("cluster"))
        # No additional observer events arrive, yet registration still converges!
        await asyncio.sleep(0.15)
        self.assertEqual(link.registered_generation("cluster"), 1)
        self.assertEqual(len(sdk.requests), 1)

    async def test_fi04_subscription_failure_and_notify_failure_both_recover(self) -> None:
        sdk = FakeObserverSdk()
        sdk.online_domains["cluster"] = 1
        sub_fails = {"left": 1}
        notify_fails = {"left": 1}
        orig_sub = sdk.subscribe_observer
        orig_req = sdk.request

        async def flaky_sub():
            if sub_fails["left"] > 0:
                sub_fails["left"] -= 1
                raise RuntimeError("observer_unavailable")
            return await orig_sub()

        async def flaky_req(target, mtype, params, data, timeout=3.0):
            if target == "cluster.notify_provider_changed" and notify_fails["left"] > 0:
                notify_fails["left"] -= 1
                raise RuntimeError("transient_notify_failure")
            return await orig_req(target, mtype, params, data, timeout=timeout)

        sdk.subscribe_observer = flaky_sub  # type: ignore[method-assign]
        sdk.request = flaky_req  # type: ignore[method-assign]

        link = PeerRegistrationLink(sdk, "provider_cnb", retry_delays=(0.02, 0.05, 0.1))
        link.add_registration("cluster", "cluster.register_provider", "RegisterProvider", lambda: {"provider_id": "provider_cnb"})
        await link.start()
        self.assertFalse(link.subscribed)
        await asyncio.sleep(0.12)
        self.assertTrue(link.subscribed)

        ok = await link.notify_peer("cluster", "cluster.notify_provider_changed", "NotifyProviderChanged", {"provider_id": "provider_cnb"})
        self.assertFalse(ok)
        await asyncio.sleep(0.12)
        self.assertTrue(any(r[0] == "cluster.notify_provider_changed" for r in sdk.requests))

    async def test_fi07_stream_revision_and_late_rpc_ordering(self) -> None:
        sdk = FakeObserverSdk()
        sdk.online_domains["cluster"] = 2
        link = PeerRegistrationLink(sdk, "provider_cnb", retry_delays=(0.02,))
        link.add_registration("cluster", "cluster.register_provider", "RegisterProvider", lambda: {"provider_id": "provider_cnb"})
        await link.start()

        # Stream A rev 5 -> gen 2 active
        await sdk.emit_observation({
            "message_type": "DomainStateSnapshot",
            "details": {"stream_id": "s1", "revision": 5, "domains": [{"domain_id": "cluster", "generation": 2, "status": "active"}]},
        })
        self.assertEqual(link.registered_generation("cluster"), 2)

        # Stale rev 3 on same stream s1 trying to mark cluster stopped -> must be ignored!
        await sdk.emit_observation({
            "message_type": "DomainStateSnapshot",
            "details": {"stream_id": "s1", "revision": 3, "domains": [{"domain_id": "cluster", "generation": 1, "status": "stopped"}]},
        })
        self.assertEqual(link.registered_generation("cluster"), 2)

        # Stream s2 replaces baseline completely: lower gen (1 < 2) still re-registers (R15/FI-20)!
        sdk.online_domains["cluster"] = 1
        await sdk.emit_observation({
            "message_type": "DomainStateSnapshot",
            "details": {"stream_id": "s2", "revision": 1, "domains": [{"domain_id": "cluster", "generation": 1, "status": "active"}]},
        })
        self.assertEqual(link.registered_generation("cluster"), 1)

        # Snapshot omitting cluster (e.g., after detach) prunes active/registered state (R15/FI-20)
        await sdk.emit_observation({
            "message_type": "DomainStateSnapshot",
            "details": {"stream_id": "s2", "revision": 2, "domains": []},
        })
        self.assertIsNone(link.registered_generation("cluster"))

    async def test_fi21_business_rejection_and_target_offline_do_not_replay_timers(self) -> None:
        sdk = FakeObserverSdk()
        sdk.online_domains["cluster"] = 1
        attempts = {"count": 0}
        orig_req = sdk.request

        async def rejecting_req(target, mtype, params, data, timeout=3.0):
            if target == "cluster.notify_provider_changed":
                attempts["count"] += 1
                raise RuntimeError("invalid_request: bad payload")
            return await orig_req(target, mtype, params, data, timeout=timeout)

        sdk.request = rejecting_req  # type: ignore[method-assign]
        link = PeerRegistrationLink(sdk, "provider_cnb", retry_delays=(0.02, 0.03))
        link.add_registration("cluster", "cluster.register_provider", "RegisterProvider", lambda: {"provider_id": "provider_cnb"})
        await link.start()

        ok = await link.notify_peer("cluster", "cluster.notify_provider_changed", "NotifyProviderChanged", {"provider_id": "bad"})
        self.assertFalse(ok)
        await asyncio.sleep(0.08)
        # Non-retryable business rejection MUST NOT trigger timer retries (R16/FI-21)
        self.assertEqual(attempts["count"], 1)


if __name__ == "__main__":
    unittest.main()
