import asyncio
from unittest import IsolatedAsyncioTestCase

from provider_local.adapter import reservation_identity
from provider_local.resident import LeaseChannel, ResidentLease, WorkerPeer
from provider_local.state import apply_spec_updates, default_config, default_specs, local_supply_facts, validate_config_update
from runnermeld_provider_base.lifecycle import AdapterUnavailable


class ResidentLeaseTests(IsolatedAsyncioTestCase):
    async def test_registration_is_ephemeral_and_pins_the_allocation_marker(self):
        channel = LeaseChannel(WorkerPeer("debian", "0" * 64, "", ""))
        slot = "loc-" + "a" * 32
        adapter = ResidentLease(channel, slot)
        target = {"url": "https://git.example.test", "name": "test-slot",
                  "labels": ["linux-x64:host", "local"], "mode": "ephemeral"}
        with self.assertRaises(AdapterUnavailable):
            await adapter.register(target, "temporary", "op")
        self.assertEqual(await channel.exchange("poll", {}), [])
        task = asyncio.create_task(adapter.register(target, "temporary", "op"))
        await asyncio.sleep(0)
        [command] = await channel.exchange("poll", {})
        self.assertEqual(command["Slot"], slot)
        self.assertEqual(command["Labels"], ["linux-x64", "local", slot])
        await channel.exchange("receipt", {"ID": command["ID"], "Fact": {"runner_id": 30}})
        await task
        self.assertEqual(await channel.exchange("poll", {}), [])
        self.assertEqual(channel.pending, {})

    async def test_docker_runs_independent_of_local_host_pool(self):
        cfg, specs = default_config(), default_specs()
        sid = next(iter(specs))
        _, updates = validate_config_update(cfg, {"spec_capacities": [
            {"spec_id": sid, "host": "localhost", "capacity": 4},
            {"spec_id": "debian-docker", "host": "debian", "resident": True, "capacity": 4},
        ]})
        apply_spec_updates(cfg, cfg, specs, {}, updates)
        debian = specs["debian-docker"]
        self.assertEqual(debian["lifecycle_mode"], "ephemeral")
        self.assertEqual(reservation_identity(debian).instance_ref, "resident:debian")
        self.assertEqual(local_supply_facts(cfg, specs, {}).stages["debian-docker"][0], "blocked")
        ready = local_supply_facts(cfg, specs, {}, "debian")
        self.assertEqual(ready.stages["debian-docker"], ("healthy", None))
        self.assertEqual([pool["limit"] for pool in ready.pools], [4, 4])
