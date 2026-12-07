"""Project and publish provider-neutral supply from authoritative facts."""
from __future__ import annotations

from collections import Counter
from datetime import datetime, timezone

from .store import ProviderStore, extract_rows_strict

RESERVED = frozenset({"creating", "starting"})
ACTIVE = frozenset({"ready", "stopping", "releasing", "uncertain"})
ACTIVE_RESOURCE_STATES = ACTIVE | RESERVED


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def project_supply(config, specs, resources, *, provider_id, pools, stages, status_reasons):
    """Adapters supply pool membership/limits and quota-derived spec stages."""
    now = utc_now()
    enabled = bool(config.get("enabled", True))
    active, reserved = Counter(), Counter()
    for resource in resources.values():
        sid = resource.get("spec_id")
        if sid not in specs:
            continue
        if resource.get("state") in ACTIVE:
            active[sid] += 1
        elif resource.get("state") in RESERVED:
            reserved[sid] += 1

    for sid, spec in specs.items():
        stage, reason = stages.get(sid, ("blocked", "supply_unknown"))
        if not enabled:
            stage, reason = "blocked", "provider_disabled"
        elif not spec.get("enabled", True):
            stage, reason = "blocked", "spec_disabled"
        spec.update(active_count=active[sid] + reserved[sid], updated_at=now,
                    supply_stage=stage, allocatable=stage in {"healthy", "soft_limit"},
                    allocatable_reason=reason, pool_id=None)

    shared = []
    for pool in pools:
        members = sorted(set(pool["spec_ids"]).intersection(specs))
        if not members:
            continue
        shared.append({
            "pool_id": pool["pool_id"], "name": pool["name"], "limit": pool["limit"],
            "active": pool.get("externally_active", 0) + sum(active[sid] for sid in members),
            "reserved": sum(reserved[sid] for sid in members),
            "spec_ids": members,
        })
        for sid in members:
            if specs[sid]["pool_id"] is None:
                specs[sid]["pool_id"] = pool["pool_id"]

    status = ("disabled" if not enabled else
              "ready" if any(spec["allocatable"] for spec in specs.values()) else "degraded")
    return {
        "provider_id": provider_id, "display_name": config["display_name"],
        "enabled": enabled, "status": status, "status_reason": status_reasons.get(status),
        "shared_pools": shared, "updated_at": now,
    }


def without_time(row: dict) -> dict:
    return {k: v for k, v in row.items() if k not in {"updated_at", "observed_at"}}


async def publish_changed(store: ProviderStore, saved_specs: dict, specs: dict, projection: tuple[dict, dict]) -> bool:
    """Repair stale projections; observation timestamps do not count as changes."""
    meta, quota = projection
    prior_meta = extract_rows_strict(
        await store.sdk.storage_query(record_id="state"), f"{store.provider_id} supply projection")
    prior_quota, _ = await store.load_quota(dict)
    if (without_time(prior_meta[0] if prior_meta else {}) == without_time(meta)
        and without_time(prior_quota) == without_time(quota)
        and {sid: without_time(row) for sid, row in saved_specs.items()}
            == {sid: without_time(row) for sid, row in specs.items()}):
        return False
    await store.publish_supply(config=None, meta=meta, quota=quota, specs=specs)
    return True
