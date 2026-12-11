"""Safe history facts projected from a single authoritative Provider record."""
from __future__ import annotations

from typing import Any

from .lifecycle import VERSION
from .store import RESOURCE_STATES


def resource_history_fact(row: dict[str, Any]) -> dict[str, Any] | None:
    """Never expose runtime receipts, credentials, or a guessed job outcome."""
    if row.get("runner_contract") != VERSION:
        return None
    allocation_id = row.get("client_ref")
    resource_id = row.get("resource_id")
    state = row.get("state")
    if any(not isinstance(value, str) or not value or value != value.strip()
           for value in (allocation_id, resource_id, state)) or state not in RESOURCE_STATES:
        return None
    fact = {"version": 1, "allocation_id": allocation_id, "resource_id": resource_id, "state": state}
    confirmed_at = row.get("release_confirmed_at")
    if state == "released" and isinstance(confirmed_at, str) and confirmed_at:
        fact["release_confirmed_at"] = confirmed_at
    usage = row.get("compute_usage")
    if isinstance(usage, dict):
        duration, source = usage.get("duration_ms"), usage.get("source")
        if type(duration) is int and 0 <= duration <= 2**53 - 1 and isinstance(source, str) and source:
            fact["compute_usage"] = {"duration_ms": duration, "source": source}
    return fact
