"""Common admission against already-projected specification and pool facts."""
from __future__ import annotations


def admits_new(stage: object) -> bool:
    return stage == "healthy"


MAX_SAFE_COUNT = (1 << 53) - 1


def pool_count(value, minimum=0):
    if type(value) is not int or not minimum <= value <= MAX_SAFE_COUNT:
        raise ValueError("invalid shared-pool count")
    return value


def validate_pools(pools, *, specs=None, projected=False):
    """One specification belongs to at most one shared pool."""
    if not isinstance(pools, (tuple, list)):
        raise ValueError("invalid shared pools")
    ids, membership = set(), {}
    for pool in pools:
        if not isinstance(pool, dict):
            raise ValueError("invalid shared pool")
        pid = pool.get("pool_id")
        if not isinstance(pid, str) or not pid or pid != pid.strip() or pid in ids:
            raise ValueError("invalid or duplicate shared pool ID")
        ids.add(pid)
        members = pool.get("spec_ids")
        if not isinstance(members, (tuple, list)) or not members:
            raise ValueError("shared pool has no members")
        for sid in members:
            if (not isinstance(sid, str) or not sid or sid != sid.strip()
                    or sid in membership or (specs is not None and sid not in specs)):
                raise ValueError("unknown or duplicate shared-pool member")
            membership[sid] = pool
        pool_count(pool.get("limit"), 1)
        outside = pool_count(pool.get("externally_active", 0))
        if projected:
            active = pool_count(pool.get("active"))
            reserved = pool_count(pool.get("reserved"))
            pool_count(active + reserved)
            if outside > active:
                raise ValueError("external occupation exceeds total active")
    return membership


class AdmissionDenied(Exception):
    def __init__(self, code: str, message: str, *, retryable: bool = False, details: dict | None = None):
        super().__init__(message)
        self.code = code
        self.retryable = retryable
        self.details = details


def require_capacity(config: dict, spec: dict, meta: dict) -> None:
    """Admit only a provisionable specification with space in its optional shared pool."""
    spec_id = spec["spec_id"]
    if not config.get("enabled", True) or not spec.get("enabled", True):
        raise AdmissionDenied("disabled", f"本机算力池或规格 '{spec_id}' 已停用")
    if spec.get("allocatable") is not True or not admits_new(spec.get("supply_stage")):
        raise AdmissionDenied(
            "capacity_unavailable", "Provider supply is blocked or unverified", retryable=True,
            details={"reason": spec.get("allocatable_reason")},
        )
    if int(spec["active_count"]) >= int(spec["capacity"]):
        raise AdmissionDenied(
            "capacity_unavailable",
            f"规格 '{spec_id}' 并发槽位已满 ({spec['active_count']}/{spec['capacity']})",
            retryable=True,
        )
    try:
        pool = validate_pools(meta.get("shared_pools", []), projected=True).get(spec_id)
        if spec.get("pool_id") != (pool["pool_id"] if pool else None):
            raise ValueError("inconsistent pool membership")
    except ValueError as exc:
        raise AdmissionDenied("capacity_unavailable", str(exc), retryable=True) from exc
    if pool is not None:
        occupied = pool["active"] + pool["reserved"]
        limit = pool["limit"]
        if occupied >= limit:
            raise AdmissionDenied(
                "capacity_unavailable", f"Shared pool '{pool['pool_id']}' is full",
                retryable=True, details={"pool_id": pool["pool_id"], "limit": limit, "occupied": occupied},
            )
