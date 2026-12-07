"""Common admission against already-projected specification and pool facts."""
from __future__ import annotations


def admits_new(stage: object) -> bool:
    return stage == "healthy"


class AdmissionDenied(Exception):
    def __init__(self, code: str, message: str, *, retryable: bool = False, details: dict | None = None):
        super().__init__(message)
        self.code = code
        self.retryable = retryable
        self.details = details


def require_capacity(config: dict, spec: dict, meta: dict) -> None:
    """Admit only a provisionable specification with space in every enclosing pool."""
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
    for pool in meta.get("shared_pools") or []:
        if spec_id in (pool.get("spec_ids") or []):
            occupied = int(pool.get("active", 0)) + int(pool.get("reserved", 0))
            limit = int(pool.get("limit", 1))
            if occupied >= limit:
                raise AdmissionDenied(
                    "capacity_unavailable",
                    f"本机共享并发槽池 '{pool.get('pool_id')}' 已满 ({occupied}/{limit})",
                    retryable=True,
                    details={"pool_id": pool.get("pool_id"), "limit": limit, "occupied": occupied},
                )
