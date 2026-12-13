"""Durable logical resource reservation; no external provisioning in create."""
from __future__ import annotations

from copy import deepcopy
from dataclasses import dataclass

from .admission import AdmissionDenied, require_capacity
from .lifecycle import VERSION, result as managed_result
from .publication import ACTIVE_RESOURCE_STATES, publish_changed, utc_now


@dataclass(frozen=True)
class ReservationIdentity:
    resource_id: str
    instance_ref: str
    state: str = "ready"
    resource_facts: dict | None = None


async def reserve_resource(data, store, load_state, project, allocate_identity) -> tuple[dict, str | None]:
    """Caller holds the admission lock. The identity callback must not perform external I/O."""
    if not isinstance(data, dict):
        raise AdmissionDenied("invalid_request", "请求载荷必须为对象")
    op_id = str(data.get("operation_id") or "").strip()
    client_ref = str(data.get("client_ref") or "").strip()
    spec_id = str(data.get("spec_id") or "").strip()
    if not op_id or not client_ref or not spec_id:
        raise AdmissionDenied("invalid_request", "create_resource 必须提供 operation_id、client_ref 与 spec_id")

    version = data.get("runner_contract")
    if version is not None and (type(version) is not int or version != VERSION):
        raise AdmissionDenied("not_supported", "Unsupported Runner lifecycle contract")

    status, cached = await store.lookup_op_dedup(op_id, "create_resource", data)
    if status == "hit" and cached is not None:
        if rejected := cached.get("rejected"):
            raise AdmissionDenied(**rejected)
        return cached, None
    if status == "conflict":
        raise AdmissionDenied("conflict", f"operation_id '{op_id}' has a different action or payload")
    config, specs, resources = await load_state()
    saved_specs = deepcopy(specs)

    async def replay(existing: dict, response: dict):
        # A prior resource insert may have committed before the projection.
        # Repair that partial publication without assigning another resource.
        changed = await publish_changed(store, saved_specs, specs, project(config, specs, resources))
        return response, existing["resource_id"] if changed else None

    for existing in resources.values():
        if existing.get("client_ref") != client_ref:
            if (existing.get("runner_contract") == VERSION
                and existing["runner_runtime"]["operations"]["create"]["id"] == op_id):
                raise AdmissionDenied("conflict", "Allocation create operation already belongs to another resource")
            continue
        if existing.get("runner_contract") == VERSION or version == VERSION:
            if existing.get("runner_contract") != version or existing.get("spec_id") != spec_id or existing["runner_runtime"]["operations"]["create"]["id"] != op_id:
                raise AdmissionDenied("conflict", "Allocation create identity conflict")
            return await replay(existing, managed_result(existing))
        if existing.get("state") in ACTIVE_RESOURCE_STATES:
            return await replay(existing, {
                "resource_id": existing["resource_id"],
                "spec_id": existing["spec_id"],
                "state": existing["state"],
                "idempotent_hit": True,
            })
    try:
        if spec_id not in specs:
            raise AdmissionDenied("not_found", f"未知算力规格 '{spec_id}'")
        meta, _ = project(config, specs, resources)
        spec = specs[spec_id]
        if version == VERSION and spec.get("capabilities", {}).get("runner_lifecycle_version") != VERSION:
            raise AdmissionDenied("not_supported", "Managed Runner unavailable for this specification")
        require_capacity(config, spec, meta)
    except AdmissionDenied as exc:
        if version == VERSION:
            # The admission lock covers the resource lookup and this decision.
            # A late retry can never create a reservation after this refusal.
            details = {**(exc.details or {}), "create_refused": {
                "operation_id": op_id, "client_ref": client_ref, "spec_id": spec_id,
            }}
            rejected = {"code": exc.code, "message": str(exc), "retryable": exc.retryable,
                        "details": details}
            await store.record_op_dedup(op_id, "create_resource", data, {"rejected": rejected})
            raise AdmissionDenied(**rejected) from None
        raise

    identity = allocate_identity(spec)
    rid = identity.resource_id
    if identity.state not in {"ready", "creating"} or (version is None and identity.state != "ready"):
        raise AdmissionDenied("invalid_request", "Invalid resource reservation state")
    if not rid or rid in resources:
        raise AdmissionDenied("conflict", "Provider resource identity already exists")
    now = utc_now()
    resource = {
        **(identity.resource_facts or {}),
        "resource_id": rid,
        "provider_id": store.provider_id,
        "spec_id": spec_id,
        "lifecycle_mode": "ephemeral",
        "state": identity.state,
        "client_ref": client_ref,
        "provider_instance_ref": identity.instance_ref,
        "created_at": now,
        "updated_at": now,
        "last_error": None,
    }
    if version == VERSION:
        resource.update({
            "runner_contract": VERSION,
            "runner_runtime": {"phase": "reserved", "cleanup": "none", "operations": {"create": {"id": op_id}}},
        })
    resources[rid] = resource
    meta, quota = project(config, specs, resources)
    await store.publish_supply(config=None, meta=meta, quota=quota, specs=specs, changed_resources=[resource])
    if version == VERSION:
        response = managed_result(resource)
    else:
        response = {key: resource[key] for key in ("resource_id", "spec_id", "state", "provider_instance_ref")}
        await store.record_op_dedup(op_id, "create_resource", data, response)
    return response, rid
