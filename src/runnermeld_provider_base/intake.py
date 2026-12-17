"""Provider v1 handler assembly and durable request intake."""

import asyncio
from datetime import datetime, timezone

from atelier_sdk import DomainExecutionFailed, DomainRequestError

from .registration_contract import load_provider_registrations


def fail(code, message, *, retryable=False):
    return DomainExecutionFailed({
        "code": code, "message": message, "retryable": retryable, "details": {},
    })


def config_contract(purpose, message_type, data_schema, result_schema, data_example, result_example):
    return {
        "purpose": purpose,
        "version": 1,
        "messages": [{
            "message_type": message_type,
            "params_schema": {"const": {}},
            "data_schema": data_schema,
            "result_schema": result_schema,
            "example": {"params": {}, "data": data_example, "result": result_example},
        }],
    }


def object_schema(**properties):
    return {
        "type": "object", "properties": properties, "required": list(properties),
        "additionalProperties": False,
    }


REQUEST_CATEGORY = "request"
STORAGE_PAGE_MAX_ROWS = 2000


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def request_record_id(request_id):
    # Cluster is the only request owner under this contract.
    return f"request:cluster:{request_id}"


async def held_slots(domain, capacity):
    count = 0
    cursor = None
    while count < capacity:
        reply = await domain.storage_query(
            category=REQUEST_CATEGORY, filter={"holds_capacity": True},
            page=True, limit=min(capacity - count, STORAGE_PAGE_MAX_ROWS), cursor=cursor,
        )
        count += len(reply["items"])
        cursor = reply["next_cursor"]
        if cursor is None:
            break
    return count


def acceptance(record):
    return {
        "request_id": record["request_id"], "resource_id": record["resource_id"],
        "status": record["status"], "accepted": True,
    }


def register_handlers(domain, capacity_for_spec):
    """Register v1 handlers for a Provider with one domain-wide capacity pool."""
    registrations = load_provider_registrations()
    lock = asyncio.Lock()

    async def read_one(record_id):
        try:
            reply = await domain.storage_query(record_id=record_id, limit=1)
        except DomainRequestError:
            raise fail("unavailable", "Provider request storage is unavailable", retryable=True) from None
        records = reply["items"]
        return records[0]["data"] if records else None

    @domain.handler("request_resource", registrations["request_resource"])
    async def request_resource(msg):
        if msg.source_domain != "cluster":
            raise fail("forbidden", "Only Cluster can request resources")

        data = msg.data
        record_id = request_record_id(data["request_id"])
        runner = {**data["runner"], "labels": sorted(data["runner"]["labels"])}
        intent = {**data, "runner": runner}

        async with lock:
            previous = await read_one(record_id)
            if previous is not None:
                if previous["intent"] != intent:
                    raise fail("identity_conflict", "Request identity already has a different intent")
                return acceptance(previous)

            config = await read_one("global") or {}
            authorizations = config.get("runner_registration_authorizations", {})
            if not authorizations.get(runner["gitea_url"]):
                raise fail("authorization_unavailable", "Runner registration authorization is unavailable",
                           retryable=True)

            try:
                capacity = capacity_for_spec(config, intent["spec_id"])
                if capacity == 0 or await held_slots(domain, capacity) >= capacity:
                    raise fail("capacity_exhausted", "Provider capacity is exhausted", retryable=True)
            except DomainRequestError:
                raise fail("unavailable", "Provider capacity storage is unavailable", retryable=True) from None

            record = {
                "intent": intent,
                "request_id": data["request_id"],
                "resource_id": None,
                "spec_id": data["spec_id"],
                "revision": 1,
                "observed_at": utc_now(),
                "status": "accepted",
                "runner_id": None,
                "holds_capacity": True,
                "failure": None,
                "usage": None,
                "cleanup": "pending",
            }
            try:
                await domain.storage_insert(record_id, REQUEST_CATEGORY, record, upsert=False)
            except DomainRequestError:
                raise fail("execution_unknown", "Confirm request admission by its original request ID",
                           retryable=True) from None
            return acceptance(record)

    @domain.handler("get_status", registrations["get_status"])
    async def get_status(msg):
        request_id = msg.data.get("request_id")
        if request_id is None:
            raise fail("unavailable", "Only request ID status queries are implemented")
        record = await read_one(request_record_id(request_id))
        if record is None:
            raise fail("not_found", "Provider request was not found")
        if "resource_id" in msg.data and msg.data["resource_id"] != record["resource_id"]:
            raise fail("identity_conflict", "Request and resource IDs do not identify the same obligation")
        return {
            "version": 1, "provider_id": domain.domain, "observed_at": utc_now(), "scope": "resource",
            "fact": {key: value for key, value in record.items() if key != "intent"},
        }

    async def unavailable(_msg):
        raise fail("unavailable", "This Provider operation is not implemented")

    @domain.handler("release_resource", registrations["release_resource"])
    async def release_resource(msg):
        if msg.source_domain != "cluster":
            raise fail("forbidden", "Only Cluster can release resources")
        await unavailable(msg)

    mapping = {"type": "object"}
    domain.handler("get_config", config_contract(
        "Read redacted Provider configuration", "GetConfig", {"const": {}},
        object_schema(values=mapping), {}, {"values": {}},
    ))(unavailable)
    domain.handler("get_config_schema", config_contract(
        "Describe Provider configuration", "GetConfigSchema", {"const": {}},
        object_schema(group_title={"type": "string"}, group_description={"type": "string"},
                      order={"type": "integer"}, sections={"type": "array"}),
        {}, {"group_title": "Provider", "group_description": "", "order": 0, "sections": []},
    ))(unavailable)
    patch = object_schema(values=mapping, operation_id={"type": "string", "minLength": 1})
    patch["required"] = ["values"]
    domain.handler("set_config", config_contract(
        "Update Provider configuration", "SetConfig", patch,
        object_schema(updated={"type": "boolean"}, values=mapping, provider_status=mapping),
        {"values": {}}, {"updated": False, "values": {}, "provider_status": {}},
    ))(unavailable)
