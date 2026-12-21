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
AUTHORIZATION_CONFIGURED_FIELD = "runner_registration_authorizations_configured"
CONFIG_UNAVAILABLE = "Provider configuration storage is unavailable"
FIELD_TYPES = {"text": str, "toggle": bool, "number": int}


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


def public_config_values(config, sections):
    invalid = "Saved Provider configuration is invalid"
    if not isinstance(config, dict):
        raise fail("unavailable", invalid)

    authorizations = config.get("runner_registration_authorizations", {})
    if not isinstance(authorizations, dict) or any(
        not isinstance(secret, str) for secret in authorizations.values()
    ):
        raise fail("unavailable", invalid)
    values = {AUTHORIZATION_CONFIGURED_FIELD: any(authorizations.values())}
    for section in sections:
        source = section.get("source")
        saved = config.get(source, {}) if source else config
        if not isinstance(saved, dict):
            raise fail("unavailable", invalid)
        for field in section["fields"]:
            key = field["key"]
            if key in saved:
                value = saved[key]
                if type(value) is not FIELD_TYPES[field["widget"]]:
                    raise fail("unavailable", invalid)
                values[key] = value
    return values


def register_handlers(domain, capacity_for_spec, config_schema, validate_config_update):
    """Register v1 handlers for a Provider with one domain-wide capacity pool."""
    registrations = load_provider_registrations()
    lock = asyncio.Lock()

    async def read_one(record_id, *, error_message="Provider request storage is unavailable"):
        try:
            reply = await domain.storage_query(record_id=record_id, limit=1)
        except DomainRequestError:
            raise fail("unavailable", error_message, retryable=True) from None
        records = reply["items"]
        return records[0]["data"] if records else None

    async def has_obligation(**selector):
        try:
            reply = await domain.storage_query(category=REQUEST_CATEGORY, filter=selector, limit=1)
        except DomainRequestError:
            raise fail("unavailable", "Provider obligation storage is unavailable", retryable=True) from None
        return bool(reply["items"])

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

    @domain.handler("get_config", config_contract(
        "Read redacted Provider configuration", "GetConfig", {"const": {}},
        object_schema(values=mapping), {}, {"values": {AUTHORIZATION_CONFIGURED_FIELD: False}},
    ))
    async def get_config(_msg):
        config = await read_one("global", error_message=CONFIG_UNAVAILABLE)
        values = public_config_values({} if config is None else config, config_schema["sections"])
        return {"values": values}

    sections = [
        {key: value for key, value in section.items() if key != "source"}
        for section in config_schema["sections"]
    ]
    sections.append({
        "section_id": "runner_registration",
        "title": "Runner 注册授权",
        "fields": [{
            "key": AUTHORIZATION_CONFIGURED_FIELD,
            "widget": "toggle", "label": "已配置 Runner 注册授权", "readonly": True,
        }],
    })
    schema = {**config_schema, "sections": sections}

    @domain.handler("get_config_schema", config_contract(
        "Describe Provider configuration", "GetConfigSchema", {"const": {}},
        object_schema(group_title={"type": "string"}, group_description={"type": "string"},
                      order={"type": "integer"}, sections={"type": "array"}),
        {}, schema,
    ))
    async def get_config_schema(_msg):
        return schema

    patch = object_schema(values=mapping, operation_id={"type": "string", "minLength": 1})
    patch["required"] = ["values"]
    fields = {
        field["key"]: (section.get("source"), FIELD_TYPES[field["widget"]])
        for section in config_schema["sections"] for field in section["fields"]
        if not field.get("readonly")
    }

    @domain.handler("set_config", config_contract(
        "Update Provider configuration", "SetConfig", patch,
        object_schema(updated={"type": "boolean"}, values=mapping, provider_status=mapping),
        {"values": {}}, {"updated": False, "values": {}, "provider_status": {}},
    ))
    async def set_config(msg):
        changes = msg.data["values"]
        async with lock:
            saved = await read_one("global", error_message=CONFIG_UNAVAILABLE)
            current = {} if saved is None else saved
            if not isinstance(current, dict):
                raise fail("unavailable", "Saved Provider configuration is invalid")

            candidate = current.copy()
            for key, value in changes.items():
                if key not in fields:
                    raise fail("invalid_request", "Unknown or read-only Provider configuration field")
                source, value_type = fields[key]
                if type(value) is not value_type:
                    raise fail("invalid_request", f"Invalid value type for {key}")
                if source:
                    section = candidate.get(source, {})
                    if not isinstance(section, dict):
                        raise fail("unavailable", "Saved Provider configuration is invalid")
                    candidate[source] = {**section, key: value}
                else:
                    candidate[key] = value

            runner_identity_changed, replaced_spec = validate_config_update(current, candidate, changes)
            values = public_config_values(candidate, config_schema["sections"])
            updated = candidate != current
            if updated:
                if runner_identity_changed and (
                    await has_obligation(holds_capacity=True) or await has_obligation(cleanup="pending")
                ):
                    raise fail("conflict", "Cannot change Runner paths while obligations remain")
                if replaced_spec is not None and await has_obligation(holds_capacity=True, spec_id=replaced_spec):
                    raise fail("conflict", "Cannot repoint a specification with active allocations")
                try:
                    await domain.storage_insert("global", "config", candidate)
                except DomainRequestError:
                    raise fail("unavailable", CONFIG_UNAVAILABLE, retryable=True) from None

            return {"updated": updated, "values": values,
                    "provider_status": {"enabled": values.get("enabled"), "status": "unknown"}}
