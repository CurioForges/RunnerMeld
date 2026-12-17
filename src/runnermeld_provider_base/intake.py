"""Provider v1 handler assembly and durable request intake."""

import asyncio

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


def register_handlers(domain, admit):
    """Register the public v1 surface on a single Provider domain."""
    registrations = load_provider_registrations()
    lock = asyncio.Lock()

    async def read_one(record_id):
        reply = await domain.storage_query(record_id=record_id, limit=1)
        records = reply["items"]
        return records[0]["data"] if records else None

    @domain.handler("request_resource", registrations["request_resource"])
    async def request_resource(msg):
        if msg.source_domain != "cluster":
            raise fail("forbidden", "Only Cluster can request resources")

        data = msg.data
        request_id = data["request_id"]
        record_id = f"request:{msg.source_domain}:{request_id}"
        runner = {**data["runner"], "labels": sorted(data["runner"]["labels"])}
        intent = {**data, "runner": runner}

        async with lock:
            try:
                previous = await read_one(record_id)
                if previous is not None:
                    if previous["intent"] != intent:
                        raise fail("identity_conflict", "Request identity already has a different intent")
                    return previous["result"]

                config = await read_one("global")
                authorizations = (config or {}).get("runner_registration_authorizations", {})
                if not authorizations.get(runner["gitea_url"]):
                    raise fail("authorization_unavailable", "Runner registration authorization is unavailable",
                               retryable=True)

                await admit(intent)
                result = {
                    "request_id": request_id, "resource_id": None,
                    "status": "accepted", "accepted": True,
                }
                await domain.storage_insert(record_id, "request", {"intent": intent, "result": result},
                                            upsert=False)
                return result
            except DomainRequestError:
                raise fail("unavailable", "Provider request storage is unavailable", retryable=True) from None

    async def unavailable(_msg):
        raise fail("unavailable", "This Provider operation is not implemented")

    @domain.handler("release_resource", registrations["release_resource"])
    async def release_resource(msg):
        if msg.source_domain != "cluster":
            raise fail("forbidden", "Only Cluster can release resources")
        await unavailable(msg)

    domain.handler("get_status", registrations["get_status"])(unavailable)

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
