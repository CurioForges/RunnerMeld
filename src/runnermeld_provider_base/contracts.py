"""Published Kernel contracts for the shared Provider handlers."""
from .lifecycle import STOP_MODES, VERSION
from .store import RESOURCE_STATES

STRING = {"type": "string"}
ID = {"type": "string", "minLength": 1}
BOOL = {"type": "boolean"}
COUNT = {"type": "integer", "minimum": 0}
NULL_STRING = {"type": ["string", "null"]}
EMPTY = {"const": {}}
PROVIDER_ID = {"type": "string", "pattern": "^provider_"}
STATUS = {"enum": ["ready", "disabled", "degraded"]}
OBSERVED_AT = "2026-01-01T00:00:00Z"


def record(required, optional=None):
    return {
        "type": "object",
        "required": list(required),
        "properties": {**required, **(optional or {})},
    }


def array(items):
    return {"type": "array", "items": items}


def contract(purpose, message_type, data_schema, result_schema, data, result):
    return {
        "purpose": purpose,
        "version": 1,
        "messages": [{
            "message_type": message_type,
            "params_schema": EMPTY,
            "data_schema": data_schema,
            "result_schema": result_schema,
            "example": {"params": {}, "data": data, "result": result},
        }],
    }


POOL = record({
    "pool_id": ID, "name": STRING, "limit": COUNT, "externally_active": COUNT,
    "active": COUNT, "reserved": COUNT, "spec_ids": array(ID),
})
SPEC = record({
    "spec_id": ID, "os": STRING, "arch": STRING, "enabled": BOOL, "allocatable": BOOL,
    "supply_stage": STRING, "capacity": COUNT, "active_count": COUNT, "pool_id": NULL_STRING,
})
QUOTA_DIMENSION = record({}, {
    "spec_id": NULL_STRING, "spec_ids": array(ID), "limit": {"type": ["number", "null"]},
    "remaining": {"type": ["number", "null"]}, "hard_limit_remaining": {"type": ["number", "null"]},
    "reset_at": NULL_STRING,
    "admission_costs": {"type": "object", "additionalProperties": {"type":"integer","minimum":1}},
})
QUOTA = record({"status": STRING, "dimensions": array(QUOTA_DIMENSION)})
QUOTA_EXAMPLE = {"status": "unknown", "dimensions": []}

STATE = {"enum": sorted(RESOURCE_STATES)}
RUNTIME_ID = {"type": ["integer", "null"], "minimum": 1}
ALLOCATION = {"resource_id": ID, "client_ref": ID, "operation_id": ID, "runner_contract": {"const": VERSION}}
RUNTIME = record({"phase": ID, "cleanup": ID, "operations": record({"create": record({"id": ID})})},
                 {"registration_accepted": BOOL, "gitea_runner_id": RUNTIME_ID, "launch_confirmed": BOOL})
MANAGED_RESULT = record({
    "resource_id": ID, "client_ref": ID, "spec_id": ID, "state": STATE,
    "runner_contract": {"const": VERSION}, "runner_runtime": RUNTIME,
})
SUPPLY_RESOURCE = record({
    "resource_id": ID, "spec_id": ID, "client_ref": NULL_STRING,
    "runner_contract": {"enum": [None, VERSION]}, "state": STATE, "lifecycle_mode": NULL_STRING,
    "runner_runtime": record({
        "phase": NULL_STRING, "cleanup": NULL_STRING, "registration_accepted": {"type": ["boolean", "null"]},
        "gitea_runner_id": RUNTIME_ID, "operations": record({
            "create": record({"id": NULL_STRING}), "stop": {"enum": [True, None]}, "release": {"enum": [True, None]},
        }),
    }),
})


def provider_contracts(provider_id, settings, values, config_fields):
    """Use the Provider's own default redacted values and published settings example."""
    identity = {"provider_id": provider_id, "display_name": values["display_name"], "enabled": values["enabled"]}
    status = "degraded" if values["enabled"] else "disabled"
    config_result = {"values": record({"enabled": BOOL, "display_name": ID}, config_fields)}
    # The owner publishes a whole values object. Settings updates are partial and
    # the public API already accepts both wrapped values and direct values.
    config_data = {
        "type": "object",
        "properties": {"operation_id": STRING},
        "if": {"required": ["values"]},
        "then": record({"values": record({}, config_fields)}),
        "else": record({}, config_fields),
    }
    settings_schema = record({
        "group_title": ID,
        "sections": {**array(record({
            "section_id": ID, "title": ID, "fields": {**array(record({
                "key": ID, "widget": ID, "label": ID,
            })), "minItems": 1},
        })), "minItems": 1},
    }, {"group_description": STRING, "order": {"type": "integer"}})

    allocation = {"resource_id": "fixture-resource", "client_ref": "fixture-allocation",
                  "operation_id": "fixture-operation", "runner_contract": VERSION}
    create = {"spec_id": "fixture-spec", "client_ref": allocation["client_ref"],
              "operation_id": "fixture-create", "runner_contract": VERSION}
    reserved = {"resource_id": allocation["resource_id"], "client_ref": allocation["client_ref"],
                "spec_id": create["spec_id"], "state": "creating", "runner_contract": VERSION,
                "runner_runtime": {"phase": "reserved", "cleanup": "none", "operations": {
                    "create": {"id": create["operation_id"]},
                }}}
    runner = {"url": "http://127.0.0.1:1", "name": "fixture-runner", "labels": ["linux"], "mode": "ephemeral"}
    registering = {**reserved, "runner_runtime": {
        **reserved["runner_runtime"], "phase": "registering", "cleanup": "pending", "target": runner,
    }}
    stopped = {**reserved, "runner_runtime": {**reserved["runner_runtime"], "phase": "never_started"}}
    legacy = record({"resource_id": ID, "state": {"const": "released"}})
    release_data = {
        **record({"resource_id": ID, "operation_id": ID}, {"client_ref": ID, "admin_api_token": STRING}),
        "if": {"required": ["runner_contract"], "properties": {"runner_contract": {"const": VERSION}}},
        "then": {"required": ["client_ref"]},
    }
    return {
        "get_web_view": contract(
            "Read the Provider dashboard projection", "GetDashboardView", EMPTY,
            record({"version": {"const": 1}, "revision": COUNT, "view": record({
                "provider_id": PROVIDER_ID, "display_name": ID, "enabled": BOOL, "status": STATUS,
                "status_reason": NULL_STRING, "shared_pools": array(POOL), "updated_at": ID,
                "online": {"const": True}, "specs": array(SPEC), "quota": QUOTA,
                "specs_status": {"const": "complete"}, "has_settings": {"const": True},
            })}), {},
            {"version": 1, "revision": 1, "view": {**identity, "status": status, "status_reason": None,
             "shared_pools": [], "updated_at": OBSERVED_AT, "online": True, "specs": [],
             "quota": QUOTA_EXAMPLE, "specs_status": "complete", "has_settings": True}},
        ),
        "get_cluster_supply": contract(
            "Read the Provider scheduling snapshot for Cluster", "GetClusterSupply",
            record({}, {"linked_resource_ids": array(ID)}),
            record({"version": {"const": 1}, "provider_id": PROVIDER_ID, "display_name": ID, "enabled": BOOL,
                    "pools": array(POOL), "specs": array(record(
                        {**SPEC["properties"], "managed_runner": BOOL, "gpu": NULL_STRING},
                          {"allocatable_reason": NULL_STRING},
                    )), "occupied": array(SUPPLY_RESOURCE),
                    "linked": {"type": "object", "additionalProperties": SUPPLY_RESOURCE}, "quota": QUOTA}),
            {}, {"version": 1, **identity, "pools": [], "specs": [], "occupied": [], "linked": {},
                 "quota": QUOTA_EXAMPLE},
        ),
        "get_config_schema": contract(
            "Read declarative Provider settings fields", "GetConfigSchema", EMPTY, settings_schema, {}, settings,
        ),
        "get_config": contract("Read redacted Provider settings", "GetConfig", EMPTY,
                               record(config_result), {}, {"values": values}),
        "set_config": contract(
            "Apply a partial Provider settings update", "SetConfig", config_data,
            record({"updated": {"const": True}, "provider_status": STATUS, **config_result}),
            {"values": {}}, {"updated": True, "provider_status": status, "values": values},
        ),
        "set_enabled": contract(
            "Set the enabled state of a Provider or one of its specifications", "SetProviderEnabled",
            record({"enabled": BOOL}, {"spec_id": NULL_STRING, "operation_id": STRING}),
            record({"provider_id": PROVIDER_ID, "spec_id": NULL_STRING, "enabled": BOOL, "provider_status": STATUS}),
            {"enabled": values["enabled"]},
            {"provider_id": provider_id, "spec_id": None, "enabled": values["enabled"], "provider_status": status},
        ),
        "create_resource": contract(
            "Reserve one logical resource for a client without launching a runner", "CreateResource",
            record({"spec_id": ID, "client_ref": ID, "operation_id": ID}, {"runner_contract": {"enum": [None, VERSION]}}),
            {"anyOf": [MANAGED_RESULT, {
                **record({"resource_id": ID, "spec_id": ID, "state": STATE},
                         {"provider_instance_ref": ID, "idempotent_hit": {"const": True}}),
                "not": {"required": ["runner_contract"]},
                "anyOf": [{"required": ["provider_instance_ref"]}, {"required": ["idempotent_hit"]}],
            }]}, create, reserved,
        ),
        "acquire_access": contract(
            "Read the host or SSH access descriptor for an existing direct reservation", "AcquireAccess",
            record({"resource_id": ID}), record({
                "resource_id": ID, "state": {"const": "ready"},
                "access": record({"protocol": {"enum": ["host", "ssh"]}, "host": ID, "workspace_dir": ID}),
                "lease_expires_at": ID,
            }), {"resource_id": allocation["resource_id"]},
            {"resource_id": allocation["resource_id"], "state": "ready", "lease_expires_at": OBSERVED_AT,
             "access": {"protocol": "host", "host": "localhost", "workspace_dir": "fixture-workspace"}},
        ),
        "start_resource": contract(
            "Authorize registration and launch for a reserved managed Runner", "StartResource",
            record({**ALLOCATION, "registration_token": ID, "admin_api_token": ID, "runner": record({
                "url": ID, "name": ID, "labels": {**array(ID), "minItems": 1}, "mode": {"const": "ephemeral"},
            })}), MANAGED_RESULT,
            {**allocation, "operation_id": "fixture-start", "runner": runner,
             "registration_token": "fixture-token", "admin_api_token": "fixture-admin"}, registering,
        ),
        "stop_resource": contract(
            "Request that a managed Runner stop in the specified mode", "StopResource",
            record({**ALLOCATION, "mode": {"enum": sorted(STOP_MODES)}}), MANAGED_RESULT,
            {**allocation, "operation_id": "fixture-stop", "mode": "graceful"}, stopped,
        ),
        "release_resource": contract(
            "Release a resource and advance any outstanding managed identity cleanup", "ReleaseResource",
            release_data, {"anyOf": [MANAGED_RESULT, {**legacy, "additionalProperties": False}]},
            {**allocation, "operation_id": "fixture-release"}, {**stopped, "state": "released"},
        ),
        "reconcile": contract(
            "Refresh Provider supply and observe outstanding managed work", "ReconcileProvider",
            EMPTY, record({"provider_id": PROVIDER_ID, "reconciled": {"const": True},
                           "provider_status": STATUS, "specs_count": COUNT, "observed_at": ID}),
            {}, {"provider_id": provider_id, "reconciled": True, "provider_status": status,
                 "specs_count": 0, "observed_at": OBSERVED_AT},
        ),
    }
