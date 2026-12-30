/** Published Kernel v0.0.8 contracts for Web's addressed messages. */
import { ALLOWED_WIDGETS } from "./schema_registry.mjs";

const empty = { const: {} };
const string = { type: "string" };
const id = { type: "string", minLength: 1 };
const bool = { type: "boolean" };
const count = { type: "integer", minimum: 0 };

function record(required, optional = {}) {
  return { type: "object", required: Object.keys(required), properties: { ...required, ...optional } };
}

function array(items) {
  return { type: "array", items };
}

function contract(purpose, message_type, data_schema, result_schema, data, result) {
  return {
    purpose, version: 1,
    messages: [{
      message_type, params_schema: empty, data_schema, result_schema,
      example: { params: {}, data, result },
    }],
  };
}

const accepted = record({ accepted: bool });
const slot = record({ runner_id: id, provider_id: id, spec_id: id, matrix_state: id, index: count });
const clusterView = record({
  domain_id: { const: "cluster" }, online: bool, observed_at: id,
  runners: array(slot), matrix_slots: array(slot),
  active_tasks: array(record({ allocation_id: id, provider_id: id, spec_id: id, phase: id })),
});
const providerView = record({
  provider_id: { type: "string", pattern: "^provider_" }, online: bool, display_name: id, enabled: bool,
  status: { enum: ["ready", "disabled", "degraded"] },
  specs: array(record({ spec_id: id, os: string, arch: string, enabled: bool, allocatable: bool })),
  shared_pools: array(record({ pool_id: id, limit: count, active: count, reserved: count, spec_ids: array(id) })),
  quota: record({ status: id, dimensions: array(record({}, {
    limit: { type: ["number", "null"] }, remaining: { type: ["number", "null"] },
  })) }),
});
const historyTask = record({
  allocation_id: id, provider_id: id, resource_id: id, job_id: count, status: { const: "completed" },
  phase: id, allocation_started_at: id,
});
const settingField = record({ key: id, widget: { enum: [...ALLOWED_WIDGETS] }, label: id });
const settings = record({
  group_title: id,
  sections: { ...array(record({
    section_id: id, title: id, fields: { ...array(settingField), minItems: 1 },
  })), minItems: 1 },
}, { group_description: { type: ["string", "null"] }, order: { type: ["integer", "null"] } });

export const webContracts = {
  accept_view: contract(
    "Accept a versioned dashboard view from its owning domain", "PushDashboardView",
    record({ version: { const: 1 }, revision: count, view: { anyOf: [clusterView, providerView] } }),
    accepted,
    { version: 1, revision: 1, view: { domain_id: "cluster", online: true,
      observed_at: "2026-01-01T00:00:00Z", runners: [], matrix_slots: [], active_tasks: [] } },
    { accepted: true },
  ),
  accept_history: contract(
    "Accept a completed task update or history reload from Cluster", "PushHistoryTask",
    {
      ...record({ version: { const: 1 } }, { reload: bool, job: historyTask }),
      anyOf: [
        { required: ["reload"], properties: { reload: { const: true } } },
        { required: ["job"] },
      ],
    },
    accepted, { version: 1, reload: true }, { accepted: true },
  ),
  get_info: contract(
    "Read Web's runtime bindings and registered settings owners", "GetWebInfo", empty,
    record({ domain_id: { const: "runnermeld_web" },
      bindings: { type: "object", additionalProperties: record({
        host: id, port: { type: "integer", minimum: 1, maximum: 65535 },
      }) },
      registered_settings_domains: array(id),
    }),
    {}, { domain_id: "runnermeld_web", bindings: { http: { host: "127.0.0.1", port: 18800 } }, registered_settings_domains: [] },
  ),
  register_settings_schema: contract(
    "Register declarative settings fields under the authenticated owner", "RegisterSettingsSchema",
    settings, record({ registered: { const: true }, domain_id: id, sections: count }),
    { group_title: "Fixture settings", sections: [{
      section_id: "fixture", title: "Fixture", fields: [{ key: "enabled", widget: "toggle", label: "Enabled" }],
    }] },
    { registered: true, domain_id: "fixture", sections: 1 },
  ),
};
