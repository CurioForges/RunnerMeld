import assert from "node:assert/strict";
import test from "node:test";
import { WebHttpServer } from "../http_server.mjs";
import { KernelBridge, projectRunners } from "../kernel_bridge.mjs";
import { SchemaValidationError, SettingsSchemaRegistry } from "../schema_registry.mjs";

const SAMPLE_PROVIDER_SCHEMA = {
  group_title: "CNB Cloud",
  group_description: "云原生开发容器算力供给",
  order: 10,
  sections: [
    {
      section_id: "auth",
      title: "接入与认证",
      fields: [
        { key: "enabled", widget: "toggle", label: "启用算力供给", required: true },
        { key: "endpoint", widget: "text", label: "API 地址", placeholder: "https://api.cnb.cool" },
        { key: "api_token", widget: "secret", label: "API 令牌", required: false },
        {
          key: "policy",
          widget: "select",
          label: "免费策略",
          options: [{ value: "strict", label: "严格免费" }],
        },
        { key: "soft_limit", widget: "number", label: "软限余量", min: 0, max: 10000, unit: "core_hour" },
        { key: "notes", widget: "textarea", label: "备注", rows: 2 },
        {
          key: "specs",
          widget: "kv_list",
          label: "规格配置",
          item_fields: [
            { key: "spec_id", widget: "text", label: "规格 ID" },
            { key: "capacity", widget: "number", label: "目标并发", min: 1, max: 32 },
          ],
        },
      ],
    },
  ],
};

function createFakeDomain() {
  const requests = [];
  const storage = {
    provider_cnb: {
      provider_meta: [{ data: { provider_id: "provider_cnb", display_name: "CNB Cloud", enabled: true, status: "ready" } }],
      spec: [
        {
          data: {
            spec_id: "linux-x64",
            enabled: true,
            allocatable: true,
            supply_stage: "healthy",
            capacity: 4,
            active_count: 1,
            lifecycle_mode: "ephemeral",
          },
        },
      ],
      resource: [
        {
          data: {
            resource_id: "res-01",
            spec_id: "linux-x64",
            lifecycle_mode: "ephemeral",
            state: "ready",
            client_ref: "alloc-01",
          },
        },
      ],
      quota: [
        {
          data: {
            status: "authoritative",
            dimensions: [{ name: "free_core_hours", scope: "provider", unit: "core_hour", limit: 1000, used: 220, remaining: 780 }],
          },
        },
      ],
    },
    provider_offline: {
      provider_meta: [{ data: { provider_id: "provider_offline", display_name: "Offline Cloud", enabled: true, status: "ready" } }],
      spec: [{ data: { spec_id: "linux-x64", enabled: true, allocatable: true, capacity: 2 } }],
      resource: [{ data: { resource_id: "res-off-01", spec_id: "linux-x64", state: "ready" } }],
      quota: [{ data: { status: "unknown", dimensions: [] } }],
    },
    cluster: {
      cluster_meta: [{ data: { cluster_status: "ready", gitea_url: "https://git.curioforge.top" } }],
      runner: [
        {
          data: {
            runner_id: "runner-cnb-01",
            provider_id: "provider_cnb",
            spec_id: "linux-x64",
            display_name: "CNB Linux #1",
            labels: ["linux", "linux-x64"],
            admin_enabled: true,
            daemon_state: "online_idle",
          },
        },
        {
          data: {
            runner_id: "runner-offline-01",
            provider_id: "provider_offline",
            spec_id: "linux-x64",
            display_name: "Offline #1",
            labels: ["linux"],
            admin_enabled: true,
            daemon_state: "offline_supply",
          },
        },
      ],
      allocation: [{ data: {
        allocation_id: "alloc-01", runner_id: "runner-cnb-01", provider_id: "provider_cnb",
        spec_id: "linux-x64", session_phase: "executing", resource_id: "res-cnb-01",
      } }],
    },
  };

  let providerConfig = {
    enabled: true,
    endpoint: "https://api.cnb.cool",
    api_token: "",
    api_token_configured: true,
    api_token_hint: "••••9876",
    policy: "strict",
    soft_limit: 50,
    notes: "",
    specs: [{ spec_id: "linux-x64", capacity: 4 }],
  };

  const domain = {
    requests,
    async queryRuntime() {
      return {
        domains: [
          { domain_id: "web", status: "active" },
          { domain_id: "cluster", status: "active" },
          { domain_id: "provider_cnb", status: "active" },
          { domain_id: "provider_offline", status: "offline" },
        ],
      };
    },
    async storageQuery({ domain: targetDomain, category, record_id }) {
      const table = storage[targetDomain];
      if (!table) return { records: [] };
      if (category) return { records: table[category] || [] };
      if (record_id === "state") return { records: table.provider_meta || table.cluster_meta || [] };
      if (record_id === "current") return { records: table.quota || [] };
      return { records: [] };
    },
    async queryLogs() {
      return {
        logs: [
          { source_domain: "provider_cnb", level: "INFO", message: "Quota refreshed", timestamp: "2026-12-03T02:00:00Z" },
          { source_domain: "provider_offline", level: "WARN", message: "Offline log should be hidden", timestamp: "2026-12-03T02:00:01Z" },
        ],
      };
    },
    async request(target, messageType, params, data) {
      requests.push({ target, messageType, params, data });
      if (target === "provider_cnb.get_config") {
        return { status: "completed", data: { values: structuredClone(providerConfig) } };
      }
      if (target === "provider_cnb.set_config") {
        if (data?.values?.soft_limit < 0) {
          const err = new Error("invalid soft_limit");
          err.status = "execution_failed";
          err.data = { error: { code: "invalid_request", message: "soft_limit 不能为负数" } };
          throw err;
        }
        providerConfig = { ...providerConfig, ...data.values };
        return { status: "completed", data: { updated: true } };
      }
      if (target === "cluster.get_config_schema") {
        const err = new Error("not implemented");
        err.status = "execution_failed";
        err.data = { error: { code: "not_implemented", message: "not yet" } };
        throw err;
      }
      return { status: "completed", data: { ok: true, echo: data } };
    },
  };
  return domain;
}

test("SettingsSchemaRegistry validates all 7 widgets and rejects invalid schemas", () => {
  const registry = new SettingsSchemaRegistry();
  const saved = registry.register("provider_cnb", SAMPLE_PROVIDER_SCHEMA);
  assert.equal(saved.domain_id, "provider_cnb");
  assert.equal(saved.sections[0].fields.length, 7);

  assert.throws(
    () =>
      registry.register("provider_bad", {
        group_title: "Bad",
        sections: [{ section_id: "s1", title: "S1", fields: [{ key: "x", widget: "raw_html", label: "Bad" }] }],
      }),
    SchemaValidationError
  );

  assert.throws(
    () =>
      registry.register("provider_dup", {
        group_title: "Dup",
        sections: [
          {
            section_id: "s1",
            title: "S1",
            fields: [
              { key: "k", widget: "text", label: "A" },
              { key: "k", widget: "toggle", label: "B" },
            ],
          },
        ],
      }),
    SchemaValidationError
  );
});

test("WebHttpServer serves sidebar-free CurioForge UI, stateless overview, settings pass-through, and SSE", async () => {
  const fakeDomain = createFakeDomain();
  const registry = new SettingsSchemaRegistry();
  registry.register("provider_cnb", SAMPLE_PROVIDER_SCHEMA);
  registry.register("provider_offline", { ...SAMPLE_PROVIDER_SCHEMA, group_title: "Offline Cloud" });

  const bridge = new KernelBridge(fakeDomain, registry);
  const server = new WebHttpServer(bridge, { host: "127.0.0.1", port: 0 });
  const { port } = await server.start();
  const base = `http://127.0.0.1:${port}`;

  try {
    // 1. Single-page HTML without sidebar & with canonical CurioForge SVG + settings toggle
    const htmlRes = await fetch(`${base}/`);
    assert.equal(htmlRes.status, 200);
    assert.equal(htmlRes.headers.get("x-content-type-options"), "nosniff");
    const html = await htmlRes.text();
    assert.ok(html.includes('viewBox="0 0 200 200"'), "Canonical CurioForge SVG must be present");
    assert.ok(html.includes('id="btn-settings"'), "Compact settings toggle button must be present");
    assert.ok(!html.includes('class="sidebar"'), "Left dark sidebar must not exist");
    assert.ok(!html.includes("btn-toggle-offline-providers"), "Offline domain toggle button must not exist");
    assert.ok(!html.includes('id="btn-register-runner"'), "Manual register runner button must be removed");
    assert.ok(html.includes("runner-matrix"), "OS-grouped runner status matrix must be present");
    assert.ok(html.includes("st-constrained"), "4-state matrix styles must be present");

    // 2. Stateless overview reads directly from authoritative tables
    const ovRes = await fetch(`${base}/api/overview`);
    assert.equal(ovRes.status, 200);
    const ov = await ovRes.json();
    assert.equal(ov.providers.length, 1);
    assert.equal(ov.providers[0].provider_id, "provider_cnb");
    assert.equal(ov.providers[0].specs[0].capacity, 4);
    assert.equal(ov.cluster.runners.length, 1);
    assert.equal(ov.resources.length, 1);
    assert.equal(ov.logs.length, 1);

    // 3. Settings groups fetch live redacted values from owning domain
    const sgRes = await fetch(`${base}/api/settings/groups`);
    assert.equal(sgRes.status, 200);
    const sg = await sgRes.json();
    assert.equal(sg.groups.length, 1);
    assert.equal(sg.groups[0].domain_id, "provider_cnb");
    assert.equal(sg.groups[0].values.api_token, "");
    assert.equal(sg.groups[0].values.api_token_configured, true);

    // 4. Settings save passes straight through to provider_cnb.set_config
    const saveRes = await fetch(`${base}/api/settings/provider_cnb`, {
      method: "PUT",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ values: { soft_limit: 120 } }),
    });
    assert.equal(saveRes.status, 200);
    const setCall = fakeDomain.requests.find((r) => r.target === "provider_cnb.set_config");
    assert.ok(setCall);
    assert.equal(setCall.data.values.soft_limit, 120);
    assert.ok(setCall.data.operation_id.startsWith("web-cfg-"));

    // 5. Domain validation errors bubble straight back with 400
    const badSave = await fetch(`${base}/api/settings/provider_cnb`, {
      method: "PUT",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ values: { soft_limit: -5 } }),
    });
    assert.equal(badSave.status, 400);
    const badBody = await badSave.json();
    assert.equal(badBody.error.code, "invalid_request");

    // 6. Manual runner commands are gone; reconcile still uses the Cluster ingress.
    const requestCount = fakeDomain.requests.length;
    for (const [method, path] of [
      ["POST", "/api/cluster/runners"],
      ["POST", "/api/cluster/runners/enabled"],
      ["PATCH", "/api/cluster/runners/runner-cnb-01"],
      ["DELETE", "/api/cluster/runners/runner-cnb-01"],
    ]) {
      const removed = await fetch(`${base}${path}`, { method });
      assert.equal(removed.status, 404, `${method} ${path}`);
    }
    assert.equal(fakeDomain.requests.length, requestCount);
    const reconcile = await fetch(`${base}/api/cluster/reconcile`, {
      method: "POST", headers: { "Content-Type": "application/json" }, body: "{}",
    });
    assert.equal(reconcile.status, 200);
    assert.ok(fakeDomain.requests.some((r) => r.target === "cluster.reconcile"));

    // 7. SSE stream delivers connected + invalidate hints
    const controller = new AbortController();
    const sseRes = await fetch(`${base}/api/events`, { signal: controller.signal });
    assert.equal(sseRes.status, 200);
    const reader = sseRes.body.getReader();
    const first = new TextDecoder().decode((await reader.read()).value);
    assert.ok(first.includes("event: connected"));
    server.broadcastInvalidate({ source: "provider_cnb", reason: "StateChanged" });
    const second = new TextDecoder().decode((await reader.read()).value);
    assert.ok(second.includes("event: invalidate"));
    assert.ok(second.includes("provider_cnb"));
    controller.abort();
  } finally {
    await server.stop();
  }
});


test("Gitea webhook returns 202 only when Cluster accepts the wrapped request", async () => {
  const calls = [];
  const domain = {
    async request(target, messageType, _params, data) {
      calls.push({ target, messageType, data });
      const { event, signature } = data;
      if (signature !== "fixture-signature") {
        const error = new Error("Invalid signature");
        error.status = "execution_failed";
        error.data = { error: { code: "unauthorized", message: "Invalid signature" } };
        throw error;
      }
      const accepted = event === "workflow_job";
      return { status: "completed", data: { accepted, ignored: !accepted } };
    },
  };
  const server = new WebHttpServer(new KernelBridge(domain, new SettingsSchemaRegistry()),
    { host: "127.0.0.1", port: 0 });
  const { port } = await server.start();
  const raw = '{  "action": "queued" }';
  const post = (event, signature) => fetch(`http://127.0.0.1:${port}/api/webhooks/gitea`, {
    method: "POST",
    headers: { "x-gitea-event": event, "x-gitea-signature": signature, "x-gitea-delivery": "fixture-delivery" },
    body: raw,
  });
  try {
    const accepted = await post("workflow_job", "fixture-signature");
    assert.equal(accepted.status, 202);
    assert.equal((await accepted.json()).result.accepted, true);
    assert.deepEqual(calls[0], { target: "cluster.handle_gitea_webhook", messageType: "HandleGiteaWebhook",
      data: { event: "workflow_job", delivery_id: "fixture-delivery", signature: "fixture-signature", raw_body: raw } });
    assert.equal((await post("ping", "fixture-signature")).status, 200);
    assert.equal((await post("workflow_job", "not-a-valid-signature")).status, 401);
  } finally {
    await server.stop();
  }
});

test("Cloud Runner view includes only open one-shot allocations", () => {
  const c = { runner_id: "cloud-alloc-1", provider_id: "provider_cnb", spec_id: "linux", allocation_id: "alloc-1", session_phase: "executing" };
  const out = projectRunners([c, { ...c, allocation_id: "retired", session_phase: "closed" }], []);
  assert.deepEqual(out.map((x) => x.runner_id), ["cloud-alloc-1"]);
  assert.equal(out[0].matrix_state, "unknown");
});

test("A new one-shot Local runner is shown without a RunnerRecord and disappears when closed", () => {
  const a = { runner_id: "local-alloc-1", provider_id: "provider_local", spec_id: "windows-x64",
    allocation_id: "alloc-1", session_phase: "executing", gitea_runner_name: "rm-local-alloc-1" };
  const out = projectRunners([a], [{ provider_id: "provider_local", specs: [{ spec_id: "windows-x64", os: "windows" }] }]);
  assert.equal(out.length, 1);
  assert.equal(out[0].runner_id, "local-alloc-1");
  assert.equal(out[0].active_allocation_id, "alloc-1");
  assert.equal(out[0].os, "windows");
  assert.equal(out[0].matrix_state, "unknown");
  assert.deepEqual(projectRunners([{ ...a, session_phase: "closed" }], []), []);
});
