import assert from "node:assert/strict";
import test from "node:test";
import vm from "node:vm";
import { INDEX_HTML } from "../ui.mjs";
import { WebHttpServer } from "../http_server.mjs";
import { KernelBridge } from "../kernel_bridge.mjs";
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
        spec_id: "linux-x64", session_phase: "executing", resource_id: "res-01",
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
    async storageQuery({ domain: targetDomain, category, record_id, filter, limit }) {
      const table = storage[targetDomain];
      if (!table) return { records: [] };
      if (category) return { records: (table[category] || []).filter((row) =>
        !filter || Object.entries(filter).every(([k, v]) => row.data?.[k] === v)).slice(0, limit) };
      if (record_id?.startsWith("res:")) return { records: (table.resource || [])
        .filter((row) => "res:" + row.data.resource_id === record_id) };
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
      if (target === "cluster.get_resource_jobs") throw new Error("Overview must not fetch a second job snapshot");
      if (target === "cluster.get_runner_matrix") {
        assert.deepEqual(data.resources, [{provider_id:"provider_cnb", resource_id:"res-01", allocation_id:"alloc-01"}]);
        const runners = [{runner_id:"runner-cnb-01",matrix_state:"creating"}];
        const resource_jobs = [{provider_id:"provider_cnb",resource_id:"res-01",job_id:509,name:"smoke"}];
        return {status:"completed",data:{runners,matrix_slots:runners,resource_jobs}};
      }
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
    assert.ok(html.includes("st-constrained"), "matrix styles must be present");

    // 2. Stateless overview reads directly from authoritative tables
    const ovRes = await fetch(`${base}/api/overview`);
    assert.equal(ovRes.status, 200);
    const ov = await ovRes.json();
    assert.equal(ov.view_status, "complete");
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

test("long ledgers cannot hide active allocations; incomplete views render as unknown", async () => {
  const provider = "provider_local";
  const current = { allocation_id:"active", resource_id:"active-slot", session_phase:"executing",
    create_op_id:"create-active", provider_id:provider, spec_id:"windows-x64" };
  const resource = { resource_id:"active-slot", client_ref:"active", state:"ready", provider_id:provider,
    spec_id:"windows-x64", runner_contract:1,
    runner_runtime:{ phase:"running", operations:{ create:{ id:"create-active" } } } };
  const resources = Array.from({length: 501}, (_, i) => ({
    resource_id:"retired-" + i, spec_id:"windows-x64", state:"released", provider_id:provider
  })).concat(resource);
  const allocs = Array.from({length: 501}, (_, i) => ({
    allocation_id:"closed-" + i, session_phase:"closed"
  })).concat(current, {
    allocation_id:"await-cleanup", session_phase:"closed", cleanup_pending:true,
    provider_id:provider, resource_id:"retired-0"
  });
  let input = "long";
  const domain = {
    queryRuntime: async () => {
      if (input === "runtime") throw new Error("disconnected");
      return {domains:[{domain_id:provider,status:"active"},{domain_id:"cluster",status:"active"}]};
    },
    queryLogs: async () => ({ logs:[] }),
    async request(target) {
      assert.equal(target, "cluster.get_runner_matrix");
      if (input === "matrix-unavailable") throw new Error("Cluster matrix unavailable");
      const runners = input === "empty" ? [] : [{runner_id:"r",daemon_state:"running",matrix_state:"creating"}];
      return {data:{runners, matrix_slots:runners}};
    },
    async storageQuery({domain, category, record_id, filter, limit}) {
      let selected;
      if (record_id === "state") {
        selected = input === "missing-meta" ? [] : domain === "cluster" ?
          [{cluster_status:"ready"}] : [{status:"ready",enabled:true}];
      } else if (record_id === "current") selected = [{status:"unknown"}];
      else if (record_id?.startsWith("res:")) selected = resources.filter((r) => "res:"+r.resource_id === record_id);
      else if (category === "spec") selected = [{spec_id:"windows-x64",os:"windows",capacity:1}];
      else {
        if (input === "failure" && category === "resource" && filter?.state === "ready")
          throw new Error("storage unavailable");
        if (input === "truncated" && category === "allocation" && filter?.session_phase === "executing")
          return { items:[], count:0, has_more:true };
        if (input === "empty") selected = [];
        else if (category === "resource") selected = resources;
        else selected = allocs;
      }
      selected = selected.filter((row) => !filter ||
        Object.entries(filter).every(([key, value]) => row[key] === value)).slice(0, limit);
      return { items:selected.map((data) => ({data})), count:selected.length };
    }
  };
  const bridge = new KernelBridge(domain, new SettingsSchemaRegistry());
  let view = await bridge.getOverview();
  assert.equal(view.view_status, "complete");
  assert.equal(view.cluster.runners[0].daemon_state, "running");
  assert.equal(view.cluster.runners.length, 1);
  assert.equal(view.cluster.cleanup_obligations.length, 1);
  assert.equal(view.resources.length, 50);
  assert.equal(view.active_resource_count, 1);
  assert.equal(view.resources[0].resource_id, "active-slot");
  assert.equal(view.cluster.matrix_slots[0].matrix_state, "creating");
  input = "matrix-unavailable";
  view = await bridge.getOverview();
  assert.ok(view.unavailable_sources.includes("cluster.matrix"));
  assert.deepEqual(view.cluster.matrix_slots, []);

  input = "failure";
  view = await bridge.getOverview();
  assert.equal(view.view_status, "incomplete");
  assert.equal(view.active_resource_count, null);
  assert.ok(view.unavailable_sources.includes(provider + ".resources"));
  // Render the actual inline dashboard with a minimal DOM. Skip network/SSE startup.
  const script = INDEX_HTML.split("<script>")[1].split("</script>")[0].split("// Connect SSE")[0];
  const content = { innerHTML: "", addEventListener() {}, classList:{toggle(){}} };
  const document = { querySelector: () => content, addEventListener() {} };
  const ctx = vm.createContext({ document, stateFromTest:view });
  vm.runInContext(script + "\n;overview = stateFromTest; renderObserve();", ctx);
  assert.match(content.innerHTML, /data-view-status="incomplete"/);
  assert.match(content.innerHTML, /class="kpi-val">\?/);

  input = "truncated";
  assert.ok((await bridge.getOverview()).unavailable_sources.includes("cluster.allocations"));
  input = "missing-meta";
  view = await bridge.getOverview();
  assert.equal(view.cluster.cluster_status, "unknown");
  assert.equal(view.providers[0].status, "unknown");
  input = "runtime";
  view = await bridge.getOverview();
  assert.equal(view.kernel_connected, false);
  assert.equal(view.cluster.runtime_status, "unknown");
  input = "empty";
  view = await bridge.getOverview();
  assert.equal(view.view_status, "complete");
  assert.equal(view.active_resource_count, 0);
  assert.equal(view.cluster.runners.length, 0);
});

test("original matrix displays slots without adding them to Runner counts", async () => {
  const {INDEX_HTML} = await import("../ui.mjs");
  const vm = await import("node:vm");
  const specs = ["linux","windows","macos"].map(os => ({
    spec_id: os + "-x64", os, arch: "x64", enabled:true, allocatable:true,
  }));
  const provider = {provider_id:"azure", enabled:true, online:true, specs};
  const runners = [{runner_id:"r", provider_id:"azure", spec_id:"linux-x64", os:"linux", arch:"x64", matrix_state:"creating"}];
  const matrix_slots = [...runners, ...specs.slice(1).map(s => ({...s, provider_id:"azure",
    runner_id:s.spec_id, slot_only:true, matrix_state:"constrained"}))];
  const script = INDEX_HTML.split("<script>")[1].split("</script>")[0].split("// Connect SSE")[0];
  const content = {innerHTML:""};
  const document = {querySelector:()=>content, addEventListener(){}};
  vm.runInNewContext(script + "\n;overview = fixture; renderObserve();", {
    document, fixture:{providers:[provider],cluster:{online:true,runners,matrix_slots}},
  });
  assert.equal((content.innerHTML.match(/data-runner-detail=/g)||[]).length,3);
  assert.equal((content.innerHTML.match(/runner-tile st-constrained/g)||[]).length,2);
  assert.match(content.innerHTML,/runner-tile st-creating/);
  assert.doesNotMatch(content.innerHTML,/matrix-specs/);
  assert.match(content.innerHTML, /创建中/);
  runners[0].matrix_state = "releasing";
  vm.runInNewContext(script + "\n;overview = fixture; renderObserve();", {
    document, fixture:{providers:[provider],cluster:{online:true,runners,matrix_slots}},
  });
  assert.match(content.innerHTML, /runner-tile st-releasing/);
  assert.match(content.innerHTML, /回收中/);
});


test("resource cards show the confirmed task, link, runner, architecture and actual execution time", () => {
  const content = {innerHTML:""};
  const document = {querySelector:()=>content, addEventListener(){}};
  const script = INDEX_HTML.split("<script>")[1].split("</script>")[0].split("// Connect SSE")[0];
  const resource = {provider_id:"provider_cnb",resource_id:"res-01",spec_id:"linux-x64",state:"released",compute_usage:{duration_ms:109460}};
  const provider = {provider_id:"provider_cnb",display_name:"CNB",online:true,specs:[{spec_id:"linux-x64",os:"linux",arch:"x64"}]};
  const job = {provider_id:"provider_cnb",resource_id:"res-01",job_id:509,name:"<smoke>",runner_name:"Runner 380",
    status:"completed",duration_ms:11000,url:"https://forge.example/org/repo/actions/runs/295/jobs/509"};
  const fixture = {providers:[provider],cluster:{online:true,runners:[]},resources:[resource],resource_jobs:[job]};
  vm.runInNewContext(script + "\n;overview = fixture; renderObserve();", {document,fixture,URL});
  assert.match(content.innerHTML, /resource-card-title.*href="https:\/\/forge\.example\/org\/repo\/actions\/runs\/295\/jobs\/509"/);
  assert.match(content.innerHTML, /&lt;smoke&gt;/);
  assert.match(content.innerHTML, /Runner 380/);
  assert.match(content.innerHTML, /linux \/ X64/);
  assert.match(content.innerHTML, /11 秒/);
  assert.match(content.innerHTML, /1 分 49 秒/);
  assert.doesNotMatch(content.innerHTML, /data-resource-started=/);
  job.url = "javascript:alert(1)";
  vm.runInNewContext(script + "\n;overview = fixture; renderObserve();", {document,fixture,URL});
  assert.doesNotMatch(content.innerHTML, /javascript:alert/);
});

test("resource lifecycle uses the matching matrix allocation, and clocks yield to authoritative durations", () => {
  const content = {innerHTML:""};
  const liveNodes = [];
  const document = {querySelector:()=>content, querySelectorAll:()=>liveNodes, addEventListener(){}};
  const provider = {provider_id:"azure",online:true,specs:[{spec_id:"windows-x64",os:"windows",arch:"x64"}]};
  const resource = {provider_id:"azure",resource_id:"r1",client_ref:"a1",spec_id:"windows-x64",
    state:"creating",created_at:"2026-12-08T21:00:00Z"};
  const current = {provider_id:"azure",runner_id:"managed",active_allocation_id:"a1",spec_id:"windows-x64",
    os:"windows",arch:"x64",matrix_state:"creating"};
  const misleading = {...current, runner_id:"other", active_allocation_id:"a2", matrix_state:"busy"};
  const placeholder = {...current, runner_id:"slot", slot_only:true, matrix_state:"offline"};
  const fixture = {providers:[provider],cluster:{online:true,runners:[current,misleading],
    matrix_slots:[current,misleading,placeholder]},resources:[resource],resource_jobs:[]};
  const now = Date.parse(resource.created_at) + 8000;
  class BrowserDate extends Date { static now() { return now; } }
  const script = INDEX_HTML.split("<script>")[1].split("</script>")[0].split("// Connect SSE")[0];
  const ctx = vm.createContext({document,fixture,URL,Date:BrowserDate});
  vm.runInContext(script + "\n;overview = fixture;", ctx);
  const render = () => {
    vm.runInContext("renderObserve();", ctx);
    return content.innerHTML.match(/<article class="resource-card">[\s\S]*?<\/article>/)[0];
  };
  let card = render();
  assert.match(card, /st-creating" aria-current="step">创建中/);
  assert.match(card, /st-busy" data-stage="upcoming">执行中/);
  assert.match(card, /已用时<\/dt><dd data-resource-started="\d+">8 秒/);
  assert.match(card, /任务执行<\/dt><dd>—/);
  const clock = {dataset:{resourceStarted:String(now - 8000)},textContent:""};
  liveNodes.push(clock);
  vm.runInContext("updateResourceClocks(Date.now() + 2000)", ctx);
  assert.equal(clock.textContent, "10 秒");

  current.matrix_state = "busy";
  resource.state = "ready";
  const job = {provider_id:"azure",resource_id:"r1",job_id:510,name:"smoke",status:"in_progress",started_at_ms:now - 3000};
  fixture.resource_jobs.push(job);
  card = render();
  assert.match(card, /st-busy" aria-current="step">执行中/);
  assert.match(card, /任务执行<\/dt><dd data-resource-started="\d+">3 秒/);
  current.matrix_state = "releasing";
  job.status = "completed";
  job.duration_ms = 4000;
  card = render();
  assert.match(card, /st-releasing" aria-current="step">回收中/);
  assert.match(card, /st-busy" data-stage="past">执行中/);
  assert.match(card, /st-released" data-stage="upcoming">已释放/);
  assert.match(card, /任务执行<\/dt><dd>4 秒/);
  assert.equal((card.match(/data-resource-started/g) || []).length, 1);

  resource.state = "released";
  card = render();
  assert.match(card, /st-released" aria-current="step">已释放/);
  assert.doesNotMatch(card, /data-stage="upcoming"/);
  assert.doesNotMatch(card, /data-resource-started/);
  assert.match(card, /云占用<\/dt><dd>待确认/);
  resource.compute_usage = {duration_ms:102644};
  card = render();
  assert.match(card, /云占用<\/dt><dd>1 分 42 秒/);
  assert.match(card, /任务执行<\/dt><dd>4 秒/);
  assert.doesNotMatch(card, /data-resource-started/);

  resource.state = "ready";
  resource.client_ref = "not-owned";
  delete resource.compute_usage;
  assert.match(render(), /st-unknown" aria-current="step">未知/);
});

test("Gitea settings render only declared inputs and report setup on the overview", async () => {
  const registry = new SettingsSchemaRegistry();
  registry.register("cluster", {group_title:"Runner Cluster",sections:[{
    section_id:"gitea",title:"Gitea 接入配置",fields:[
      {key:"gitea_url",widget:"text",label:"Gitea 实例地址",required:true},
      {key:"webhook_callback_url",widget:"text",label:"任务通知地址"},
      {key:"admin_api_token",widget:"secret",label:"管理员令牌",required:true},
    ],
  }]});
  const fake = createFakeDomain();
  const getRuntime = fake.queryRuntime.bind(fake);
  fake.queryRuntime = async () => ({domains:(await getRuntime()).domains.filter((row) => row.domain_id === "cluster")});
  const getRequest = fake.request.bind(fake);
  fake.request = async (target, ...args) => {
    if (target === "cluster.get_config") return { data:{gitea_url:"https://gitea.example",
      webhook_callback_url:"https://runner.example/api/webhooks/gitea",admin_api_token:"",
      admin_api_token_configured:true,default_registration_token:"",webhook_secret_hint:"hidden",
      gitea_hook_status:"verified",allow_instance_token_lookup:true} };
    return getRequest(target, ...args);
  };
  const {groups} = await new KernelBridge(fake, registry).getSettingsGroups();
  assert.deepEqual(Object.keys(groups[0].values).sort(), [
    "admin_api_token", "admin_api_token_configured", "gitea_url", "webhook_callback_url"
  ]);
  const content = {innerHTML:"", addEventListener(){}};
  const document = {querySelector:()=>content, addEventListener(){}};
  const script = INDEX_HTML.split("<script>")[1].split("</script>")[0].split("// Connect SSE")[0];
  const ctx = vm.createContext({document,structuredClone,groups,URL});
  vm.runInContext(script + "\n;settingsData={groups};renderSettings();",ctx);
  assert.deepEqual(Array.from(content.innerHTML.matchAll(/data-field="([^"]+)"/g), m=>m[1]),
    ["gitea_url","webhook_callback_url","admin_api_token"]);
  assert.doesNotMatch(content.innerHTML,/任务通知状态|注册令牌状态|接入提示|hidden/);
  const payload = vm.runInContext("JSON.stringify(editableSettingsValues(groups[0].schema, {...groups[0].values, gitea_hook_status:'verified', webhook_secret:'never resend'}))",ctx);
  assert.deepEqual(Object.keys(JSON.parse(payload)).sort(), ["admin_api_token","gitea_url","webhook_callback_url"]);
  vm.runInContext("overview={cluster:{online:true,gitea_url:'https://gitea.example',gitea_setup:{registration:'configured',webhook:'verified',diagnostic:''}}}; renderObserve();",ctx);
  assert.match(content.innerHTML,/注册令牌：已配置 · 任务通知：已验证/);
});

test("quota cards use provider-declared dimensions and presentation for any provider ID", () => {
  const script = INDEX_HTML.split("<script>")[1].split("</script>")[0].split("// Connect SSE")[0];
  const p = {provider_id:"another_provider", shared_pools:[{pool_id:"unrelated",limit:9,spec_ids:["other"]},
    {pool_id:"mine",limit:1,active:0,spec_ids:["build-x64","build-arm64"]}], quota:{status:"authoritative",
    label:"测试免费额度",dimensions:[
      {name:"build_core_hours",label:"测试免费额度",unit:"core_hour",limit:160,remaining:125.4,
       spec_ids:["build-x64","build-arm64"],reset_date:"2027-01-01",
       display:{unit:"minute",limit:3200,remaining:2508,note:"双平台共享 · 按 3 核换算",occupied_percent:21.625}},
      {name:"credit",label:"点数额度",unit:"credit",limit:25,remaining:20}
    ]}};
  const ctx = vm.createContext({document:{querySelector:()=>({addEventListener(){}}),addEventListener(){}},p});
  const html = vm.runInContext(script + "\n;renderQuotaDimensions(p, []);", ctx);
  assert.match(html,/剩余 2,508 \/ 3,200 分钟/);
  assert.match(html,/双平台共享 · 按 3 核换算/);
  assert.match(html,/共享并发 0\/1/);
  assert.match(html,/build-arm64/);
  assert.match(html,/重置 2027-01-01/);
  assert.match(html,/剩余 20 \/ 25 点/);
  assert.doesNotMatch(html,/0\/9|160 核时/);
  p.quota.status = "unknown";
  p.quota.dimensions = [];
  assert.match(vm.runInContext("renderQuotaDimensions(p, [])",ctx),/测试免费额度.*暂未获取/);
});

test("quota card does not calculate a reset date or infer a balance", () => {
  const script = INDEX_HTML.split("<script>")[1].split("</script>")[0].split("// Connect SSE")[0];
  const p = {provider_id:"provider_azure_pipelines",quota:{dimensions:[
    {name:"azure_hosted_minutes", label:"每月免费托管额度", unit:"minute", limit:1800, remaining:null,
     reset_at:null, display:{note:"共享范围由厂商提供"}}
  ]}};
  const ctx = vm.createContext({document:{querySelector:()=>({addEventListener(){}}),addEventListener(){}},p});
  const html = vm.runInContext(script + "\n;renderQuotaDimensions(p, []);", ctx);
  assert.match(html,/每月免费托管额度.*暂未获取/);
  assert.match(html,/共享范围由厂商提供/);
  assert.match(html,/重置 —/);
  p.quota.dimensions[0].reset_at = "2027-01-03T11:00:00Z";
  assert.match(vm.runInContext("renderQuotaDimensions(p, [])",ctx),/>重置 2027-01-03</);
});

test("Overview selects the newest history before truncating and queries jobs only for visible cards", async () => {
  const resource = (provider_id, n, state = "released") => ({
    record_id: `res:${provider_id}-${n}`,
    data: { provider_id, resource_id: `${provider_id}-${n}`, client_ref: `alloc-${provider_id}-${n}`,
      state, updated_at: new Date(Date.UTC(2026, 0, 1) + n * 60_000).toISOString() },
  });
  const older = Array.from({ length: 55 }, (_, i) => resource("provider_azure", i + 1));
  const live = resource("provider_azure", 0, "ready");
  const latest = resource("provider_circleci", 56, "failed");
  const rows = { provider_azure: [live, ...older], provider_circleci: [latest] };
  let refs;
  let archiveReads = 0;
  let logReads = 0;
  const domain = {
    async queryRuntime() {
      return { domains: ["web", "cluster", ...Object.keys(rows)]
        .map((domain_id) => ({ domain_id, status: "active" })) };
    },
    async queryLogs() { logReads++; return { logs: [] }; },
    async storageQuery({ domain, category, record_id, filter, limit }) {
      if (record_id === "state") return { records: [{ record_id,
        data: domain === "cluster" ? { cluster_status: "ready" } : { status: "ready" } }] };
      if (category !== "resource") return { records: [] };
      if (["released", "failed", "stopped"].includes(filter.state)) archiveReads++;
      // Match the current kernel: storage returns creation-ascending rows.
      return { records: (rows[domain] || []).filter((row) => row.data.state === filter.state).slice(0, limit) };
    },
    async request(target, _messageType, _params, data) {
      assert.equal(target, "cluster.get_runner_matrix");
      refs = data.resources;
      return { data: { runners: [], matrix_slots: [], resource_jobs: [] } };
    },
  };
  const bridge = new KernelBridge(domain, new SettingsSchemaRegistry());
  const overview = await bridge.getOverview();
  assert.equal(overview.view_status, "complete");
  assert.equal(overview.active_resource_count, 1);
  assert.equal(overview.resources.length, 50);
  assert.deepEqual(overview.resources.slice(0, 3).map((r) => r.resource_id),
    ["provider_azure-0", "provider_circleci-56", "provider_azure-55"]);
  assert.equal(overview.resources.at(-1).resource_id, "provider_azure-8");
  assert.equal(refs.length, 30);
  assert.deepEqual(refs.map((r) => r.resource_id), overview.resources.slice(0, 30).map((r) => r.resource_id));
  assert.equal(archiveReads, 6);
  assert.equal(logReads, 1);
  const active = await bridge.getOverview({ includeArchive: false });
  assert.equal(active.view_status, "complete");
  assert.equal(active.active_resource_count, 1);
  assert.equal(active.resources[0].archived, false);
  assert.equal(overview.resources[1].archived, true);
  assert.deepEqual(active.resources.map((r) => r.resource_id), ["provider_azure-0"]);
  assert.deepEqual(refs.map((r) => r.resource_id), ["provider_azure-0"]);
  assert.equal(archiveReads, 6);
  assert.equal(logReads, 1);
});

test("offline domains preserve linked durable obligations without claiming live capacity", async () => {
  const domainId = "provider_local";
  const allocation = { allocation_id: "alloc-offline", provider_id: domainId, resource_id: "returned",
    spec_id: "linux-x64", session_phase: "closed", cleanup_pending: true };
  const resource = { resource_id: "returned", client_ref: allocation.allocation_id, spec_id: allocation.spec_id,
    state: "released", updated_at: "2026-12-11T10:53:31Z" };
  let mismatch = false;
  const domain = {
    async queryRuntime() {
      return { domains: [{domain_id: "cluster", status: "offline"}, {domain_id: domainId, status: "offline"}] };
    },
    async queryLogs() { return {logs: []}; },
    async request() { throw new Error("offline RPC must not run"); },
    async storageQuery(query) {
      if (query.domain === "cluster" && query.filter?.cleanup_pending)
        return {items: [{record_id: "alloc:alloc-offline", data: allocation}], count: 1};
      if (query.domain === domainId && query.record_id === "res:returned")
        return {items: [{record_id: "res:returned", data: mismatch ? {...resource, client_ref: "other"} : resource}], count: 1};
      return {items: [], count: 0};
    },
  };
  const bridge = new KernelBridge(domain, new SettingsSchemaRegistry());
  const view = await bridge.getOverview();
  assert.equal(view.cluster.online, false);
  assert.equal(view.cluster.cleanup_obligations.length, 1);
  assert.equal(view.cluster.matrix_slots.length, 0);
  assert.equal(view.active_resource_count, 0);
  assert.equal(view.resources[0].last_known, true);
  assert.equal(view.resources[0].cleanup_pending, true);
  assert.equal(view.resources[0].state, "released");
  mismatch = true;
  const wrong = await bridge.getOverview();
  assert.equal(wrong.cluster.cleanup_obligations.length, 1);
  assert.equal(wrong.resources.length, 0);
  assert.ok(wrong.unavailable_sources.includes(domainId + ".linked_resources"));
});
