
import assert from "node:assert/strict";
import { test } from "node:test";
import { WebHttpServer } from "../http_server.mjs";
import { KernelBridge } from "../kernel_bridge.mjs";
import { OwnerViews } from "../owner_views.mjs";
import { SettingsSchemaRegistry } from "../schema_registry.mjs";

const cluster = { domain_id:"cluster", online:true, runners:[], matrix_slots:[], active_tasks:[] };
const local = { provider_id:"provider_local", online:true, quota:{dimensions:[{remaining:17}]} };
const envelope = (view, revision = 1) => ({version:1, revision, view});

test("owner patches cannot claim another domain or roll backward", async () => {
  const events = [];
  const model = new OwnerViews({}, (kind, data) => events.push({kind,data}));
  assert.equal(model.accept("provider_other", envelope(local)), false);
  assert.equal(model.accept("provider_local", envelope(local, 5)), true);
  assert.equal(model.accept("provider_local", envelope({...local, online:false}, 4)), true);
  assert.equal(events.length, 1);
  assert.equal(model.snapshot().providers[0].online, true);
  assert.equal(model.acceptHistory("provider_local", {version:1,job:{allocation_id:"a"}}), false);
  assert.equal(model.acceptHistory("cluster", {version:1,job:{allocation_id:"a"}}), true);
  assert.equal(events.at(-1).kind, "history_task");
});

test("owner restart requests only missing snapshots; a regular push does not query Kernel", async () => {
  const calls = [];
  const model = new OwnerViews({async request(target) {
    calls.push(target); return {data:envelope(target.startsWith("cluster") ? cluster : local)};
  }}, () => {});
  await model.sync(async () => ({cluster:{active:true}, provider_local:{active:true}}));
  assert.equal(calls.length, 2);
  assert.equal(model.snapshot().view_status, "complete");
  model.accept("cluster", envelope(cluster, 9));
  assert.equal(calls.length, 2);
  await model.sync(async () => ({cluster:{active:true}, provider_local:{active:false}}));
  assert.equal(calls.length, 3);
  assert.equal(model.snapshot().providers.length, 0);
  assert.equal(model.accept("provider_local", envelope(local, 10)), false);
  await model.sync(async () => ({cluster:{active:true}, provider_local:{active:true}}));
  assert.equal(calls.length, 5);
});

test("Kernel recovery refreshes the authoritative Cluster revision even with the same owner roster", async () => {
  const calls = [];
  const model = new OwnerViews({async request(target) {
    calls.push(target);
    return {data:envelope(target.startsWith("cluster") ? cluster : local,calls.length)};
  }}, () => {});
  const owners = {cluster:{active:true},provider_local:{active:true}};
  await model.sync(async () => owners);
  assert.equal(model.snapshot().cluster_revision,1);
  await model.sync(async () => null);
  assert.equal(model.snapshot().kernel_connected,false);
  await model.sync(async () => owners);
  assert.deepEqual(calls,["cluster.get_web_view","provider_local.get_web_view","cluster.get_web_view"]);
  assert.equal(model.snapshot().cluster_revision,3);
});

test("SSR and overview are immediate; SSE delivers owner values, history is explicit", async () => {
  const calls = [];
  const domain = { async request(target, type, p, data) {
    calls.push({target,data}); return {data:{jobs:[{allocation_id:"a", duration_ms:123}], next_cursor:"next-page"}};
  }};
  let server;
  const view = new OwnerViews(domain, (event, data) => server.broadcast(event, data));
  const bridge = new KernelBridge(domain, new SettingsSchemaRegistry(), view);
  server = new WebHttpServer(bridge, {port:0});
  const {port} = await server.start();
  const root = "http://127.0.0.1:" + port;
  let reader;
  try {
    assert.match(await (await fetch(root)).text(), /<strong>RunnerMeld<\/strong>/);
    const initial = await (await fetch(root + "/api/overview")).json();
    assert.equal(initial.view_status, "incomplete");
    assert.equal(initial.cluster_revision, null);
    const sse = await fetch(root + "/api/events");
    reader = sse.body.getReader();
    assert.match(new TextDecoder().decode((await reader.read()).value), /event: dashboard/);
    view.accept("provider_local", envelope(local, 3));
    assert.match(new TextDecoder().decode((await reader.read()).value), /"remaining":17/);
    const runner_spec_labels = [{provider_id:"provider_local",spec_id:"local-linux",labels:["linux","linux-arm64","local"]}];
    view.accept("cluster", envelope({...cluster,runner_spec_labels},4));
    const frame = new TextDecoder().decode((await reader.read()).value);
    assert.match(frame, /event: dashboard/);
    assert.match(frame, /"cluster_revision":4/);
    assert.match(frame, /"labels":\["linux","linux-arm64","local"\]/);
    assert.deepEqual((await (await fetch(root + "/api/overview")).json()).cluster.runner_spec_labels, runner_spec_labels);
    view.accept("provider_local", envelope({...local, online:false},5));
    assert.match(new TextDecoder().decode((await reader.read()).value), /"cluster_revision":4/);
    assert.deepEqual(calls, []);
    view.acceptHistory("cluster", {version:1,job:{allocation_id:"a", resource_state:"released"}});
    assert.match(new TextDecoder().decode((await reader.read()).value), /event: history_task/);
    assert.equal(view.acceptHistory("cluster", {version:1,reload:true}), true);
    assert.match(new TextDecoder().decode((await reader.read()).value), /event: history_reload/);
    const response = await (await fetch(root + "/api/history?cursor=page%2B%2F%3D")).json();
    assert.equal(response.jobs[0].duration_ms, 123);
    assert.deepEqual(calls, [{target:"cluster.get_web_history",data:{cursor:"page+/=",limit:20}}]);
  } finally {
    await reader?.cancel();
    await server.stop();
  }
});

test("settings relay exposes only configured marker for a declared secret", async () => {
  const schema = new SettingsSchemaRegistry();
  schema.register("cluster",{group_title:"Cluster",sections:[{section_id:"configuration",title:"Settings",
    fields:[{key:"gitea_token",label:"Token",widget:"secret"}]}]});
  const domain = {async queryRuntime() { return {domains:[{domain_id:"cluster",status:"active"}]}; },
    async request() { return {data:{values:{gitea_token:"raw-credential",gitea_token_configured:true,gitea_token_hint:"credential tail"}}}; }};
  const result = await new KernelBridge(domain, schema).getSettingsGroups();
  assert.deepEqual(result.groups[0].values,{gitea_token_configured:true});
});
