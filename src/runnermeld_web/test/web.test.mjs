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

function dashboardRuntime(fetch) {
  const painted = {};
  const events = new Map();
  let click;
  class EventSource { addEventListener(name, fn) { events.set(name, fn); } }
  const elements = new Map();
  const document = {
    querySelector(id) {
      if (!elements.has(id)) elements.set(id, {contains:()=>false,classList:{toggle(){}},style:{}});
      return elements.get(id);
    },
    addEventListener(name, fn) { if (name === "click") click = fn; },
  };
  const ctx = vm.createContext({document, EventSource, URL, AbortController, AbortSignal, fetch,
    capture(data, history) { Object.assign(painted, {data, history}); },
    setTimeout(){},clearTimeout(){},setInterval(){}});
  const script = INDEX_HTML.split("<script>").at(-1).split("</script>")[0];
  vm.runInContext(script.replace("paintDashboard(overview, historyJobs);", "capture(overview, historyJobs);"), ctx);
  return {painted, events, document, ctx, click: id => click({target:{closest:()=>({id,dataset:{}})}})};
}

const dashboardEvent = (revision, cluster = {online:true}, kernel_connected = true) => ({
  data:JSON.stringify({kernel_connected,cluster,cluster_revision:revision}),
});

test("dashboard paints first and automatically loads one recent-history page", async () => {
  const requests = [];
  let reply;
  const pending = new Promise(resolve => { reply = resolve; });
  const {painted, events, ctx} = dashboardRuntime(url => { requests.push(url); return pending; });
  events.get("dashboard")({data:JSON.stringify({kernel_connected:true,cluster:{online:false}})});
  assert.deepEqual(requests, []);
  const dashboard = {data:JSON.stringify({kernel_connected:true,cluster_revision:1,view_status:"complete", providers:[],
    cluster:{online:true, matrix_slots:[{provider_id:"provider_local",os:"linux",arch:"x64",matrix_state:"busy"}],
      active_tasks:[{job_id:1,name:"<img onerror=alert(1)>",url:"javascript:alert(1)",phase:"busy",arch:"x64"}]}})};
  events.get("dashboard")(dashboard);
  events.get("dashboard")(dashboard);
  assert.equal(painted.data.cluster.matrix_slots[0].matrix_state, "busy");
  const card = vm.runInContext("renderTask(overview.cluster.active_tasks[0], false)", ctx);
  assert.match(card.title,/&lt;img/);
  assert.equal(card.link, null);
  assert.equal(vm.runInContext("Boolean(historyFlight)", ctx), true);
  assert.deepEqual(requests, ["/api/history"]);
  reply({ok:true,json:async()=>({jobs:[{allocation_id:"released",name:"Automatically loaded",phase:"released",resource_state:"released",conclusion:"success",runner_name:"Local",os:"linux",arch:"x64",duration_ms:1000,compute_usage:{duration_ms:2000}}],next_cursor:"page-20"})});
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(painted.history[0].name, "Automatically loaded");
  assert.equal(vm.runInContext("historyNext", ctx), "page-20");
  const historyCard = vm.runInContext("renderTask(historyJobs[0], true)", ctx);
  assert.match(historyCard.facts,/linux \/ x64/);
  assert.match(historyCard.facts,/厂商计量/);
  assert.match(historyCard.lifecycle,/st-released" aria-current="step"/);
  assert.doesNotMatch(historyCard.lifecycle,/data-stage="upcoming"/);
  const ended = vm.runInContext('renderTask({allocation_id:"pending",conclusion:"success",phase:"releasing",resource_state:"recycling"}, true).lifecycle',ctx);
  assert.match(ended,/st-releasing" aria-current="step"/);
  assert.match(ended,/st-released" data-stage="upcoming"/);
  const unconfirmed = vm.runInContext('renderTask({allocation_id:"unconfirmed",conclusion:"success"}, true).lifecycle',ctx);
  assert.equal(unconfirmed, "");
  events.get("history_task")({data:JSON.stringify({allocation_id:"released",name:"Updated via push"})});
  assert.equal(painted.history[0].name, "Updated via push");
  events.get("dashboard")(dashboard);
  assert.deepEqual(requests, ["/api/history"]);
});

test("history merges overlapping cursors and reconnect only replays previously loaded pages", async () => {
  const calls = [];
  let reconnected = false;
  const {ctx, events, painted} = dashboardRuntime(async url => {
    const cursor = new URL(url, "http://localhost").searchParams.get("cursor");
    const offset = cursor ? Number(cursor.slice(5)) : 0;
    calls.push(offset);
    const first = offset === 20 ? 19 : offset; // One duplicate after the queue changed.
    const jobs = Array.from({length:20}, (_, index) => ({
      allocation_id:"job-" + (first + index), history_order_ms:1000 - first - index,
      phase:reconnected && first + index === 37 ? "released" : "releasing"
    }));
    return {ok:true,json:async()=>({jobs,next_cursor:offset === 100 && !reconnected ? null : "page-" + (offset + 20)})};
  });
  events.get("dashboard")(dashboardEvent(1));
  await new Promise(setImmediate);
  for (let n = 0; n < 5; n++) await vm.runInContext("loadHistory(historyNext)", ctx);
  assert.deepEqual(calls,[0,20,40,60,80,100]);
  assert.equal(painted.history.length,119);
  assert.equal(vm.runInContext("moreHistoryAvailable()",ctx), false);
  events.get("error")();
  assert.equal(vm.runInContext("unconfirmedHistory.size", ctx), 119);
  events.get("dashboard")(dashboardEvent(1));
  assert.equal(calls.length,6);
  reconnected = true;
  events.get("dashboard")(dashboardEvent(2));
  await new Promise(setImmediate);
  assert.deepEqual(calls,[0,20,40,60,80,100,0,20,40,60,80,100]);
  assert.equal(painted.history.length,119);
  assert.equal(painted.history.find(job => job.allocation_id === "job-37").phase,"released");
  assert.equal(vm.runInContext("unconfirmedHistory.size", ctx), 0);
  assert.equal(vm.runInContext("historyNext",ctx), "page-120");
});

test("a pending read from before disconnect cannot publish a late page or its cursor", async () => {
  const requests=[];
  let resolve;
  const inflight=new Promise(done=>{resolve=done});
  const {ctx, events, painted}=dashboardRuntime(async (url, {signal}) => {
    requests.push({url,signal});
    if (requests.length===1) await inflight; // Simulate a transport that fulfills even after abort.
    const stale = requests.length === 1;
    return {ok:true,json:async()=>({jobs:[{allocation_id:stale ? "old" : "new", history_order_ms:1}],
      next_cursor:stale ? "obsolete" : null})};
  });
  events.get("dashboard")(dashboardEvent(1));
  events.get("error")();
  assert.equal(requests[0].signal.aborted,true);
  events.get("dashboard")(dashboardEvent(1));
  events.get("dashboard")(dashboardEvent(2));
  assert.equal(requests.length,1);
  resolve();
  await new Promise(setImmediate);
  assert.deepEqual(requests.map(request=>request.url),["/api/history","/api/history"]);
  assert.deepEqual(Array.from(painted.history,job=>job.allocation_id),["new"]);
  assert.equal(vm.runInContext("historyNext",ctx),null);
});

test("a shifted history window marks unseen rows and preserves pushes received during a read", async () => {
  const job = (allocation_id, history_order_ms) => ({allocation_id,history_order_ms,phase:"releasing"});
  const [a,b,c,d] = [job("a",4),job("b",3),job("c",2),job("d",1)];
  let shifted = false, finish;
  const calls = [];
  const {ctx, events, painted} = dashboardRuntime(async url => {
    const cursor = new URL(url,"http://localhost").searchParams.get("cursor");
    calls.push(cursor);
    if (shifted && cursor === "after-a") await new Promise(resolve => { finish = resolve; });
    const result = shifted
      ? cursor === null ? {jobs:[job("new",5),a],next_cursor:"after-a"}
        : cursor === "after-a" ? {jobs:[b,c],next_cursor:"after-c"} : {jobs:[d],next_cursor:null}
      : cursor === null ? {jobs:[a,b],next_cursor:"after-b"} : {jobs:[c,d],next_cursor:null};
    return {ok:true,json:async()=>result};
  });
  events.get("dashboard")(dashboardEvent(1));
  await new Promise(setImmediate);
  await vm.runInContext("loadHistory(historyNext)",ctx);
  shifted = true;
  events.get("error")();
  events.get("dashboard")(dashboardEvent(2));
  await new Promise(setImmediate);
  events.get("history_task")({data:JSON.stringify({...c,phase:"released"})});
  finish();
  await new Promise(setImmediate);
  assert.deepEqual(calls,[null,"after-b",null,"after-a"]);
  assert.equal(painted.history.find(row => row.allocation_id === "c").phase,"released");
  assert.equal(vm.runInContext("[...unconfirmedHistory].join()",ctx),"d");
  assert.equal(vm.runInContext("historyNext",ctx),"after-c");
  await vm.runInContext("loadHistory(historyNext)",ctx);
  assert.equal(vm.runInContext("unconfirmedHistory.size",ctx),0);
  assert.equal(painted.history.length,5);
});

test("only a newer Cluster stream revision resumes the frozen clock", async () => {
  const {ctx, events, document} = dashboardRuntime(async () => ({ok:true,json:async()=>({jobs:[],next_cursor:null})}));
  const clock = {dataset:{resourceStarted:"1000"},textContent:""};
  const bar = {children:Array.from({length:3},()=>({style:{}})), getAttribute(){},setAttribute(){}};
  ctx.bar = bar;
  document.querySelectorAll = selector => selector === "[data-resource-started]" ? [clock] : [bar];
  vm.runInContext("taskTimelines.set(bar, {boundaries:[1000,2000],released:false})",ctx);
  const tick = now => {
    vm.runInContext("updateResourceClocks(" + now + ")",ctx);
    return [clock.textContent,...bar.children.map(child=>child.style.flexBasis)];
  };
  events.get("dashboard")(dashboardEvent(1));
  const frozen = tick(5000);
  events.get("error")();
  assert.deepEqual(tick(7000),frozen);
  events.get("dashboard")(dashboardEvent(1));
  vm.runInContext("showDashboard({kernel_connected:true,cluster:{online:true},cluster_revision:2})",ctx);
  assert.deepEqual(tick(9000),frozen);
  events.get("dashboard")(dashboardEvent(2));
  const resumed = tick(10000);
  assert.notDeepEqual(resumed,frozen);
  events.get("dashboard")(dashboardEvent(2,{online:true},false));
  events.get("dashboard")(dashboardEvent(2));
  assert.deepEqual(tick(12000),resumed);
  events.get("dashboard")(dashboardEvent(3));
  assert.notDeepEqual(tick(13000),resumed);
  await new Promise(setImmediate);
});

test("history retry works without a next cursor and retries the failed page", async () => {
  const requests = [];
  const {ctx, click} = dashboardRuntime(async url => {
    requests.push(url);
    const ok = requests.length % 2 === 0;
    return {ok,status:ok ? 200 : 503,json:async()=>({jobs:[],next_cursor:"page+/="})};
  });
  await vm.runInContext("loadHistory()", ctx);
  await click("task-feed-more");
  await vm.runInContext("loadHistory(historyNext)", ctx);
  await click("task-feed-more");
  assert.deepEqual(requests,["/api/history","/api/history","/api/history?cursor=page%2B%2F%3D","/api/history?cursor=page%2B%2F%3D"]);
});

test("timestamps, task lifecycle, elapsed execution and provider usage are independent", () => {
  const {ctx} = dashboardRuntime(() => {});
  const creation = "2026-12-12T01:00:00.000Z";
  const start = Date.parse("2026-12-12T01:02:00Z");
  const task = {allocation_id:"same",name:"Task",runner_name:"rm-alloc-noisy",spec_id:"debian-docker",
    allocation_started_at:creation,history_order_ms:start+999999,url:"https://user:secret@jobs.invalid"};
  const card = (fields, history = false) => vm.runInContext("renderTask(" + JSON.stringify({...task,...fields}) + "," + history + ")",ctx);
  const waiting = card({phase:"creating"});
  assert.match(waiting.facts,/已等待/);
  assert.doesNotMatch(waiting.facts,/执行耗时|rm-alloc-noisy/);
  assert.equal(waiting.link, null);
  assert.match(waiting.times, new RegExp(creation.replaceAll(".","\\.")));
  assert.match(waiting.times, /<dt>开跑<\/dt><dd><\/dd>/);
  assert.doesNotMatch(card({phase:"busy"}).facts,/data-resource-started/);
  assert.match(card({phase:"busy",started_at_ms:start}).facts,new RegExp('执行耗时 <span data-resource-started="' + start));
  const released = card({phase:"released",conclusion:"failure",started_at_ms:start,completed_at_ms:start+8000,
    duration_ms:8000,compute_usage:{duration_ms:10000},release_confirmed_at:"2026-12-12T01:03:00Z"},true);
  assert.match(released.lifecycle,/st-released" aria-current="step"/);
  assert.match(released.result,/失败/);
  assert.match(released.facts,/执行耗时 8 秒.*厂商计量 10 秒/);
  assert.equal((released.times.match(/<time datetime=/g)||[]).length,4);
});

test("task time shares follow recorded stage boundaries and freeze at release", () => {
  const {ctx} = dashboardRuntime(() => {});
  const created = Date.parse("2026-12-12T01:00:00Z");
  const facts = {allocation_started_at:new Date(created).toISOString(), started_at_ms:created+2000,
    completed_at_ms:created+8000, release_confirmed_at:new Date(created+10000).toISOString(),
    duration_ms:999000, compute_usage:{duration_ms:888000}};
  const read = (task, now) => JSON.parse(vm.runInContext(
    "JSON.stringify(taskTimeShares(taskTimeline(" + JSON.stringify(task) + ")," + now + "))", ctx));
  assert.deepEqual(read({phase:"creating", allocation_started_at:facts.allocation_started_at}, created+1000),
    {durations:[1000], total:1000});
  assert.deepEqual(read({phase:"busy", allocation_started_at:facts.allocation_started_at, started_at_ms:facts.started_at_ms}, created+5000),
    {durations:[2000,3000], total:5000});
  const releasing = {...facts, phase:"releasing", release_confirmed_at:null};
  assert.deepEqual(read(releasing, created+9000), {durations:[2000,6000,1000], total:9000});
  assert.deepEqual(read(releasing, created+11000), {durations:[2000,6000,3000], total:11000});
  const released = {...facts, phase:"released"};
  assert.deepEqual(read(released, created+20000), {durations:[2000,6000,2000], total:10000});
  assert.deepEqual(read(released, created+50000), {durations:[2000,6000,2000], total:10000});
  assert.deepEqual(read({...released, started_at_ms:facts.completed_at_ms}, created+50000),
    {durations:[8000,0,2000], total:10000});
});

test("task time bars omit incomplete, contradictory and zero-length histories", () => {
  const {ctx} = dashboardRuntime(() => {});
  const created = Date.parse("2026-12-12T01:00:00Z");
  const facts = {phase:"released", allocation_started_at:new Date(created).toISOString(),
    started_at_ms:created+2000, completed_at_ms:created+8000, release_confirmed_at:new Date(created+10000).toISOString()};
  for (const task of [
    {...facts, started_at_ms:null, conclusion:"skipped"},
    {...facts, release_confirmed_at:null},
    {...facts, allocation_started_at:0},
    {...facts, release_confirmed_at:"unparseable"},
    {...facts, started_at_ms:created-1000},
    {...facts, completed_at_ms:created+11000},
    {...facts, phase:"busy", release_confirmed_at:null},
    {...facts, phase:"unknown"},
  ]) {
    assert.equal(vm.runInContext("taskTimeline(" + JSON.stringify(task) + ")",ctx), null);
  }
  const tied = {phase:"released", allocation_started_at:facts.allocation_started_at,
    started_at_ms:created, completed_at_ms:created, release_confirmed_at:facts.allocation_started_at};
  assert.equal(vm.runInContext("taskTimeShares(taskTimeline(" + JSON.stringify(tied) + ")," + created + ")",ctx), null);
  const future = {phase:"busy", allocation_started_at:facts.allocation_started_at, started_at_ms:facts.started_at_ms};
  assert.equal(vm.runInContext("taskTimeShares(taskTimeline(" + JSON.stringify(future) + ")," + created + ")",ctx), null);
});

test("task navigation remains separate from the plain title and rejects unsafe or missing URLs", () => {
  const {ctx} = dashboardRuntime(() => {});
  const card = url => vm.runInContext("renderTask(" + JSON.stringify({name:"Build <release>",url}) + ", false)",ctx);
  for (const url of ["http://forge.example/job/1", "https://forge.example/job/1"]) {
    const task = card(url);
    assert.equal(task.link, url);
    assert.equal(task.name, "Build <release>");
    assert.equal(task.title, "Build &lt;release&gt;");
  }
  for (const url of [undefined, "", "/jobs/1", "https://who:secret@forge.example/job/1", "javascript:void(0)", "data:text/html,job"]) {
    assert.equal(card(url).link, null);
  }
});

test("runner label groups use only exact Cluster provider and specification matches", () => {
  const {ctx} = dashboardRuntime(() => {});
  const providers = [
    {provider_id:"provider_local",specs:[{spec_id:"same",os:"linux"}]},
    {provider_id:"provider_cloud",specs:[{spec_id:"same",os:"linux"},{spec_id:"no-labels",os:"windows"}]},
  ];
  const slots = [{provider_id:"provider_cloud",spec_id:"retired",os:"macos"}];
  const labels = [
    {provider_id:"provider_cloud",spec_id:"same",labels:["linux","linux-x64"]},
    {provider_id:"provider_local",spec_id:"same",labels:["linux","linux-arm64","local"]},
    {provider_id:"provider_cloud",spec_id:"retired",labels:["recorded"]},
    {provider_id:"provider_other",spec_id:"no-labels",labels:["foreign"]},
  ];
  const displayed = vm.runInContext(`JSON.stringify(groupRunnerSpecs(${JSON.stringify(providers)},${JSON.stringify(slots)},${JSON.stringify(labels)})
    .map(([provider,{specs}]) => [provider,[...specs].map(([spec,entry]) => [spec,entry.labels])]))`, ctx);
  assert.deepEqual(JSON.parse(displayed), [
    ["provider_local",[["same",["linux","linux-arm64","local"]]]],
    ["provider_cloud",[["same",["linux","linux-x64"]],["no-labels",null],["retired",["recorded"]]]],
  ]);
});

test("workload metrics use owner counts even when active cards differ, and clear when disconnected", () => {
  const {document, ctx} = dashboardRuntime(() => {});
  const data = {kernel_connected:true,view_status:"complete",cluster:{online:true,active_tasks:[],
    active_task_counts:{creating:2,busy:0,releasing:1}}};
  vm.runInContext("renderMetrics(" + JSON.stringify(data) + ")",ctx);
  assert.equal(document.querySelector("#count-creating").textContent,"2");
  assert.equal(document.querySelector("#count-busy").textContent,"0");
  assert.equal(document.querySelector("#overview-notice").hidden,true);
  vm.runInContext("overviewStale = true; renderMetrics(" + JSON.stringify(data) + ")",ctx);
  assert.equal(document.querySelector("#count-busy").textContent,"—");
  assert.equal(document.querySelector("#overview-notice").hidden,false);
});
