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

test("dashboard paints first and automatically loads one recent-history page", async () => {
  const content = {innerHTML:""};
  const element = { className:"", textContent:"", innerHTML:"", classList:{toggle(){}} };
  const events = new Map();
  class EventSource { addEventListener(name, fn) { events.set(name, fn); } }
  const document = {
    querySelector(id) { return id === "#content" ? content : element; },
    querySelectorAll() { return []; },
    addEventListener() {},
  };
  const requests = [];
  let reply;
  const pending = new Promise(resolve => { reply = resolve; });
  const fetch = url => { requests.push(url); return pending; };
  const ctx = vm.createContext({document, EventSource, URL, AbortSignal, fetch,
    setTimeout(){},clearTimeout(){},setInterval(){}});
  const script = INDEX_HTML.split("<script>").at(-1).split("</script>")[0];
  vm.runInContext(script, ctx);
  events.get("dashboard")({data:JSON.stringify({kernel_connected:true,cluster:{online:false}})});
  assert.deepEqual(requests, []);
  const dashboard = {data:JSON.stringify({kernel_connected:true,view_status:"complete", providers:[],
    cluster:{online:true, matrix_slots:[{provider_id:"provider_local",os:"linux",arch:"x64",matrix_state:"busy"}],
      active_tasks:[{job_id:1,name:"<img onerror=alert(1)>",url:"javascript:alert(1)",phase:"busy",arch:"x64"}]}})};
  events.get("dashboard")(dashboard);
  events.get("dashboard")(dashboard);
  assert.match(content.innerHTML,/class="runner-matrix"/);
  assert.match(content.innerHTML,/&lt;img/);
  assert.doesNotMatch(content.innerHTML,/href="javascript/);
  assert.match(content.innerHTML,/正在加载任务/);
  assert.deepEqual(requests, ["/api/history"]);
  reply({ok:true,json:async()=>({jobs:[{allocation_id:"released",name:"Automatically loaded",phase:"released",resource_state:"released",conclusion:"success",runner_name:"Local",os:"linux",arch:"x64",duration_ms:1000,compute_usage:{duration_ms:2000}}],next_cursor:"page-20"})});
  await new Promise(resolve => setImmediate(resolve));
  assert.match(content.innerHTML,/Automatically loaded/);
  assert.match(content.innerHTML,/<div class="panel-head"><h3>任务<\/h3>/);
  assert.match(content.innerHTML,/id="task-feed-more"/);
  const historyMarkup = content.innerHTML.split('data-task-mode="history"')[1];
  assert.match(historyMarkup,/linux \/ x64/);
  assert.match(historyMarkup,/厂商计量/);
  assert.match(historyMarkup,/st-released" aria-current="step"/);
  assert.doesNotMatch(historyMarkup,/data-stage="upcoming"/);
  const ended = vm.runInContext('renderTask({allocation_id:"pending",conclusion:"success",phase:"releasing",resource_state:"recycling"}, true)',ctx);
  assert.match(ended,/st-releasing" aria-current="step"/);
  assert.match(ended,/st-released" data-stage="upcoming"/);
  const unconfirmed = vm.runInContext('renderTask({allocation_id:"unconfirmed",conclusion:"success"}, true)',ctx);
  assert.doesNotMatch(unconfirmed,/回收状态待确认|未知|resource-lifecycle/);
  assert.doesNotMatch(unconfirmed,/st-released/);
  events.get("history_task")({data:JSON.stringify({allocation_id:"released",name:"Updated via push"})});
  assert.match(content.innerHTML,/Updated via push/);
  events.get("dashboard")(dashboard);
  assert.deepEqual(requests, ["/api/history"]);
});

test("one task feed can append past 100 and deduplicates owner updates", async () => {
  const content = {innerHTML:""};
  const element = {className:"",textContent:"",innerHTML:"",classList:{toggle(){}}};
  const calls = [];
  const document = {
    querySelector(id) { return id === "#content" ? content : element; },
    querySelectorAll() { return []; },
    addEventListener() {},
  };
  class EventSource { addEventListener() {} }
  const fetch = async url => {
    const cursor = new URL(url, "http://localhost").searchParams.get("cursor");
    const offset = cursor ? Number(cursor.slice(5)) : 0;
    calls.push(offset);
    const first = offset === 20 ? 19 : offset; // One duplicate after the queue changed.
    const jobs = Array.from({length:20}, (_, index) => ({
      allocation_id:"job-" + (first + index), history_order_ms:1000 - first - index
    }));
    return {ok:true,json:async()=>({jobs,next_cursor:offset === 100 ? null : "page-" + (offset + 20)})};
  };
  const ctx = vm.createContext({document, EventSource, URL, AbortSignal, fetch,
    setTimeout(){},clearTimeout(){},setInterval(){}});
  vm.runInContext(INDEX_HTML.split("<script>").at(-1).split("</script>")[0], ctx);
  await vm.runInContext("loadHistory()", ctx);
  for (let n = 0; n < 5; n++) await vm.runInContext("loadHistory(historyNext)", ctx);
  assert.deepEqual(calls,[0,20,40,60,80,100]);
  assert.equal((content.innerHTML.match(/data-task-mode="history"/g)||[]).length,119);
  assert.doesNotMatch(content.innerHTML,/id="task-feed-more"/);
  vm.runInContext('showDashboard({cluster:{online:true,active_tasks:[{allocation_id:"job-0",name:"Still active"}]}})',ctx);
  assert.equal((content.innerHTML.match(/data-task-key="job-0"/g)||[]).length,1);
  assert.match(content.innerHTML,/Still active/);
});

test("reconnect is not complete until Cluster view arrives and a pending read settles", async () => {
  const element={innerHTML:"",classList:{toggle(){}}};
  const callbacks=new Map(),requests=[];
  let resolve;
  const inflight=new Promise(done=>{resolve=done});
  const document={querySelector:()=>element,querySelectorAll:()=>[],addEventListener(){}};
  const ctx=vm.createContext({
    document, EventSource:class {addEventListener(name, fn){callbacks.set(name,fn)}},
    URL, AbortSignal, fetch:async url=>{
      requests.push(url);
      if (requests.length===1) await inflight;
      return {ok:true,json:async()=>({jobs:[],next_cursor:null})};
    },setTimeout(){},clearTimeout(){},setInterval(){}
  });
  vm.runInContext(INDEX_HTML.split("<script>").at(-1).split("</script>")[0],ctx);
  const emit=online=>callbacks.get("dashboard")({data:JSON.stringify({cluster:{online}})});
  emit(true);
  callbacks.get("error")();
  emit(false);
  emit(true);
  assert.equal(requests.length,1);
  resolve();
  await new Promise(setImmediate);
  assert.deepEqual(requests,["/api/history","/api/history"]);
  callbacks.get("error")();
  emit(false);
  await new Promise(setImmediate);
  assert.equal(requests.length,2);
  emit(true);
  emit(true);
  await new Promise(setImmediate);
  assert.equal(requests.length,3);
  for (const [phase,mode,resource_state] of [["creating",false,null],["busy",false,null],
    ["releasing",true,"recycling"],["released",true,"released"]]) {
    const markup=vm.runInContext("renderTask(" + JSON.stringify({allocation_id:"same",phase,resource_state,
      name:"Task",runner_name:"rm-alloc-noisy",spec_id:"debian-docker",conclusion:mode?"success":null}) + "," + mode + ")",ctx);
    assert.match(markup,/class="resource-card task-card"/);
    assert.match(markup,/class="task-result"/);
    assert.match(markup,/class="task-facts"/);
    assert.match(markup,new RegExp("st-" + phase + '" aria-current="step"'));
    assert.doesNotMatch(markup,/rm-alloc-noisy/);
  }
});
