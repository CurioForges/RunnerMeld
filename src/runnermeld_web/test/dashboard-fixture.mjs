// Local dashboard preview. All owners, tasks, links and state changes are fictional.
import {WebHttpServer} from "../http_server.mjs";

const now = Date.now();
const ago = seconds => now - seconds * 1000;
const iso = seconds => new Date(ago(seconds)).toISOString();
const north = "provider_northstar";
const harbor = "provider_local";
const spec = (spec_id, os, arch, capacity, pool_id = null, enabled = true) =>
  ({spec_id,os,arch,capacity,pool_id,enabled,allocatable:enabled,allocatable_reason:enabled ? null : "spec_disabled"});
const slot = (provider_id, spec, index, matrix_state, runner_id) => ({
  provider_id, spec_id:spec.spec_id, os:spec.os, arch:spec.arch, pool_id:spec.pool_id, index, matrix_state,
  runner_id:runner_id || `${provider_id}:${spec.spec_id}:${index}`, slot_only:!runner_id,
  gitea_runner_name:runner_id || null,
  constrained_reason:matrix_state === "constrained" ? "共享并发已满" : null,
});
const provider = (provider_id, display_name, specs, pool, quota) => ({
  provider_id,display_name,specs,online:true,enabled:true,status:"ready",updated_at:iso(6),
  shared_pools:[pool],quota:{status:"authoritative",dimensions:[quota]},
});
const minuteQuota = (label, remaining, limit, occupied_percent) => ({
  label,unit:"minute",limit,remaining,reset_date:"2027-01-01",display:{occupied_percent},
});
const task = (allocation_id, phase, details = {}) => ({allocation_id,phase,...details});

const northLinux = spec("linux-standard","linux","x64",3,"northstar-hosted");
const northArm = spec("linux-arm64","linux","arm64",2,"northstar-hosted");
const northBurst = spec("linux-burst","linux","x64",1,"northstar-hosted");
const northWin = spec("windows-standard","windows","x64",2,"northstar-hosted");
const harborMac = spec("macos-builder","macos","arm64",2,"harbor-ci");
const harborLinux = spec("linux-arm64","linux","arm64",2,"harbor-ci");
const harborWin = spec("windows-lab","windows","x64",1,null,false);
const providers = [
  provider(north,"Northstar Cloud",[northLinux,northWin,northArm,northBurst],
    {pool_id:"northstar-hosted",name:"托管运行器",limit:2,occupied:2,active:1,reserved:1},minuteQuota("月度计算额度",1260,1800,30)),
  provider(harbor,"Harbor Local",[harborMac,harborLinux,harborWin],
    {pool_id:"harbor-ci",name:"构建运行器",limit:3,occupied:1,active:1,reserved:0},minuteQuota("月度构建额度",480,600,20)),
];
providers[0].quota.dimensions.push(minuteQuota("Windows 构建额度",210,300,30));
const slots = [slot(north,northLinux,1,"busy","northstar-07"),slot(north,northLinux,2,"constrained"),
  slot(north,northWin,1,"creating","northstar-09"),slot(north,northWin,2,"constrained"),
  slot(north,northArm,1,"constrained"),slot(north,northArm,2,"constrained"),slot(north,northBurst,1,"constrained"),
  slot(harbor,harborMac,1,"releasing","harbor-03"),slot(harbor,harborMac,2,"idle"),
  slot(harbor,harborLinux,1,"idle"),slot(harbor,harborLinux,2,"idle"),slot(harbor,harborWin,1,"offline")];
const runnerSpecLabels = [
  {provider_id:north,spec_id:"linux-standard",labels:["linux","linux-x64"]},
  {provider_id:north,spec_id:"linux-arm64",labels:["linux","linux-arm64","gpu"]},
  {provider_id:north,spec_id:"linux-burst",labels:["linux","linux-x64"]},
  {provider_id:north,spec_id:"windows-standard",labels:["windows","windows-x64"]},
  {provider_id:harbor,spec_id:"macos-builder",labels:["macos","macos-arm64","local"]},
  {provider_id:harbor,spec_id:"linux-arm64",labels:["linux","linux-arm64","local"]},
];
const active = [
  task("demo-create","creating",{provider_id:north,spec_id:northWin.spec_id,os:"windows",arch:"x64",allocation_started_at:iso(43)}),
  task("demo-run","busy",{name:"build / desktop-linux",job_id:71,url:"https://forge.example/preview/desktop/actions/runs/71",
    provider_id:north,runner_name:"northstar-07",spec_id:northLinux.spec_id,os:"linux",arch:"x64",
    allocation_started_at:iso(253),started_at_ms:ago(206)}),
  task("demo-reclaim","releasing",{name:"package / macOS ARM64",job_id:69,provider_id:harbor,runner_name:"harbor-03",os:"macos",arch:"arm64",
    allocation_started_at:iso(490),started_at_ms:ago(460),completed_at_ms:ago(16),duration_ms:444000,conclusion:"failure",history_order_ms:ago(16)}),
];
const released = task("demo-release","released",{name:"test / application",job_id:67,provider_id:harbor,os:"linux",arch:"arm64",
  url:"https://forge.example/preview/application/actions/runs/67",spec_id:harborLinux.spec_id,
  allocation_started_at:iso(890),started_at_ms:ago(860),completed_at_ms:ago(704),
  release_confirmed_at:iso(688),conclusion:"success",duration_ms:156000,compute_usage:{duration_ms:172000},history_order_ms:ago(704)});
const history = [active[2], released, task("demo-missing","released",{name:"docs / preview",provider_id:north,os:"linux",arch:"x64",
  url:"javascript:void(0)",conclusion:"cancelled",history_order_ms:ago(900)})];
const older = task("demo-older","releasing",{name:"lint / release manifest",conclusion:"skipped",
  url:"https://forge.example/preview/manifest/actions/runs/70",
  allocation_started_at:iso(1600),started_at_ms:ago(1300),completed_at_ms:ago(1300),history_order_ms:ago(1300)});
const nextPage = [released, older];

const initial = {
  kernel_connected:true,view_status:"complete",observed_at:iso(2),cluster_revision:1,providers,
  cluster:{online:true,gitea_url:"https://forge.example",gitea_setup:{webhook:"verified",registration:"configured"},
    active_task_counts:{creating:1,busy:1,releasing:1},active_tasks:active,matrix_slots:slots,runner_spec_labels:runnerSpecLabels},
};
let overview = structuredClone(initial);
let nextRevision = initial.cluster_revision;
let failedHistoryCursor;
let noHistory = false;
let deferClusterRefresh = false;
let historyRows = history;
let olderPage = nextPage;
const calls = {history:[],actions:[],refresh:0};
const settings = {
  domain_id:north,online:true,values:{api_token_configured:true,organization:"demo-organization"},
  schema:{group_title:"Northstar Cloud",group_description:"管理示例厂商的连接和规格。",sections:[{
    section_id:"connection",title:"连接",fields:[{key:"organization",label:"组织",widget:"text"},
      {key:"api_token",label:"访问令牌",widget:"secret"}]
  }]},
};

const bridge = {
  getOverview:() => overview,
  async resyncViews() {
    calls.refresh++;
    if (!deferClusterRefresh && overview.cluster.online) emitCluster();
  },
  async getHistory(cursor) {
    calls.history.push(cursor);
    if (failedHistoryCursor === cursor) {
      failedHistoryCursor = undefined;
      return {status:503,body:{error:{message:"Fixture history unavailable"}}};
    }
    const jobs = noHistory ? [] : cursor ? olderPage : historyRows;
    return {status:200,body:{result:{jobs,next_cursor:!noHistory && !cursor ? "demo+/=" : null}}};
  },
  getSettingsGroups:() => ({groups:[settings]}),
  async saveDomainSettings() { return {status:403,body:{error:{message:"Fixture permission denied"}}}; },
  async forwardCommand(target, message, body) {
    calls.actions.push({target,message,body});
    return {status:200,body:{result:{}}};
  },
};

class FixtureServer extends WebHttpServer {
  async _handle(req, res) {
    if (!req.url.startsWith("/fixture/")) return super._handle(req,res);
    const action = req.url.slice("/fixture/".length);
    if (req.method === "POST") {
      if (action === "reset") {
        overview = structuredClone(initial);
        noHistory = deferClusterRefresh = false;
        failedHistoryCursor = undefined;
        historyRows = history;
        olderPage = nextPage;
        emitCluster();
        this.broadcast("history_reload",{});
      } else if (action === "empty" || action === "partial") {
        noHistory = true;
        const online = action === "empty";
        overview = {kernel_connected:true,view_status:online ? "complete" : "incomplete",providers:[],cluster:{online}};
        if (online) {
          overview.cluster.active_task_counts = {creating:0,busy:0,releasing:0};
          emitCluster();
        } else emitDashboard();
      } else if (action === "capacity-change") {
        overview.providers[0].specs.find(spec => spec.spec_id === northLinux.spec_id).capacity = 32;
        delete overview.providers[0].specs.find(spec => spec.spec_id === northWin.spec_id).capacity;
        overview.providers[1].shared_pools = [];
        emitDashboard();
      } else if (action === "label-change") {
        overview.cluster.runner_spec_labels.find(spec => spec.provider_id === harbor && spec.spec_id === "linux-arm64").labels.push(
          "local-arm64-runner-label-for-workloads-with-long-specification-id", "<strong>literal</strong>");
        emitCluster();
      } else if (action === "repeat") emitDashboard();
      else if (action === "fail-history") failedHistoryCursor = null;
      else if (action === "fail-history-second") failedHistoryCursor = "demo+/=";
      else if (action === "disconnect") {
        deferClusterRefresh = true;
        for (const client of this.clients) client.end("retry: 2300\n\n");
      } else if (action === "provider-only") {
        overview.providers[0].updated_at = new Date().toISOString();
        emitDashboard();
      } else if (action === "fresh-cluster") {
        deferClusterRefresh = false;
        emitCluster();
      } else if (action === "release-older") {
        // The earlier history row changes with no push to the browser.
        olderPage = [released,{...older,phase:"released",release_confirmed_at:iso(1250)}];
      } else if (action === "advance") {
        const current = overview.cluster.active_tasks[1];
        const completedAt = Date.now() - 1000;
        const completed = {...current,phase:"releasing",completed_at_ms:completedAt,duration_ms:completedAt-current.started_at_ms,
          conclusion:"success",history_order_ms:completedAt};
        overview.cluster.active_tasks[1] = completed;
        overview.cluster.active_task_counts = {creating:1,busy:0,releasing:2};
        overview.cluster.matrix_slots.find(slot => slot.runner_id === current.runner_name).matrix_state = "releasing";
        emitCluster();
        const finished = {...completed,phase:"released",release_confirmed_at:new Date().toISOString()};
        historyRows = [finished,...historyRows];
        this.broadcast("history_task",finished);
      } else if (action === "release") {
        overview.cluster.active_tasks.splice(1,1);
        overview.cluster.active_task_counts.releasing--;
        emitCluster();
      }
    }
    res.writeHead(200,{"Content-Type":"application/json"});
    res.end(JSON.stringify(calls));
  }
}

const web = new FixtureServer(bridge,{port:Number(process.argv[2] ?? 0)});
const emitDashboard = () => web.broadcast("dashboard",overview);
function emitCluster() {
  overview.cluster_revision = ++nextRevision;
  overview.observed_at = new Date().toISOString();
  emitDashboard();
}
const {host,port} = await web.start();
console.log(`Dashboard fixture: http://${host}:${port}/`);
