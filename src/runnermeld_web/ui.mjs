/**
 * Single-page, sidebar-free CurioForge Web console + unified declarative settings widget renderer.
 *
 * Exported as an in-memory string so the `runnermeld_web` domain performs zero bare-path
 * filesystem reads and complies cleanly with Atelier Kernel's C4 static gate.
 */

export const INDEX_HTML = `<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>CurioForge · RunnerMeld</title>
<link rel="icon" href="data:image/svg+xml,%3Csvg%20xmlns%3D%22http%3A%2F%2Fwww.w3.org%2F2000%2Fsvg%22%20viewBox%3D%220%200%2064%2064%22%3E%3Crect%20width%3D%2264%22%20height%3D%2264%22%20rx%3D%2210%22%20fill%3D%22%23163b31%22%2F%3E%3Cpath%20d%3D%22M19%2045V19h26v6H26v6h15v6H26v8z%22%20fill%3D%22%23f4eddd%22%2F%3E%3C%2Fsvg%3E">
<style>
:root{
  color-scheme:light;
  --ink:#172536;
  --warm:#f3f5f7;
  --paper:#fff;
  --surface:#eef2f6;
  --border:#dce3eb;
  --muted:#556579;
  --gray:#758397;
  --orange:#1472c0;
  --green:#176447;
  --red:#a03d35;
  --mono:ui-monospace,Consolas,monospace;
  --sans:Inter,"Segoe UI","Microsoft YaHei UI","PingFang SC",system-ui,sans-serif;
}
*{box-sizing:border-box}
[hidden]{display:none!important}
body{margin:0;min-height:100vh;background:var(--warm);color:var(--ink);font:14px/1.5 var(--sans)}
button,input,select,textarea{font:inherit;color:inherit}
button{cursor:pointer}
:is(button,input,select,textarea,a):focus-visible{outline:2px solid var(--orange);outline-offset:3px}
button:disabled{cursor:not-allowed;opacity:.55}
.topbar{position:sticky;top:0;z-index:10;background:var(--paper);border-bottom:1px solid var(--border)}
.topbar-inner{max-width:1280px;min-height:64px;margin:auto;padding:0 32px;display:flex;align-items:center;justify-content:space-between;gap:12px}
.brand,.brand-title,.top-actions{display:flex;align-items:center;gap:10px;min-width:0}
.brand-mark{width:35px;height:35px;flex:none;display:grid;place-items:center;border-radius:9px;background:#e8eef5}
.brand-mark svg{width:31px;height:31px;display:block}
.brand-title strong{font-size:17px;font-weight:750;letter-spacing:-.55px}
.view-pill{font-size:12px;color:var(--muted);border-left:1px solid var(--border);padding-left:12px;margin-left:4px;white-space:nowrap}
.conn-pill{display:inline-flex;align-items:center;gap:6px;white-space:nowrap;font-size:12px;font-weight:600;color:var(--muted)}
.conn-pill.ok{color:var(--green)}
.conn-pill.warn{color:#805419}
.dot{display:inline-block;width:7px;height:7px;border-radius:50%;background:currentColor;flex:none}
.btn{display:inline-flex;align-items:center;justify-content:center;gap:6px;padding:7px 11px;border-radius:7px;border:1px solid var(--border);background:var(--paper);font-size:12px;font-weight:650;line-height:1.35;white-space:nowrap;transition:background-color .16s,border-color .16s}
.btn:hover{background:var(--surface);border-color:#abb8c8}
.btn.primary,.btn.active-toggle{background:var(--ink);color:#fff;border-color:var(--ink)}
.btn.primary:hover,.btn.active-toggle:hover{background:#2c4258}
.btn.sm{padding:5px 9px;font-size:11px}
.btn.danger{color:var(--red);border-color:#e7c7c4}
.btn.danger:hover{background:#f9ecea}
.ico{width:15px;height:15px;flex:none}
.content{max-width:1280px;margin:0 auto;padding:24px 32px 44px}
.page-head{display:flex;align-items:flex-end;justify-content:space-between;gap:16px;margin-bottom:18px;flex-wrap:wrap}
.eyebrow{font:700 10px var(--mono);letter-spacing:1.4px;color:#3b6488;margin-bottom:4px}
.page-head h1{margin:0 0 4px;font-size:26px;line-height:1.2;letter-spacing:-.6px}
.page-head p,.timestamp{margin:0;font-size:12px;color:var(--muted)}
.timestamp b{display:block;font-variant-numeric:tabular-nums;color:var(--ink);margin-top:2px}
.dashboard{display:grid;gap:24px;animation:dashboard-enter .27s ease-out both;overflow-anchor:none}
@keyframes dashboard-enter{from{opacity:.7;transform:translateY(5px)}to{opacity:1;transform:none}}
.analysis-card{position:relative;isolation:isolate;display:grid;grid-template-columns:minmax(235px,1fr) minmax(0,2fr);gap:18px 32px;padding:25px 28px 0;border-radius:14px;color:#f1f7ff;background:radial-gradient(ellipse at 90% -70%,#2f6597,transparent 75%),#142438;overflow:hidden}
.analysis-card::before{content:"";position:absolute;inset:0;z-index:-1;background:linear-gradient(90deg,#142438 3%,transparent 95%),repeating-linear-gradient(90deg,transparent 0 39px,#bbdfff10 39px 40px);pointer-events:none}
.analysis-main h1{margin:0 0 9px;font-size:30px;line-height:1.22;letter-spacing:-.85px}
.analysis-meta{display:grid;gap:3px;color:#bed0e4;font-size:12px}
.analysis-meta time{font-variant-numeric:tabular-nums;color:#e3edf8}
.analysis-notice{display:flex;align-items:center;gap:6px;color:#ffdc9f}
.analysis-data h2{margin:0 0 8px;font-size:13px;color:#dce8f7;font-weight:650}
.analysis-metrics{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));margin:0;border:1px solid #b2d3f238;border-radius:9px;background:#0818294f}
.metric{--phase:#8dc9ff;min-width:0;padding:10px 14px 11px}
.metric+.metric{border-left:1px solid #b2d3f238}
.metric.busy,.metric-segment.busy{--phase:#6de0b5}
.metric.releasing,.metric-segment.releasing{--phase:#d0baff}
.metric dt{display:flex;align-items:center;gap:6px;color:#d5e2f1;font-size:12px;white-space:nowrap}
.metric .dot,.metric-segment{background:var(--phase,#8dc9ff)}
.metric dd{margin:4px 0 0;font:700 clamp(26px,3vw,38px)/1.05 var(--mono);letter-spacing:-.06em}
.metric-band{display:flex;height:5px;border-radius:20px;background:#bbdfff24;overflow:hidden;margin-top:9px}
.metric-segment{flex:0 0 0;transition:flex-basis .32s cubic-bezier(.2,.7,.3,1)}
.analysis-source{grid-column:1/-1;display:flex;align-items:center;flex-wrap:wrap;align-content:center;gap:3px 12px;min-height:40px;padding:8px 0;border-top:1px solid #bbdfff30;color:#cbdaeb;font-size:11px;min-width:0;overflow-wrap:anywhere}
.analysis-source b{color:#f1f7ff;font-size:12px}
.sec-head{display:flex;align-items:center;justify-content:space-between;gap:8px;margin:0 0 9px;flex-wrap:wrap}
.sec-head h2{margin:0;font-size:19px;font-weight:750;letter-spacing:-.2px}
.sec-meta{font-size:11px;color:var(--muted)}
.providers-grid,.resource-card-list{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:10px}
.resource-card-list{align-items:start}
.provider-card,.resource-card,.panel,.card,.dashboard-empty{border:1px solid var(--border);border-radius:10px;background:var(--paper);min-width:0}
.provider-card{position:relative;display:flex;flex-direction:column}
.dashboard-empty,.empty{padding:18px 14px;text-align:center;color:var(--muted);font-size:12px}
.provider-head{padding:12px 13px;display:flex;justify-content:space-between;align-items:flex-start;gap:8px;flex-wrap:wrap}
.provider-title{min-width:0}
.provider-head h3{margin:0;font-size:15px;line-height:1.3;overflow-wrap:anywhere}
.provider-meta{display:flex;align-items:center;flex-wrap:wrap;gap:3px 9px;margin-top:3px}
.provider-meta time,.provider-reason{color:var(--muted);font-size:11px}
.provider-reason{margin-top:4px;overflow-wrap:anywhere}
.provider-actions{display:flex;gap:5px}
.badge{display:inline-flex;align-items:center;gap:5px;font:650 11px var(--sans);white-space:nowrap;color:var(--muted)}
.badge.good{color:var(--green)}
.badge.warn{color:var(--red)}
.badge .dot{width:6px;height:6px}
.provider-usage{display:grid;gap:6px;padding:0 12px 9px}
.provider-usage:empty{display:none}
.quota-block,.pool-row{padding:7px 9px;background:#f4f7fa;border:1px solid #e4eaf1;border-radius:7px}
.quota-row+.quota-row{margin-top:7px}
.quota-hdr,.quota-foot{display:flex;justify-content:space-between;align-items:baseline;gap:2px 8px;flex-wrap:wrap;color:var(--muted);font-size:11px;overflow-wrap:anywhere}
.quota-hdr strong{color:var(--ink);font-variant-numeric:tabular-nums}
.quota-foot{font-size:10px}
.quota-scope{color:var(--muted);font-size:10px;overflow-wrap:anywhere}
.bar{height:4px;background:#dde6ef;border-radius:10px;overflow:hidden;margin:5px 0 3px}
.bar-fill{height:100%;background:#468ac4}
.bar-fill.low{background:#a87320}
.pool-row{display:grid;gap:2px}
.pool-note{margin:0;color:var(--muted);font-size:11px;white-space:nowrap}
.provider-card:has(.pool-note) .provider-usage{padding-bottom:0}
.provider-foot{display:flex;align-items:center;gap:6px;margin-top:auto;padding:6px 12px 9px}
.provider-foot:empty{display:none}
.provider-foot:not(:has(.pool-note)){position:absolute;inset:auto 12px 1px;height:8px;padding:0}
.provider-capacity{container-type:inline-size;width:min(calc(var(--capacity-columns) * 11px),53%);margin-left:auto}
.capacity-groups{--pitch:min(11px,calc(100cqi / var(--capacity-columns)));display:flex;align-items:center;justify-content:flex-end;gap:calc(var(--pitch) * .5)}
.capacity-group{display:flex;align-items:center;gap:calc(var(--pitch) * .28)}
.capacity-square{width:calc(var(--pitch) * .72);aspect-ratio:1;flex:none;border-radius:min(2px,calc(var(--pitch) * .18));background:var(--capacity-color)}
.runner-list{border:1px solid var(--border);border-radius:10px;background:var(--paper);min-width:0}
.runner-group+.runner-group{border-top:1px solid var(--border)}
.runner-group-title{margin:0;padding:8px 12px;background:var(--surface);font-size:12px;overflow-wrap:anywhere}
.runner-group:first-child .runner-group-title{border-radius:9px 9px 0 0}
.spec-row{display:grid;grid-template-columns:minmax(0,1fr) minmax(0,2fr) minmax(72px,auto);align-items:center;gap:5px 8px;padding:8px 12px;border-top:1px solid #edf0f4}
.spec-meta{font-size:11px;color:var(--muted);overflow-wrap:anywhere}
.spec-meta b{display:block;color:var(--ink);font:650 11px/1.35 var(--mono)}
.spec-meta small{display:block;font-size:10px}
.spec-labels{display:flex;flex-wrap:wrap;gap:3px 4px;margin:4px 0 0;padding:0;list-style:none}
.spec-labels li{min-width:0;max-width:100%;padding:1px 4px;border:1px solid var(--border);border-radius:4px;background:var(--surface);color:var(--ink);font:10px/1.35 var(--mono);overflow-wrap:anywhere}
.spec-state{color:var(--muted);font-size:10px;text-align:right;max-width:105px;overflow-wrap:anywhere}
.runner-matrix{display:flex;flex-wrap:wrap;gap:4px;min-width:0}
.runner-tile{display:inline-flex;align-items:center;gap:4px;padding:3px 5px;border-radius:5px;border:1px solid var(--border);font-size:10px;font-weight:650;line-height:1.4;transition:background-color .25s,border-color .25s,color .25s}
.tile-idx{font:600 9px var(--mono);opacity:.88;white-space:nowrap}
.tile-runner{overflow:hidden;max-width:13ch;text-overflow:ellipsis;white-space:nowrap;font-weight:500}
.st-idle{background:#e7f5ee;border-color:#aad7c3;color:#185f43}
.st-busy{background:#dff5ec;border-color:#99ccb7;color:#145e48}
.st-creating{background:#e6f1fd;border-color:#a7c8eb;color:#20558b}
.st-releasing{background:#f0eafb;border-color:#d8c4ed;color:#634190}
.st-constrained{background:#fff2dc;border-color:#ebcf9e;color:#7b4d0a}
.st-offline,.st-unknown{background:#edf0f3;border-color:#d4dbe3;color:#516073}
.st-released{background:#e8edf3;color:#41536a}
.panel{overflow:hidden}
.panel-head{display:flex;align-items:center;justify-content:space-between;gap:10px;padding:12px 16px;border-bottom:1px solid var(--border);flex-wrap:wrap}
.panel-head h3{margin:0;font-size:13px}
.task-card{border:0}
.task-card-body{position:relative;display:grid;align-content:start;gap:6px;padding:9px 11px;border:1px solid var(--border);border-radius:inherit;min-width:0}
a.task-card-body{color:inherit;text-decoration:none}
a.task-card-body:is(:hover,:focus-visible){background:#f7faff;border-color:#aebfd2}
.resource-card-head,.task-facts,.task-result{display:flex;align-items:baseline;gap:6px 10px;min-width:0}
.resource-card-head{justify-content:space-between}
.resource-card-title{min-width:0;font-size:13px;font-weight:720;line-height:1.25;overflow-wrap:anywhere}
.task-card-meta{display:flex;flex:none;align-items:center;gap:7px}
.task-history-unconfirmed{color:var(--muted);font-size:10px;white-space:nowrap}
.task-link-indicator{display:flex;color:#476783}
.task-link-indicator .ico{width:14px;height:14px}
.task-card-body:not([href]) .task-link-indicator{display:none}
.task-facts{flex-wrap:wrap;color:var(--muted);font-size:11px;overflow-wrap:anywhere}
.task-duration{white-space:nowrap;font-variant-numeric:tabular-nums}
.task-card dl{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:4px 8px;margin:0;padding-top:5px;border-top:1px solid #edf0f4}
.task-card dt{color:var(--muted);font-size:10px}
.task-card dd{margin:0;font-size:11px;font-variant-numeric:tabular-nums;overflow-wrap:anywhere}
.task-card dd:has(time){color:#30485f}
.task-timeline{position:absolute;inset:auto 0 0;display:flex;height:4px;border-radius:0 0 9px 9px;overflow:hidden}
.task-time-segment{flex:0 0 0;transition:flex-basis .24s ease-out}
.task-time-segment.st-creating{background:#d97706}
.task-time-segment.st-busy{background:#1d4ed8}
.task-time-segment.st-releasing{background:#be185d}
.task-timeline-end{position:absolute;inset:0 0 0 auto;width:4px;border-left:1px solid var(--paper);background:#111827}
.task-timeline:not([data-released]) .task-timeline-end{display:none}
.resource-lifecycle{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));width:min(100%,340px);overflow:hidden;border-radius:999px;border:1px solid var(--border);background:var(--warm)}
.resource-phase{display:grid;place-items:center;padding:1px 2px;font-size:10px;line-height:15px;white-space:nowrap;font-weight:650}
.resource-phase+.resource-phase{border-left:1px solid var(--paper)}
.resource-phase[data-stage="upcoming"]{background:#f1f3f6;color:#5f6d7e}
.resource-phase[data-stage="past"]{opacity:.76}
.resource-phase[aria-current]{box-shadow:inset 0 -2px 0 currentColor}
.resource-phase[aria-current]:is(.st-creating,.st-busy,.st-releasing){animation:resource-phase-pulse 2.8s ease-in-out 3}
.resource-phase[aria-current].st-released{animation:resource-phase-pulse .5s ease-out}
@keyframes resource-phase-pulse{50%{background-color:color-mix(in srgb,currentColor 23%,white)}}
.task-feed-status{display:flex;align-items:center;justify-content:center;gap:8px;margin-top:7px;color:var(--muted);font-size:12px}
.task-feed-status button[aria-disabled="true"]{cursor:progress}
.input,select,textarea{background:var(--paper);border:1px solid var(--border);border-radius:5px;padding:7px 10px;font-size:12px;min-width:0}
.input:focus,select:focus,textarea:focus{border-color:var(--ink)}


/* Settings View (grouped by domain, unified standard widgets) */
.settings-shell{display:grid;grid-template-columns:240px minmax(0,1fr);gap:14px;align-items:start}
.group-nav{display:grid;gap:4px;padding:8px}
.group-btn{
  width:100%;text-align:left;border:1px solid transparent;border-radius:4px;
  background:none;padding:10px 11px;display:flex;align-items:center;justify-content:space-between;gap:8px;
}
.group-btn:hover{background:var(--surface)}
.group-btn.selected{background:var(--surface);border-color:var(--border);box-shadow:inset 3px 0 var(--orange)}
.group-btn strong{display:block;font-size:13px}
.group-btn small{display:block;font:10px var(--mono);color:var(--muted);margin-top:2px}

.settings-head{padding:16px 20px;border-bottom:1px solid var(--border);display:flex;align-items:center;justify-content:space-between;gap:12px;flex-wrap:wrap}
.settings-head h2{margin:0;font-size:18px}
.settings-head p{margin:3px 0 0;font-size:12px;color:var(--muted)}
.form-section{padding:16px 20px;border-bottom:1px solid var(--border)}
.form-section h3{margin:0 0 4px;font-size:13px}
.form-section .sec-desc{margin:0 0 14px;font-size:11px;color:var(--muted)}
.field-grid{display:grid;gap:14px}
.field{display:flex;flex-direction:column;gap:5px}
.field-label{display:flex;align-items:center;justify-content:space-between;gap:8px;font-size:12px;font-weight:600}
.field-label .req{color:var(--orange);margin-left:3px}
.field-help{font-size:11px;color:var(--muted)}
.num-wrap{display:flex;align-items:stretch}
.num-wrap input{flex:1;border-top-right-radius:0;border-bottom-right-radius:0}
.num-unit{
  display:inline-flex;align-items:center;padding:0 10px;
  background:var(--surface);border:1px solid var(--border);border-left:0;
  border-radius:0 4px 4px 0;font:600 11px var(--mono);color:var(--muted);
}
.secret-wrap{display:flex;align-items:center;gap:8px}
.secret-wrap input{flex:1;font-family:var(--mono)}
.secret-tag{font:600 10px var(--mono);padding:3px 7px;border-radius:3px;background:#F7ECE4;color:#8E4A2D;border:1px solid #DFBCAB;white-space:nowrap}

.switch-row{display:flex;align-items:center;justify-content:space-between;gap:16px;padding:6px 0}
.switch{appearance:none;width:40px;height:22px;border-radius:11px;background:#B7B9B6;border:0;position:relative;cursor:pointer;flex:none;transition:background .15s}
.switch:checked{background:var(--green)}
.switch::before{content:"";width:16px;height:16px;border-radius:50%;background:#fff;position:absolute;top:3px;left:3px;transition:left .15s}
.switch:checked::before{left:21px}

.kv-list{display:grid;gap:8px}
.kv-row{
  display:grid;gap:8px;align-items:end;padding:10px;
  border:1px solid var(--border);border-radius:4px;background:var(--warm);
}
.form-footer{padding:14px 20px;display:flex;align-items:center;justify-content:space-between;gap:12px;flex-wrap:wrap;background:#F8F5EE}
.form-msg{font-size:12px;color:var(--muted)}
.form-msg.err{color:var(--red);font-weight:600}
.form-msg.ok{color:var(--green);font-weight:600}

.footer{
  margin-top:28px;padding-top:14px;border-top:1px solid var(--border);
  display:flex;justify-content:space-between;gap:12px;flex-wrap:wrap;
  font:10px var(--mono);color:var(--muted);
}
.toast{
  position:fixed;right:24px;bottom:20px;z-index:30;max-width:calc(100vw - 48px);
  background:var(--ink);color:var(--warm);padding:10px 14px;border-radius:4px;
  font-size:12px;box-shadow:0 6px 24px rgba(0,0,0,.18);
}
.toast:empty{display:none}

dialog{
  border:1px solid var(--border);border-radius:6px;background:var(--paper);color:var(--ink);
  width:min(520px,calc(100% - 28px));padding:0;box-shadow:0 16px 48px rgba(32,35,41,.22);
}
dialog::backdrop{background:rgba(32,35,41,.42)}
.dlg-close{border:0;background:none;font-size:20px;line-height:1;padding:2px 6px}


.visually-hidden{position:absolute;width:1px;height:1px;padding:0;margin:-1px;overflow:hidden;clip-path:inset(50%);white-space:nowrap;border:0}
.provider-head,.resource-card-head{min-width:0}
.task-result{flex:none}
.task-facts:empty,.task-lifecycle:empty{display:none}
@media(max-width:950px){
  .settings-shell{grid-template-columns:1fr}
  .group-nav{display:flex;overflow-x:auto}
  .group-btn{flex:none;width:auto;min-width:160px}
}
@media(max-width:790px){
  .providers-grid,.resource-card-list{grid-template-columns:minmax(0,1fr)}
  .analysis-card{grid-template-columns:minmax(0,1fr);gap:13px;padding:18px 16px 0}
  .analysis-main h1{font-size:25px;margin-bottom:5px}
  .topbar-inner,.content{padding-inline:16px}
}
@media(max-width:520px){
  .topbar-inner{gap:6px;min-height:55px;padding-inline:12px}
  .brand{gap:6px}
  .brand-mark{width:29px;height:29px}
  .brand-mark svg{width:26px;height:26px}
  .brand-title strong{font-size:15px}
  .conn-pill{font-size:10px;gap:4px}
  .top-actions{gap:5px}
  .top-actions .btn{padding:6px;min-height:33px}
  .top-actions .btn .ico{width:13px;height:13px}
  .top-actions #btn-overview-refresh span{position:absolute;width:1px;height:1px;overflow:hidden;clip-path:inset(50%)}
  .content{padding:12px 12px 26px}
  .view-pill{display:none}
  .dashboard{gap:18px}
  .metric{padding:8px}
  .metric dt{font-size:11px}
  .metric dd{font-size:28px}
  .provider-actions .btn{min-height:32px}
  .spec-row{grid-template-columns:minmax(0,1fr) auto}
  .spec-state{grid-column:2;grid-row:1}
  .runner-matrix{grid-column:1/-1}
  .runner-matrix:empty{display:none}
  .task-card dl{grid-template-columns:repeat(2,minmax(0,1fr))}
}
@media(prefers-reduced-motion:reduce){
  .dashboard,.resource-phase[aria-current]{animation:none!important}
  .metric-segment,.runner-tile,.task-time-segment,.btn,.switch,.switch::before{transition:none}
}
</style>
</head>
<body>
<header class="topbar"><div class="topbar-inner">
  <div class="brand">
    <span class="brand-mark">
      <svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 200 200" role="img" aria-label="CurioForge 图形标">
        <g fill="#202329">
          <path d="M30 32 H76 V46 H46 V76 H30 Z"/>
          <path d="M92 32 H138 V46 H108 V76 H92 Z"/>
          <path d="M30 92 H46 V122 H76 V136 H30 Z"/>
          <path d="M92 122 H108 V92 H138 V106 H122 V136 H92 Z"/>
          <path d="M138 46 H152 V76 H168 V92 H138 Z"/>
        </g>
        <path d="M92 32 H138 V46 H108 V76 H92 Z" fill="#FF7547"/>
        <path d="M138 92 H152 V122 H168 V136 H138 Z" fill="#89919D"/>
      </svg>
    </span>
    <div class="brand-title">
      <strong>RunnerMeld</strong>
      <span class="view-pill" id="view-pill">算力总览</span>
    </div>
  </div>
  <div class="top-actions">
    <span class="conn-pill" id="conn-pill"><span class="dot"></span>连接中</span>
    <button class="btn" id="btn-overview-refresh" type="button"></button>
    <button class="btn" id="btn-settings" type="button"></button>
  </div>
</div></header>

<main id="content" class="content"></main>
<dialog id="modal"></dialog>
<div id="toast" class="toast" role="status" aria-live="polite"></div>

<script>
const $ = (s) => document.querySelector(s);
const esc = (v) => String(v ?? "—").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));

const ICONS = {
  refresh: '<path d="M20 11a8 8 0 1 0-2 6M20 4v7h-7"/>',
  settings: '<circle cx="12" cy="12" r="3"/><path d="M19.4 15a1.65 1.65 0 0 0 .33 1.82l.06.06a2 2 0 1 1-2.83 2.83l-.06-.06a1.65 1.65 0 0 0-1.82-.33 1.65 1.65 0 0 0-1 1.51V21a2 2 0 1 1-4 0v-.09a1.65 1.65 0 0 0-1-1.51 1.65 1.65 0 0 0-1.82.33l-.06.06a2 2 0 1 1-2.83-2.83l.06-.06a1.65 1.65 0 0 0 .33-1.82 1.65 1.65 0 0 0-1.51-1H3a2 2 0 1 1 0-4h.09a1.65 1.65 0 0 0 1.51-1 1.65 1.65 0 0 0-.33-1.82l-.06-.06a2 2 0 1 1 2.83-2.83l.06.06a1.65 1.65 0 0 0 1.82.33H9a1.65 1.65 0 0 0 1-1.51V3a2 2 0 1 1 4 0v.09a1.65 1.65 0 0 0 1 1.51 1.65 1.65 0 0 0 1.82-.33l.06-.06a2 2 0 1 1 2.83 2.83l-.06.06a1.65 1.65 0 0 0-.33 1.82V9c.26.6.85 1 1.51 1H21a2 2 0 1 1 0 4h-.09a1.65 1.65 0 0 0-1.51 1z"/>',
  back: '<path d="M19 12H5m7-7-7 7 7 7"/>',
  taskLink: '<path d="M5 18v-4a5 5 0 0 1 5-5h9m-4-4 4 4-4 4"/>',
  plus: '<path d="M12 5v14M5 12h14"/>',
  trash: '<path d="M3 6h18M8 6V4h8v2m-9 0 1 14h8l1-14"/>',
};
const ico = (name) => \`<svg class="ico" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">\${ICONS[name] || ""}</svg>\`;

let view = "observe";
let overview = null;
let overviewStale = false;
let clusterRevision = 0;
let resourceClockTime = null;
let dashboardVersion = 0;
const RECENT_PATCH_LIMIT = 100;
let historyJobs = [], historyNext = null, historyError = false, historyStarted = false;
let historyObserver, historyEnd, historyRetryCursor = null, historyLoadedPages = 0;
let historyFlight = null, historyRecovery = null;
const unconfirmedHistory = new Set();
const recentHistoryPatches = new Map();

let settingsData = null;
let selectedDomain = null;
let draftValues = {};
let dirty = false;

function toast(msg) {
  const el = $("#toast");
  el.textContent = msg;
  clearTimeout(toast._t);
  toast._t = setTimeout(() => { el.textContent = ""; }, 3000);
}

function fmtNum(n) {
  return Number.isFinite(n) ? n.toLocaleString("en-US", { maximumFractionDigits: 2 }) : "—";
}

async function apiJson(url, opts = {}) {
  const res = await fetch(url, {
    headers: { "Content-Type": "application/json", ...(opts.headers || {}) },
    ...opts,
  });
  const body = await res.json().catch(() => ({}));
  if (!res.ok) {
    throw new Error(({401:"没有操作权限",403:"没有操作权限",404:"找不到这条记录",409:"当前状态不允许这项操作，请刷新后重试"})[res.status] || (res.status === 400 ? "请检查填写的设置" : "暂时无法完成操作，请稍后重试"));
  }
  return body;
}

// Invalidation means "read again", not "start a competing request".
function singleFlightRefresh(read) {
  let pending = false;
  let flight;
  return function refresh() {
    pending = true;
    return flight ??= (async () => {
      try {
        do {
          pending = false;
          try { await read(); }
          catch (err) {
            if (!pending) throw err;
          }
        } while (pending);
      } finally {
        flight = undefined;
      }
    })();
  };
}

function markOverviewStale() {
  if (overviewStale) return;
  overviewStale = true;
  invalidateHistory();
}

function showDashboard(next, fromStream = false) {
  const clusterOnline = next.kernel_connected && next.cluster?.online;
  if (!clusterOnline && clusterRevision > 0) markOverviewStale();
  // A reconnect first delivers cached owner views. Only a newer Cluster
  // revision on the stream can resume a clock paused by an invalidation.
  if (clusterOnline && next.cluster_revision > clusterRevision && (fromStream || !overviewStale)) {
    clusterRevision = next.cluster_revision;
    overviewStale = false;
  } else if (clusterRevision > 0) {
    next = {...next, cluster:overview.cluster, observed_at:overview.observed_at, cluster_revision:clusterRevision};
  }
  overview = next;
  updateTopbar();
  if (view === "observe") renderObserve();
  refreshHistoryAfterReconnect();
}

async function loadOverview(refresh = true) {
  const before = dashboardVersion;
  const next = await apiJson(refresh ? "/api/overview?refresh=1" : "/api/overview", {signal:AbortSignal.timeout(5000)});
  if (before === dashboardVersion) showDashboard(next);
}

function historyOrder(a, b) {
  const idA = a.allocation_id, idB = b.allocation_id;
  return b.history_order_ms - a.history_order_ms || (idA < idB ? 1 : idA > idB ? -1 : 0);
}

function joinHistory(base, incoming) {
  const rows = new Map(base.map(job => [job.allocation_id, job]));
  for (const job of incoming) rows.set(job.allocation_id, job);
  return Array.from(rows.values()).sort(historyOrder);
}

function invalidateHistory() {
  // Replay at most the pages previously loaded, starting with a fresh cursor chain.
  historyRecovery = {cursor:null, remaining:Math.max(1, historyLoadedPages)};
  historyError = false;
  recentHistoryPatches.clear();
  for (const job of historyJobs) unconfirmedHistory.add(job.allocation_id);
  historyFlight?.controller.abort();
}

async function loadHistory(cursor = null) {
  if (historyFlight) return;
  const recovery = historyRecovery;
  const controller = new AbortController();
  const flight = {controller, patches:new Map()};
  historyFlight = flight;
  historyRetryCursor = cursor;
  historyStarted = true;
  historyError = false;
  if (view === "observe") renderObserve();
  try {
    const url = cursor == null ? "/api/history" : "/api/history?cursor=" + encodeURIComponent(cursor);
    const signal = AbortSignal.any([controller.signal, AbortSignal.timeout(25000)]);
    const result = await apiJson(url, {signal});
    if (controller.signal.aborted) return;
    const rows = result.jobs.map(job => flight.patches.get(job.allocation_id) || job);
    if (cursor == null) {
      const last = rows.at(-1);
      const ids = new Set(rows.map(job => job.allocation_id));
      for (const job of recentHistoryPatches.values()) {
        if (!ids.has(job.allocation_id) && (!last || historyOrder(job, last) <= 0)) rows.push(job);
      }
    }
    for (const job of rows) unconfirmedHistory.delete(job.allocation_id);
    historyJobs = joinHistory(historyJobs, rows);
    historyNext = result.next_cursor;
    if (recovery) {
      historyLoadedPages = Math.max(1, historyLoadedPages);
      recovery.cursor = historyNext;
      if (--recovery.remaining === 0 || historyNext == null) historyRecovery = null;
    } else historyLoadedPages++;
    if (historyNext == null && unconfirmedHistory.size > 0) {
      historyJobs = historyJobs.filter(job => !unconfirmedHistory.has(job.allocation_id));
      unconfirmedHistory.clear();
    }
  } catch (_) {
    if (!controller.signal.aborted) historyError = true;
  } finally {
    historyFlight = null;
    if (view === "observe") renderObserve();
    refreshHistoryAfterReconnect();
  }
}

function refreshHistoryAfterReconnect() {
  if (overviewStale || clusterRevision === 0 || historyFlight || historyError) return;
  if (historyRecovery) void loadHistory(historyRecovery.cursor);
  else if (!historyStarted) void loadHistory();
}

function moreHistoryAvailable() {
  return !overviewStale && !historyRecovery && historyNext != null;
}

function watchHistoryEnd() {
  const end = view === "observe" && !historyError && !historyFlight && moreHistoryAvailable()
    ? $("#task-feed-more") : null;
  if (end === historyEnd || typeof IntersectionObserver !== "function") return;
  historyObserver ??= new IntersectionObserver(entries => {
    if (historyEnd && entries.some(entry => entry.isIntersecting && entry.target === historyEnd)) {
      void loadHistory(historyNext);
    }
  });
  if (historyEnd) historyObserver.unobserve(historyEnd);
  historyEnd = end;
  if (end) historyObserver.observe(end);
}

const loadSettings = singleFlightRefresh(async () => {
  if (view !== "settings" || dirty) return;
  const next = await apiJson("/api/settings/groups", { signal: AbortSignal.timeout(30000) });
  if (view !== "settings" || dirty) return;
  settingsData = next;
  const groups = settingsData.groups || [];
  if (!selectedDomain || !groups.some((g) => g.domain_id === selectedDomain)) {
    selectedDomain = groups[0]?.domain_id || null;
  }
  resetDraftForSelected();
  renderSettings();
});

function resetDraftForSelected() {
  const g = (settingsData?.groups || []).find((x) => x.domain_id === selectedDomain);
  draftValues = g ? structuredClone(g.values || {}) : {};
  dirty = false;
}

function updateTopbar() {
  $("#view-pill").textContent = view === "observe" ? "算力总览" : "设置";
  const pill = $("#conn-pill");
  if (overviewStale) {
    pill.className = "conn-pill warn";
    setMarkup(pill, '<span class="dot"></span>连接已中断');
  } else if (overview?.kernel_connected) {
    pill.className = "conn-pill ok";
    setMarkup(pill, '<span class="dot"></span>服务在线');
  } else {
    pill.className = "conn-pill warn";
    setMarkup(pill, '<span class="dot"></span>暂未连接');
  }
  const settingsButton = $("#btn-settings");
  const isSettingsView = view === "settings";
  settingsButton.classList.toggle("active-toggle", isSettingsView);
  setMarkup(settingsButton, isSettingsView
    ? ico("back") + "<span>返回总览</span>"
    : ico("settings") + "<span>设置</span>");
  const refresh = $("#btn-overview-refresh");
  refresh.hidden = isSettingsView;
  setMarkup(refresh, ico("refresh") + "<span>刷新总览</span>");
}

function badge(label, cls) {
  return \`<span class="badge \${cls || "muted"}"><span class="dot"></span>\${esc(label)}</span>\`;
}

const GROUP_TEXT = {
  cluster:["Gitea 接入设置", "连接 Gitea 后，系统会配置运行器注册和任务通知。", "任务接入"],
  provider_azure_pipelines:["Azure Pipelines", "设置托管运行器、免费额度保护和平台规格。", "云厂商"]
};
const SECTION_TEXT = {
  "Gitea 接入配置":["Gitea 连接", "只需填写连接地址和管理员令牌，不必另填注册令牌或验签密钥。"],
  "Azure DevOps 接入配置":["Azure DevOps 连接", "选择托管运行器使用的组织、项目和流水线。"],
  "月度免费托管分钟保护水位线":["免费额度保护", "根据剩余额度限制新任务或停止运行器。"],
  "托管代理平台规格（spec.capacity）":["运行器规格", "选择要提供的系统、架构和并发数量。"]
};
const FIELD_TEXT = {
  webhook_callback_url:["任务通知地址", "填写 Gitea 能访问的完整回调地址。若已经手动配置通知，可以留空。"],
  admin_api_token:["Gitea 管理员令牌", "需要 write:admin 权限。系统用它自动获取注册令牌、创建任务通知并清理退出的运行器。"],
  organization:["组织名称", "填写 Azure DevOps 网址中的组织名。"],
  project:["项目名称"],
  pipeline_id:["流水线 ID", "填写要用于托管运行器的 Azure 流水线数字 ID。"],
  api_token:["Azure DevOps 访问令牌", "用于操作流水线和查询免费额度。目前已验证完整权限令牌可查询。"],
  minutes_soft_remaining:["停止新任务时的剩余额度（分钟）"],
  minutes_hard_remaining:["停止运行器时的剩余额度（分钟）"]
};
const REG_TEXT = {registered:"已注册", configured:"已配置", unknown:"待确认",
  awaiting_signed_event:"等待收到首条通知", verified:"已验证", missing:"未配置",
  not_configured:"未配置", manual:"手动配置", creation_unconfirmed:"等待确认是否创建"};
function groupCopy(group) {
  return GROUP_TEXT[group.domain_id] ||
    [group.schema.group_title, group.schema.group_description || "管理该厂商的运行器设置。", "云厂商"];
}

function fieldCopy(field, groupId) {
  const words = GROUP_TEXT[groupId] ? FIELD_TEXT[field.key] : null;
  return words ? { ...field, label: words[0], description: words[1] ?? field.description } : field;
}

function editableSettingsValues(schema, values) {
  return Object.fromEntries(schema.sections.flatMap((section) => section.fields)
    .filter((field) => !field.readonly && Object.hasOwn(values, field.key))
    .map((field) => [field.key, values[field.key]]));
}

const GITEA_SETUP_HELP = {
  gitea_setup_admin_token_missing:"请填写 Gitea 管理员令牌。",
  gitea_setup_admin_permission:"请检查管理员令牌权限。",
  gitea_setup_api_unavailable:"当前 Gitea 未提供所需的管理接口。",
  gitea_setup_unreachable:"暂时连不上 Gitea。",
  gitea_callback_loopback_not_reachable:"Gitea 无法访问 RunnerMeld 的本机回环地址。",
  gitea_manual_webhook_preserved:"已保留现有手动任务通知。",
};

const PHASES = ["creating", "busy", "releasing", "released"];
const MATRIX_LABELS = {
  idle: "可用", busy: "执行中", creating: "创建中", releasing: "回收中", released: "已释放",
  constrained: "受限", offline: "离线", unknown: "状态待确认",
};
const PROVIDER_STATUS_TEXT = {
  ready:"可提供算力", degraded:"部分功能不可用", disabled:"已停用",
  unconfigured:"待配置", blocked:"暂不可用", offline:"离线", error:"异常",
};
const SUPPLY_REASONS = {
  provider_disabled:"厂商已停用", spec_disabled:"规格已停用", supply_unknown:"供给状态待确认",
  invalid_shared_pools:"共享并发配置不可用", cnb_not_configured:"尚未配置 CNB",
  cnb_quota_unavailable:"暂时无法获取额度", cnb_managed_host_unavailable:"托管运行器暂不可用",
  circleci_not_configured:"尚未配置 CircleCI", circleci_catalog_unavailable:"暂时无法获取规格",
  circleci_free_admission_unverified:"免费规格的可用性待确认",
  "Azure organization quota credential was rejected":"额度查询权限不足",
  "Azure organization quota response was incomplete":"额度信息不完整",
  "Azure hosted runtime unavailable":"托管运行器暂不可用",
};
const QUOTA_UNITS = {minute:"分钟", credit:"点", core_hour:"核时", slot:"个"};
const JOB_RESULTS = {success:"成功",failure:"失败",cancelled:"已取消",skipped:"已跳过",
  timed_out:"超时",neutral:"中性",action_required:"需要处理",stale:"已过期"};
const PLATFORM_NAMES = {linux:"Linux",windows:"Windows",macos:"macOS"};
const DASHBOARD_SHELL = \`<div class="dashboard" id="dashboard">
  <section class="analysis-card" aria-labelledby="dashboard-title">
    <div class="analysis-main"><h1 id="dashboard-title" tabindex="-1">运行总览</h1>
      <div class="analysis-meta"><div>更新时间 <span id="overview-time"></span></div>
        <div class="analysis-notice" id="overview-notice" role="status" hidden><span class="dot"></span>更新暂不完整</div>
      </div>
    </div>
    <div class="analysis-data"><h2>实时工作负载</h2>
      <dl class="analysis-metrics">\${PHASES.slice(0, 3).map(phase => \`<div class="metric \${phase}">
        <dt><span class="dot"></span>\${MATRIX_LABELS[phase]}</dt><dd id="count-\${phase}">—</dd>
      </div>\`).join("")}</dl>
      <div class="metric-band" aria-hidden="true">\${PHASES.slice(0, 3).map(phase =>
        \`<span class="metric-segment \${phase}" id="band-\${phase}"></span>\`).join("")}</div>
    </div>
    <div class="analysis-source" id="gitea-status"></div>
  </section>
  <section aria-labelledby="matrix-title"><div class="sec-head"><h2 id="matrix-title">厂商矩阵</h2></div>
    <div class="providers-grid" id="provider-list"></div><div class="dashboard-empty" id="provider-empty" hidden></div>
  </section>
  <section aria-labelledby="runner-matrix-title"><div class="sec-head"><h2 id="runner-matrix-title">运行器矩阵</h2></div>
    <div class="runner-list" id="runner-list" hidden></div><div class="dashboard-empty" id="runner-empty" hidden></div>
  </section>
  <section class="task-feed" aria-labelledby="task-title"><div class="sec-head"><h2 id="task-title">任务列表</h2></div>
    <div class="resource-card-list" id="task-list"></div><div class="dashboard-empty" id="task-empty" hidden>暂无任务</div>
    <div class="task-feed-status" id="history-status" hidden>
      <span id="history-message" role="status"></span><button class="btn sm" type="button" id="task-feed-more" hidden>加载更多</button>
    </div>
  </section>
</div>\`;

const localTime = new Intl.DateTimeFormat("zh-CN", {year:"numeric",month:"2-digit",day:"2-digit",
  hour:"2-digit",minute:"2-digit",second:"2-digit",hourCycle:"h23"});

function timestamp(value) {
  if (!value) return "";
  const date = new Date(value);
  return Number.isFinite(date.getTime()) ? \`<time datetime="\${date.toISOString()}">\${localTime.format(date)}</time>\` : "";
}

function supplyReason(reason) {
  return SUPPLY_REASONS[reason] || (reason && (/^[a-z0-9_]+$/.test(reason) ? "原因待确认" : reason)) || "";
}

function renderQuotaDimensions(provider) {
  const quota = provider.quota;
  if (!quota?.dimensions?.length) {
    const status = ({authoritative:"暂无额度明细", unavailable:"暂不可用", unconfigured:"待配置"})[quota?.status] || "暂无额度数据";
    return \`<div class="quota-block quota-hdr"><span>\${esc(quota?.label || "使用额度")}</span><span>\${status}</span></div>\`;
  }
  return \`<div class="quota-block">\${quota.dimensions.map(d => {
    const shown = {...d, ...d.display};
    const unit = QUOTA_UNITS[shown.unit] || shown.unit || "";
    const balance = Number.isFinite(shown.remaining) ? "剩余 " + fmtNum(shown.remaining)
      + (Number.isFinite(shown.limit) ? " / " + fmtNum(shown.limit) : "") + " " + unit
      : Number.isFinite(shown.limit) ? "总额 " + fmtNum(shown.limit) + " " + unit : "暂未获取";
    const pct = shown.occupied_percent;
    const reset = d.reset_date || d.reset_at?.slice(0, 10);
    const usage = shown.note || (Number.isFinite(shown.used) ? "已用 " + fmtNum(shown.used) + " " + unit : "");
    return \`<div class="quota-row"><div class="quota-hdr"><span>\${esc(d.label || "使用额度")}</span><strong>\${esc(balance)}</strong></div>
      \${shown.spec_ids?.length ? \`<div class="quota-scope">\${esc(shown.spec_ids.join(" · "))}</div>\` : ""}
      \${Number.isFinite(pct) ? \`<div class="bar" aria-hidden="true"><div class="bar-fill \${d.low ? "low" : ""}" style="width:\${pct}%"></div></div>\` : ""}
      \${usage || reset ? \`<div class="quota-foot"><span>\${esc(usage)}</span>\${reset ? \`<span>重置 \${esc(reset)}</span>\` : ""}</div>\` : ""}
    </div>\`;
  }).join("")}</div>\`;
}

function renderPools(pools) {
  if (!pools.length) return "";
  return pools.map(pool => \`<div class="pool-row"><div class="quota-hdr"><span>\${esc(pool.name || "共享池")}</span>
    \${Number.isFinite(pool.occupied) && Number.isFinite(pool.limit) ? \`<strong>占用 \${fmtNum(pool.occupied)} / \${fmtNum(pool.limit)}</strong>\` : ""}</div>
    <div class="quota-foot">\${Number.isFinite(pool.active) ? \`<span>使用中 \${fmtNum(pool.active)}</span>\` : ""}
      \${Number.isFinite(pool.reserved) ? \`<span>已预留 \${fmtNum(pool.reserved)}</span>\` : ""}</div></div>\`).join("");
}

function capacityColor(os, arch, specId) {
  const platformHue = {linux:151, windows:215, macos:279}[os];
  let hash = 0;
  for (const character of os + "/" + arch + "/" + specId) {
    hash = (Math.imul(31, hash) + character.codePointAt(0)) >>> 0;
  }
  const hue = platformHue === undefined ? hash % 360 : platformHue + hash % 49 - 24;
  return \`hsl(\${hue} 56% \${35 + (hash >>> 8) % 12}%)\`;
}

function renderSpecCapacities(provider) {
  const specs = (provider.specs || []).filter(spec => Number.isInteger(spec.capacity) && spec.capacity > 0);
  specs.sort((a, b) => (a.os || "").localeCompare(b.os || "") || (a.arch || "").localeCompare(b.arch || "") || a.spec_id.localeCompare(b.spec_id));
  if (!specs.length) return "";
  const groups = specs.map(({os, arch, spec_id, capacity, pool_id}) => {
    const pool = (provider.shared_pools || []).find(pool => pool.pool_id === pool_id);
    const label = [PLATFORM_NAMES[os] || os || "系统待确认", arch || "架构待确认", spec_id, "并发上限 " + fmtNum(capacity),
      pool && "共享池 " + (pool.name || pool.pool_id) + "的备选规格"].filter(Boolean).join(" · ");
    const squares = '<span class="capacity-square" aria-hidden="true"></span>'.repeat(capacity);
    return \`<span class="capacity-group" role="img" aria-label="\${esc(label)}" style="--capacity-color:\${capacityColor(os, arch, spec_id)}">\${squares}</span>\`;
  });
  const columns = specs.reduce((total, spec) => total + spec.capacity, specs.length - 1);
  return \`<div class="provider-capacity" style="--capacity-columns:\${columns}"><div class="capacity-groups">\${groups.join("")}</div></div>\`;
}

function groupRunnerSpecs(providers, slots, runnerLabels) {
  const groups = new Map(providers.map(provider => [provider.provider_id, {
    provider, specs: new Map((provider.specs || []).map(spec => [spec.spec_id, {spec, slots:[]}]))
  }]));
  for (const slot of slots) {
    if (!groups.has(slot.provider_id)) groups.set(slot.provider_id, {specs:new Map()});
    const {specs} = groups.get(slot.provider_id);
    if (!specs.has(slot.spec_id)) specs.set(slot.spec_id, {slots:[]});
    specs.get(slot.spec_id).slots.push(slot);
  }
  for (const {provider_id, spec_id, labels} of runnerLabels) {
    const entry = groups.get(provider_id)?.specs.get(spec_id);
    if (entry) entry.labels = labels;
  }
  return [...groups].filter(([, {specs}]) => specs.size > 0);
}

function renderMetrics(data) {
  const cluster = data?.cluster;
  const counts = !overviewStale && data?.kernel_connected && cluster?.online ? cluster.active_task_counts : null;
  const phases = PHASES.slice(0, 3);
  const complete = phases.every(phase => Number.isFinite(counts?.[phase]));
  const total = complete ? phases.reduce((n, phase) => n + counts[phase], 0) : 0;
  for (const phase of phases) {
    $("#count-" + phase).textContent = fmtNum(counts?.[phase]);
    $("#band-" + phase).style.flexBasis = (total ? counts[phase] / total * 100 : 0) + "%";
  }
  setMarkup($("#overview-time"), timestamp(data?.observed_at) || "—");
  $("#overview-notice").hidden = Boolean(data?.view_status === "complete" && !overviewStale && complete);
  const setup = cluster?.gitea_setup;
  setMarkup($("#gitea-status"), '<b>Gitea</b>' + (setup || cluster?.gitea_url
    ? [cluster.gitea_url, setup && "任务通知 " + (REG_TEXT[setup.webhook] || "待确认"),
      setup && "运行器注册 " + (REG_TEXT[setup.registration] || "待确认"), GITEA_SETUP_HELP[setup?.diagnostic]]
      .filter(Boolean).map(label => \`<span>\${esc(label)}</span>\`).join("") : '<span>连接状态待确认</span>'));
}

function renderProvider(node, id, provider) {
  const name = provider.display_name || id;
  const status = provider.online === false ? "offline" : provider.enabled === false ? "disabled" : provider.status;
  const reason = supplyReason(provider.status_reason);
  setMarkup(node.querySelector(".provider-title"), \`<h3>\${esc(name)}</h3><div class="provider-meta">
    \${badge(PROVIDER_STATUS_TEXT[status] || "等待厂商状态", status === "ready" ? "good" : status === "offline" ? "warn" : "muted")}
    \${timestamp(provider.updated_at)}</div>\${reason ? \`<div class="provider-reason">\${esc(reason)}</div>\` : ""}\`);
  setMarkup(node.querySelector(".provider-actions"), \`<button class="btn sm" type="button"
    aria-label="刷新 \${esc(name)} 的额度和状态" data-provider-reconcile="\${esc(id)}">\${ico("refresh")}刷新</button>
    <button class="btn sm" type="button" aria-label="\${esc(name)} 设置" data-open-domain-settings="\${esc(id)}">设置</button>\`);
  const pools = provider.shared_pools || [];
  setMarkup(node.querySelector(".provider-usage"), renderQuotaDimensions(provider) + renderPools(pools));
  const note = pools.length ? '<p class="pool-note">共享池规格互为备选</p>' : "";
  setMarkup(node.querySelector(".provider-foot"), note + renderSpecCapacities(provider));
}

function renderRunnerGroup(node, id, {provider, specs}) {
  setMarkup(node.querySelector(".runner-group-title"), esc(provider?.display_name || id));
  const pools = provider?.shared_pools || [];
  syncRows(node.querySelector(".runner-specs"), specs, \`<div class="spec-row"><div class="spec-meta"></div>
    <div class="runner-matrix"></div><span class="spec-state"></span></div>\`,
    (row, specId, entry) => renderSpec(row, specId, entry, pools));
}

function renderSpec(row, specId, {spec, slots, labels}, pools) {
  const {os, arch, pool_id} = spec || slots[0];
  const platform = [PLATFORM_NAMES[os] || os, arch].filter(Boolean).join(" / ");
  const pool = pools.find(pool => pool.pool_id === pool_id);
  const restriction = slots.find(slot => slot.constrained_reason)?.constrained_reason;
  const labelList = labels?.length ? '<ul class="spec-labels" role="list" aria-label="运行器标签">'
    + labels.map(label => '<li>' + esc(label) + '</li>').join("") + '</ul>' : "";
  setMarkup(row.querySelector(".spec-meta"), \`<b>\${esc(specId)}</b>\${esc(platform || "平台待确认")}
    \${pool ? \`<small>共享池 · \${esc(pool.name || pool.pool_id)}</small>\` :
      Number.isFinite(spec?.capacity) ? \`<small>规格上限 \${fmtNum(spec.capacity)}</small>\` : ""}
    \${restriction ? \`<small>\${esc(restriction)}</small>\` : ""}\${labelList}\`);
  const specState = row.querySelector(".spec-state");
  const reason = supplyReason(spec?.allocatable_reason);
  specState.textContent = spec ? spec.enabled === false ? "已停用" : spec.allocatable === true ? "允许分配" : reason || "暂不可分配" : "";
  const matrix = row.querySelector(".runner-matrix");
  matrix.setAttribute("aria-label", "运行器槽位 · " + specId);
  matrix.setAttribute("role", "group");
  syncRows(matrix, slots.map(slot => [slot.runner_id, slot]), '<span class="runner-tile"></span>', (tile, _, slot) => {
    const state = Object.hasOwn(MATRIX_LABELS, slot.matrix_state) ? slot.matrix_state : "unknown";
    const runner = slot.gitea_runner_name || (!slot.slot_only && slot.display_name) || "";
    const assignedPlatform = [PLATFORM_NAMES[slot.os] || slot.os, slot.arch].filter(Boolean).join(" / ");
    const label = [slot.index && "槽位 " + slot.index, MATRIX_LABELS[state], slot.constrained_reason, runner, assignedPlatform].filter(Boolean).join(" · ");
    tile.className = "runner-tile st-" + state;
    tile.title = label;
    setMarkup(tile, \`\${slot.index ? \`<span class="tile-idx">\${esc(slot.index)}</span>\` : ""}
      <span>\${MATRIX_LABELS[state]}</span>\${assignedPlatform && assignedPlatform !== platform ? \`<span>\${esc(assignedPlatform)}</span>\` : ""}
      \${slot.gitea_runner_name ? \`<span class="tile-runner">\${esc(slot.gitea_runner_name)}</span>\` : ""}
      \${slot.constrained_reason ? \`<span class="visually-hidden"> · \${esc(slot.constrained_reason)}</span>\` : ""}\`);
  });
}

function resourceDuration(ms) {
  if (!Number.isFinite(ms) || ms < 0) return "—";
  const seconds = Math.floor(ms / 1000);
  const minutes = Math.floor(seconds / 60);
  return minutes ? minutes + " 分 " + (seconds % 60) + " 秒" : seconds + " 秒";
}

function resourceJobUrl(value) {
  if (!value) return null;
  try {
    const url = new URL(value);
    return ["https:", "http:"].includes(url.protocol) && !url.username && !url.password ? url.href : null;
  } catch { return null; }
}

function resourceLifecycle(phase) {
  const currentIndex = PHASES.indexOf(phase);
  if (currentIndex < 0) return "";
  const segments = PHASES.map((step, index) => \`<span class="resource-phase st-\${step}"\${index === currentIndex
    ? ' aria-current="step"' : index > currentIndex ? ' data-stage="upcoming"' : ' data-stage="past"'}>\${MATRIX_LABELS[step]}</span>\`);
  return \`<div class="resource-lifecycle" role="group" aria-label="当前阶段：\${MATRIX_LABELS[phase]}">\${segments.join("")}</div>\`;
}

const taskTimelines = new WeakMap();

function taskTimeline(task) {
  const phase = PHASES.indexOf(task.phase);
  if (phase < 0) return null;
  const times = [task.allocation_started_at, task.started_at_ms, task.completed_at_ms, task.release_confirmed_at];
  if (times.slice(phase + 1).some(time => time != null)) return null;
  const boundaries = times.slice(0, phase + 1).map((time, index) => {
    if (index === 0 || index === 3) return typeof time === "string" ? Date.parse(time) : NaN;
    return time;
  });
  if (boundaries.some((time, index) => !Number.isFinite(time) || time <= 0 ||
    (index > 0 && time < boundaries[index - 1]))) return null;
  return {boundaries, released:task.phase === "released"};
}

function taskTimeShares({boundaries, released}, now) {
  const last = boundaries.at(-1);
  const end = released ? last : now;
  const total = end - boundaries[0];
  if (end < last || total <= 0) return null;
  const durations = boundaries.slice(1).map((time, index) => time - boundaries[index]);
  if (!released) durations.push(end - last);
  return {durations, total};
}

function paintTaskTimeline(bar, timeline, now) {
  const shares = timeline && taskTimeShares(timeline, now);
  bar.hidden = !shares;
  if (!shares) return;
  const {durations, total} = shares;
  const labels = [];
  for (let index = 0; index < 3; index++) {
    const duration = durations[index] ?? 0;
    const percent = duration / total * 100;
    bar.children[index].style.flexBasis = percent + "%";
    if (duration > 0) labels.push(MATRIX_LABELS[PHASES[index]] + " " + percent.toFixed(1) + "%");
  }
  if (timeline.released) labels.push(MATRIX_LABELS.released);
  const label = "资源阶段耗时占比：" + labels.join("，");
  if (bar.getAttribute("aria-label") !== label) bar.setAttribute("aria-label", label);
}

function syncTaskTimeline(bar, timeline, historical) {
  if (taskTimelines.get(bar) === timeline) return;
  taskTimelines.set(bar, timeline);
  const live = timeline != null && !timeline.released && !historical;
  bar.toggleAttribute("data-released", timeline?.released === true);
  bar.toggleAttribute("data-live-timeline", live);
  if (!live) paintTaskTimeline(bar, timeline, timeline?.boundaries.at(-1));
}

function updateResourceClocks(now = Date.now()) {
  if (!overviewStale && clusterRevision > 0) resourceClockTime = now;
  if (resourceClockTime == null) return;
  document.querySelectorAll("[data-resource-started]").forEach(node => {
    const value = resourceDuration(Math.max(0, resourceClockTime - Number(node.dataset.resourceStarted)));
    if (node.textContent !== value) node.textContent = value;
  });
  document.querySelectorAll("[data-live-timeline]").forEach(bar => paintTaskTimeline(bar, taskTimelines.get(bar), resourceClockTime));
}

function renderTask(task, historical, providerName) {
  const link = resourceJobUrl(task.url);
  const name = task.name || (task.job_id ? "任务 #" + task.job_id : "等待任务分配");
  const result = Object.hasOwn(JOB_RESULTS, task.conclusion) ? JOB_RESULTS[task.conclusion] : null;
  const tone = task.conclusion === "success" ? "good" : task.conclusion === "failure" ? "warn" : "muted";
  const phase = task.phase;
  const start = phase === "creating" ? Date.parse(task.allocation_started_at) : task.started_at_ms;
  const timer = !historical && !Number.isFinite(task.duration_ms) && !task.completed_at_ms
    && (phase === "creating" || phase === "busy") && Number.isFinite(start) && start > 0;
  const elapsed = timer ? \`<span class="task-duration">\${phase === "creating" ? "已等待" : "执行耗时"} <span data-resource-started="\${start}">—</span></span>\`
    : Number.isFinite(task.duration_ms) ? \`<span class="task-duration">执行耗时 \${resourceDuration(task.duration_ms)}</span>\` : "";
  const runner = task.runner_name && !task.runner_name.startsWith("rm-alloc-") ? task.runner_name : task.spec_id;
  const scope = [providerName, runner, [task.os, task.arch].filter(Boolean).join(" / ")].filter(Boolean);
  const usage = task.compute_usage?.duration_ms;
  const times = [["创建", task.allocation_started_at], ["开跑", task.started_at_ms], ["结束", task.completed_at_ms], ["确认释放", task.release_confirmed_at]];
  return {
    name, title:esc(name), link, result:result ? badge(result, tone) : "",
    facts:scope.map(value => \`<span>\${esc(value)}</span>\`).join("") + elapsed
      + (Number.isFinite(usage) ? \`<span class="task-duration">厂商计量 \${resourceDuration(usage)}</span>\` : ""),
    lifecycle:resourceLifecycle(phase), timeline:taskTimeline(task),
    times:times.map(([label, value]) => \`<div><dt>\${label}</dt><dd>\${timestamp(value)}</dd></div>\`).join(""),
  };
}

// Keep an existing link mounted when its URL or displayed task facts change.
function syncTaskLink(card, {link, name}) {
  let body = card.firstElementChild;
  if ((body.tagName === "A") !== Boolean(link)) {
    const next = document.createElement(link ? "a" : "div");
    next.className = body.className;
    next.append(...body.childNodes);
    body.replaceWith(next);
    body = next;
    if (link) {
      body.target = "_blank";
      body.rel = "noopener noreferrer";
    }
  }
  if (link) {
    if (body.getAttribute("href") !== link) body.href = link;
    if (body.getAttribute("aria-label") !== name) body.setAttribute("aria-label", name);
  }
}

const renderedMarkup = new WeakMap();
const taskParts = new WeakMap();

function setMarkup(node, value) {
  if (renderedMarkup.get(node) === value) return;
  const focused = node.contains(document.activeElement);
  node.innerHTML = value;
  renderedMarkup.set(node, value);
  if (focused) node.querySelector("a, button, input")?.focus({preventScroll:true});
}

// Rows can move between positions (or from active to history) without replacing their controls.
function syncRows(parent, entries, shell, update) {
  const known = new Map(Array.from(parent.children, row => [row.dataset.key, row]));
  let template;
  let next = parent.firstElementChild;
  for (const [rawKey, value] of entries) {
    const key = String(rawKey);
    let node = known.get(key);
    if (!node) {
      if (!template) {
        template = document.createElement("template");
        template.innerHTML = shell;
      }
      node = template.content.firstElementChild.cloneNode(true);
      node.dataset.key = key;
    }
    known.delete(key);
    if (node !== next) parent.insertBefore(node, next);
    next = node.nextElementSibling;
    update(node, rawKey, value);
  }
  for (const node of known.values()) node.remove();
}

function renderHistoryStatus(taskCount) {
  const more = moreHistoryAvailable();
  const button = $("#task-feed-more");
  const message = historyRecovery
    ? overviewStale ? "等待连接恢复以确认历史" : historyError ? "暂时无法确认历史" : "正在确认已加载历史…"
    : historyFlight ? "正在加载任务…" : historyError ? "暂时无法加载任务" : !historyStarted ? "正在等待任务服务" : "";
  const status = $("#history-message");
  if (status.textContent !== message) status.textContent = message;
  $("#history-status").hidden = !(message || more);
  $("#task-empty").hidden = taskCount > 0 || !historyStarted || Boolean(historyFlight || historyRecovery) || historyError;
  button.hidden = overviewStale || (!historyError && !more);
  button.textContent = historyError ? "重试" : "加载更多";
  button.setAttribute("aria-disabled", String(Boolean(historyFlight)));
}

function paintDashboard(data, history) {
  const focused = document.activeElement;
  if (!$("#dashboard")) $("#content").innerHTML = DASHBOARD_SHELL;
  const stickyBottom = $(".topbar").getBoundingClientRect().bottom;
  const taskList = $("#task-list");
  let anchorTop;
  const anchor = Array.from(taskList.children).find(node => {
    const rect = node.getBoundingClientRect();
    if (rect.bottom <= stickyBottom || rect.top >= window.innerHeight) return false;
    anchorTop = rect.top;
    return true;
  });
  const providers = data?.providers || [];
  const groups = groupRunnerSpecs(providers, data?.cluster?.matrix_slots || [], data?.cluster?.runner_spec_labels || []);
  renderMetrics(data);
  const empty = $("#provider-empty");
  empty.hidden = providers.length > 0;
  empty.textContent = data?.view_status === "complete" ? "暂无厂商" : "等待厂商状态";
  syncRows($("#provider-list"), providers.map(provider => [provider.provider_id, provider]), \`<article class="provider-card">
    <header class="provider-head"><div class="provider-title"></div><div class="provider-actions"></div></header>
    <div class="provider-usage"></div><div class="provider-foot"></div></article>\`, renderProvider);
  const runnerList = $("#runner-list");
  runnerList.hidden = groups.length === 0;
  const runnerEmpty = $("#runner-empty");
  runnerEmpty.hidden = groups.length > 0;
  runnerEmpty.textContent = data?.view_status === "complete" ? "暂无运行器规格或槽位" : "等待运行器状态";
  syncRows(runnerList, groups, \`<article class="runner-group"><h3 class="runner-group-title"></h3>
    <div class="runner-specs"></div></article>\`, renderRunnerGroup);
  const names = new Map(providers.map(provider => [provider.provider_id, provider.display_name]));
  const tasks = new Map(history.map(task => [task.allocation_id, {task,historical:true}]));
  const active = new Map((data?.cluster?.active_tasks || []).map(task => [task.allocation_id, {task,historical:false}]));
  for (const id of active.keys()) tasks.delete(id);
  const now = Date.now();
  syncRows(taskList, [...active, ...tasks], \`<article class="resource-card task-card"><div class="task-card-body">
    <div class="resource-card-head"><div class="resource-card-title"></div><div class="task-card-meta">
      <span class="task-history-unconfirmed" hidden>历史待确认</span>
      <div class="task-result"></div><span class="task-link-indicator">\${ico("taskLink")}</span></div></div>
    <div class="task-facts"></div><div class="task-lifecycle"></div><dl class="task-times"></dl>
    <div class="task-timeline" role="img" hidden>\${PHASES.slice(0, 3).map(phase =>
      \`<span class="task-time-segment st-\${phase}" aria-hidden="true"></span>\`).join("")}
      <span class="task-timeline-end st-released" aria-hidden="true"></span></div></div></article>\`, (node, id, {task, historical}) => {
    node.dataset.taskKey = id;
    node.dataset.taskMode = historical ? "history" : "active";
    node.querySelector(".task-history-unconfirmed").hidden = !historical || !unconfirmedHistory.has(id);
    const provider = names.get(task.provider_id) || task.provider_id;
    let parts = taskParts.get(task);
    if (!parts || parts.provider !== provider || parts.historical !== historical) {
      parts = {...renderTask(task, historical, provider), provider, historical};
      taskParts.set(task, parts);
    }
    syncTaskLink(node, parts);
    setMarkup(node.querySelector(".resource-card-title"), parts.title);
    setMarkup(node.querySelector(".task-result"), parts.result);
    setMarkup(node.querySelector(".task-facts"), parts.facts);
    setMarkup(node.querySelector(".task-lifecycle"), parts.lifecycle);
    setMarkup(node.querySelector(".task-times"), parts.times);
    syncTaskTimeline(node.querySelector(".task-timeline"), parts.timeline, historical);
  });
  updateResourceClocks(now);
  renderHistoryStatus(taskList.childElementCount);
  if (focused?.isConnected && document.activeElement !== focused) focused.focus({preventScroll:true});
  if (anchor?.isConnected) {
    const offset = anchor.getBoundingClientRect().top - anchorTop;
    if (Math.abs(offset) > 1) window.scrollBy(0, offset);
  }
}

function renderObserve() {
  paintDashboard(overview, historyJobs);
  watchHistoryEnd();
}


function renderWidget(field, value, disabled, allValues) {
  const id = \`f-\${field.key}\`;
  const reqMark = field.required ? '<span class="req">*</span>' : "";
  const help = field.description ? \`<div class="field-help">\${esc(field.description)}</div>\` : "";
  const dis = disabled ? "disabled" : "";

  if (field.widget === "toggle") {
    return \`<div class="switch-row">
      <div><div class="field-label">\${esc(field.label)}\${reqMark}</div>\${help}</div>
      <input type="checkbox" class="switch" data-field="\${esc(field.key)}" data-widget="toggle" \${value ? "checked" : ""} \${dis}>
    </div>\`;
  }
  if (field.widget === "text") {
    const ro = field.readonly ? "readonly" : "";
    const inputHtml = \`<input class="input" id="\${esc(id)}" type="text" data-field="\${esc(field.key)}" data-widget="text"
        value="\${esc(value ?? "")}" placeholder="\${esc(field.placeholder || "")}"
        \${field.max_length ? \`maxlength="\${field.max_length}"\` : ""}
        \${field.pattern ? \`pattern="\${esc(field.pattern)}"\` : ""}
        \${field.required ? "required" : ""} \${ro} \${dis}>\`;
    const body = field.copyable
      ? \`<div class="secret-wrap">\${inputHtml}<button type="button" class="btn btn-sm" data-copy-input="\${esc(id)}">复制</button></div>\`
      : inputHtml;
    return \`<div class="field">
      <label class="field-label" for="\${esc(id)}">\${esc(field.label)}\${reqMark}</label>
      \${body}
      \${help}
    </div>\`;
  }
  if (field.widget === "secret") {
    const configured = Boolean(allValues?.[\`\${field.key}_configured\`]);
    const hint = allValues?.[\`\${field.key}_hint\`] || "";
    const placeholder = configured
      ? (hint ? \`已配置（\${hint}），留空保持不变\` : "已配置，留空保持不变")
      : (field.placeholder || "输入密钥 / 令牌");
    const statusTag = configured
      ? '<span class="secret-tag" style="color:var(--green);border-color:#b7d6c5;background:#eef7f1">已配置</span>'
      : '<span class="secret-tag">未配置</span>';
    return \`<div class="field">
      <label class="field-label" for="\${esc(id)}">\${esc(field.label)}\${reqMark}</label>
      <div class="secret-wrap">
        <input class="input" id="\${esc(id)}" type="password" autocomplete="new-password" data-field="\${esc(field.key)}" data-widget="secret"
          value="\${esc(value ?? "")}" placeholder="\${esc(placeholder)}"
          \${field.required && !configured ? "required" : ""} \${dis}>
        \${statusTag}
      </div>
      \${help}
    </div>\`;
  }
  if (field.widget === "number") {
    const inputEl = \`<input class="input" id="\${esc(id)}" type="number" data-field="\${esc(field.key)}" data-widget="number"
      data-integer="\${field.integer ? "1" : "0"}"
      value="\${value ?? ""}"
      \${field.min !== undefined ? \`min="\${field.min}"\` : ""}
      \${field.max !== undefined ? \`max="\${field.max}"\` : ""}
      \${field.step !== undefined ? \`step="\${field.step}"\` : ""}
      \${field.required ? "required" : ""} \${dis}>\`;
    return \`<div class="field">
      <label class="field-label" for="\${esc(id)}">\${esc(field.label)}\${reqMark}</label>
      \${field.unit ? \`<div class="num-wrap">\${inputEl}<span class="num-unit">\${esc(field.unit)}</span></div>\` : inputEl}
      \${help}
    </div>\`;
  }
  if (field.widget === "select") {
    return \`<div class="field">
      <label class="field-label" for="\${esc(id)}">\${esc(field.label)}\${reqMark}</label>
      <select id="\${esc(id)}" data-field="\${esc(field.key)}" data-widget="select" \${field.required ? "required" : ""} \${dis}>
        \${(field.options || []).map((opt) => \`<option value="\${esc(opt.value)}" \${String(value ?? "") === String(opt.value) ? "selected" : ""}>\${esc(opt.label)}</option>\`).join("")}
      </select>
      \${help}
    </div>\`;
  }
  if (field.widget === "textarea") {
    return \`<div class="field">
      <label class="field-label" for="\${esc(id)}">\${esc(field.label)}\${reqMark}</label>
      <textarea class="input" id="\${esc(id)}" rows="\${field.rows || 3}" data-field="\${esc(field.key)}" data-widget="textarea"
        placeholder="\${esc(field.placeholder || "")}" \${field.max_length ? \`maxlength="\${field.max_length}"\` : ""}
        \${field.required ? "required" : ""} \${dis}>\${esc(value ?? "")}</textarea>
      \${help}
    </div>\`;
  }
  if (field.widget === "kv_list") {
    const rows = Array.isArray(value) ? value : [];
    const cols = (field.item_fields || []).length;
    return \`<div class="field">
      <div class="field-label"><span>\${esc(field.label)}\${reqMark}</span>
        <button type="button" class="btn sm" data-kv-add="\${esc(field.key)}" \${dis || (field.max_items && rows.length >= field.max_items) ? "disabled" : ""}>\${ico("plus")}添加条目</button>
      </div>
      \${help}
      <div class="kv-list">
        \${rows.length ? rows.map((row, rIdx) => \`
          <div class="kv-row" style="grid-template-columns:repeat(\${cols},minmax(0,1fr)) auto">
            \${field.item_fields.map((sub) => {
              const sv = row?.[sub.key];
              if (sub.widget === "toggle") {
                return \`<label style="display:flex;align-items:center;gap:6px;font-size:11px"><input type="checkbox" class="switch" data-kv-field="\${esc(field.key)}" data-kv-row="\${rIdx}" data-kv-sub="\${esc(sub.key)}" data-kv-widget="toggle" \${sv ? "checked" : ""} \${dis}>\${esc(sub.label)}</label>\`;
              }
              if (sub.widget === "select") {
                return \`<div class="field"><span class="field-help">\${esc(sub.label)}</span><select data-kv-field="\${esc(field.key)}" data-kv-row="\${rIdx}" data-kv-sub="\${esc(sub.key)}" data-kv-widget="select" \${dis}>\${(sub.options || []).map((o) => \`<option value="\${esc(o.value)}" \${String(sv ?? "") === String(o.value) ? "selected" : ""}>\${esc(o.label)}</option>\`).join("")}</select></div>\`;
              }
              return \`<div class="field"><span class="field-help">\${esc(sub.label)}</span><input class="input" type="\${sub.widget === "number" ? "number" : "text"}" data-kv-field="\${esc(field.key)}" data-kv-row="\${rIdx}" data-kv-sub="\${esc(sub.key)}" data-kv-widget="\${esc(sub.widget)}" value="\${esc(sv ?? "")}" \${dis}></div>\`;
            }).join("")}
            <button type="button" class="btn sm danger" data-kv-del="\${esc(field.key)}|\${rIdx}" \${dis} title="删除条目">\${ico("trash")}</button>
          </div>
        \`).join("") : '<div class="empty" style="padding:12px">暂无条目</div>'}
      </div>
    </div>\`;
  }
  return "";
}

function renderSettings() {
  const groups = (settingsData?.groups || []).filter((g) => g.online);
  const active = groups.find((g) => g.domain_id === selectedDomain) || groups[0] || null;
  if (active && active.domain_id !== selectedDomain) {
    selectedDomain = active.domain_id;
    resetDraftForSelected();
  }

  $("#content").innerHTML = \`
    <div class="page-head">
      <div>
        <div class="eyebrow">SETTINGS</div>
        <h1>连接与算力设置</h1>
        <p>配置 Gitea 连接、云厂商和运行器规格。</p>
      </div>
      <div class="timestamp">设置分组<b>\${groups.length} 个</b></div>
    </div>

    \${groups.length ? \`
      <div class="settings-shell">
        <aside class="panel">
          <div class="panel-head"><h3>设置分组</h3><small class="sec-meta">按用途分组</small></div>
          <div class="group-nav">
            \${groups.map((g) => \`
              <button type="button" class="group-btn \${g.domain_id === selectedDomain ? "selected" : ""}" data-select-group="\${esc(g.domain_id)}">
                <div><strong>\${esc(groupCopy(g)[0])}</strong><small>\${esc(groupCopy(g)[2])}</small></div>
                \${g.online ? badge("在线", "good") : badge("离线", "warn")}
              </button>
            \`).join("")}
          </div>
        </aside>

        <section class="panel">
          <div class="settings-head">
            <div>
              <h2>\${esc(groupCopy(active)[0])}</h2>
              <p>\${esc(groupCopy(active)[1])}</p>
            </div>
            \${active.online ? badge("可编辑", "good") : badge("服务未连接 · 只读", "warn")}
          </div>

          \${active.error ? \`<div style="padding:10px 20px;background:#faf2ee;border-bottom:1px solid #e2c3b7;color:var(--red);font-size:12px">\${esc(active.error)}</div>\` : ""}

          <form id="settings-form">
            \${active.schema.sections.map((sec) => \`
              <div class="form-section">
                <h3>\${esc(SECTION_TEXT[sec.title]?.[0] || sec.title)}</h3>
                \${(SECTION_TEXT[sec.title]?.[1] || sec.description) ? \`<p class="sec-desc">\${esc(SECTION_TEXT[sec.title]?.[1] || sec.description)}</p>\` : ""}
                <div class="field-grid">
                  \${sec.fields.map((f) => renderWidget(fieldCopy(f, active.domain_id), draftValues[f.key], !active.online, active.values)).join("")}
                </div>
              </div>
            \`).join("")}
            <div class="form-footer">
              <span id="form-msg" class="form-msg">\${dirty ? "存在未保存的修改" : "没有未保存的修改"}</span>
              <div style="display:flex;gap:8px">
                <button type="button" class="btn" id="btn-reset-settings" \${dirty ? "" : "disabled"}>撤销修改</button>
                <button type="submit" class="btn primary" id="btn-save-settings" \${active.online ? "" : "disabled"}>保存设置</button>
              </div>
            </div>
          </form>
        </section>
      </div>
    \` : '<div class="card empty">暂时没有可编辑的设置。</div>'}
  \`;

  const form = $("#settings-form");
  if (form) {
    form.oninput = (e) => {
      const t = e.target;
      if (t.dataset.field) {
        const key = t.dataset.field;
        const w = t.dataset.widget;
        if (w === "toggle") draftValues[key] = t.checked;
        else if (w === "number") draftValues[key] = t.value === "" ? null : Number(t.value);
        else draftValues[key] = t.value;
        dirty = true;
        $("#form-msg").textContent = "存在未保存的修改";
        $("#form-msg").className = "form-msg";
        $("#btn-reset-settings").disabled = false;
      } else if (t.dataset.kvField) {
        const key = t.dataset.kvField;
        const rIdx = Number(t.dataset.kvRow);
        const sub = t.dataset.kvSub;
        const w = t.dataset.kvWidget;
        if (!Array.isArray(draftValues[key])) draftValues[key] = [];
        if (!draftValues[key][rIdx]) draftValues[key][rIdx] = {};
        draftValues[key][rIdx][sub] = w === "toggle" ? t.checked : w === "number" ? (t.value === "" ? null : Number(t.value)) : t.value;
        dirty = true;
        $("#btn-reset-settings").disabled = false;
      }
    };
    form.onsubmit = async (e) => {
      e.preventDefault();
      const btn = $("#btn-save-settings");
      btn.disabled = true;
      try {
        const payloadValues = editableSettingsValues(active.schema, draftValues);
        await apiJson(\`/api/settings/\${encodeURIComponent(selectedDomain)}\`, {
          method: "PUT",
          body: JSON.stringify({ values: payloadValues }),
        });
        dirty = false;
        toast(\`设置已保存\`);
        await loadSettings();
      } catch (err) {
        $("#form-msg").textContent = err.message;
        $("#form-msg").className = "form-msg err";
        btn.disabled = false;
      }
    };
  }
}

async function openSettings(domainId = null) {
  selectedDomain = domainId;
  view = "settings";
  updateTopbar();
  watchHistoryEnd();
  $("#content").innerHTML = '<div class="dashboard-empty" role="status">正在读取设置…</div>';
  try {
    await loadSettings();
  } catch (error) {
    if (view === "settings") $("#content").innerHTML = '<div class="dashboard-empty"><p role="status">' + esc(error.message)
      + '</p><button class="btn" type="button" id="btn-retry-settings">重试</button></div>';
  }
}

$("#btn-settings").onclick = async () => {
  if (view === "observe") {
    await openSettings(selectedDomain);
  } else {
    if (dirty && !confirm("有未保存的修改，确定返回总览？")) return;
    dirty = false;
    view = "observe";
    updateTopbar();
    renderObserve();
    await loadOverview().catch((e) => toast(e.message));
  }
};

document.addEventListener("click", async (e) => {
  const btn = e.target.closest("button");
  if (btn) {
    if (btn.dataset.copyInput) {
      const target = document.getElementById(btn.dataset.copyInput);
      const text = target ? String(target.value || "") : "";
      if (text) {
        try {
          await navigator.clipboard.writeText(text);
          toast("已复制到剪贴板");
        } catch {
          target.select();
          document.execCommand("copy");
          toast("已复制到剪贴板");
        }
      }
      return;
    }
    if (btn.dataset.selectGroup) {
      if (dirty && !confirm("切换设置分组会丢弃未保存的修改，继续？")) return;
      selectedDomain = btn.dataset.selectGroup;
      resetDraftForSelected();
      renderSettings();
      return;
    }
    if (btn.id === "btn-reset-settings") {
      resetDraftForSelected();
      renderSettings();
      return;
    }
    if (btn.dataset.openDomainSettings || btn.id === "btn-retry-settings") {
      await openSettings(btn.dataset.openDomainSettings || selectedDomain);
      return;
    }
    if (btn.id === "btn-overview-refresh") {
      await loadOverview().catch(err => toast(err.message));
      return;
    }
    if (btn.dataset.providerReconcile) {
      const pid = btn.dataset.providerReconcile;
      try {
        await apiJson(\`/api/providers/\${encodeURIComponent(pid)}/reconcile\`, { method: "POST", body: "{}" });
        toast(\`厂商状态已更新\`);
        await loadOverview();
      } catch (err) { toast(err.message); }
      return;
    }
    if (btn.id === "task-feed-more" && !overviewStale && !historyFlight && (historyError || moreHistoryAvailable())) {
      await loadHistory(historyError ? historyRetryCursor : historyNext);
      return;
    }
    if (btn.dataset.kvAdd) {
      const key = btn.dataset.kvAdd;
      if (!Array.isArray(draftValues[key])) draftValues[key] = [];
      draftValues[key].push({});
      dirty = true;
      renderSettings();
      return;
    }
    if (btn.dataset.kvDel) {
      const [key, idx] = btn.dataset.kvDel.split("|");
      if (Array.isArray(draftValues[key])) {
        draftValues[key].splice(Number(idx), 1);
        dirty = true;
        renderSettings();
      }
      return;
    }
  }
});

const es = new EventSource("/api/events");
const initialRead = setTimeout(() => loadOverview(false).catch(() => {}), 1200);
es.addEventListener("dashboard", (event) => {
  clearTimeout(initialRead);
  try {
    const data = JSON.parse(event.data);
    dashboardVersion++;
    showDashboard(data, true);
  } catch {}
});
es.addEventListener("error", () => {
  dashboardVersion++;
  markOverviewStale();
  updateTopbar();
  if (view === "observe") renderObserve();
});
es.addEventListener("history_reload", () => {
  invalidateHistory();
  if (view === "observe") renderObserve();
  refreshHistoryAfterReconnect();
});
es.addEventListener("history_task", (event) => {
  try {
    const job = JSON.parse(event.data);
    if (!job.allocation_id) return;
    recentHistoryPatches.delete(job.allocation_id);
    recentHistoryPatches.set(job.allocation_id, job);
    if (recentHistoryPatches.size > RECENT_PATCH_LIMIT) recentHistoryPatches.delete(recentHistoryPatches.keys().next().value);
    historyFlight?.patches.set(job.allocation_id, job);
    const last = historyJobs.at(-1);
    if (last && historyOrder(job, last) > 0 && !historyJobs.some(row => row.allocation_id === job.allocation_id)) return;
    unconfirmedHistory.delete(job.allocation_id);
    historyJobs = joinHistory(historyJobs, [job]);
    if (view === "observe") renderObserve();
  } catch {}
});
es.addEventListener("settings_changed", () => {
  if (view === "settings" && !dirty) loadSettings().catch(() => {});
});
updateTopbar();
renderObserve();
setInterval(() => { if (!overviewStale) updateResourceClocks(); }, 1000);
</script>
</body>
</html>
`;
