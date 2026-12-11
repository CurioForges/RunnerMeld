/**
 * Single-page, sidebar-free CurioForge Web console + unified declarative settings widget renderer.
 *
 * Exported as an in-memory string so the `web` domain performs zero bare-path
 * filesystem reads and complies cleanly with Atelier Kernel's C4 static gate.
 */

export const INDEX_HTML = `<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>CurioForge · RunnerMeld</title>
<style>
:root{
  color-scheme:light;
  --ink:#202329;
  --warm:#F4F0E7;
  --orange:#FF7547;
  --gray:#89919D;
  --paper:#FBFAF7;
  --surface:#EFECE3;
  --border:#DEDBD2;
  --muted:#6D7278;
  --green:#3F7A5E;
  --red:#A84A32;
  --mono:"JetBrains Mono",ui-monospace,Consolas,monospace;
  --sans:Inter,Geist,"Source Han Sans SC","Noto Sans CJK SC",system-ui,-apple-system,"Segoe UI","Microsoft YaHei",sans-serif;
}
*{box-sizing:border-box}
body{margin:0;font:14px/1.55 var(--sans);background:var(--warm);color:var(--ink);min-height:100vh}
button,input,select,textarea{font:inherit;color:inherit}
button{cursor:pointer}
button:focus-visible,input:focus-visible,select:focus-visible,textarea:focus-visible{outline:2px solid var(--orange);outline-offset:2px}
button:disabled{cursor:not-allowed;opacity:.5}

.topbar{
  position:sticky;top:0;z-index:10;
  height:60px;background:var(--warm);
  border-bottom:1px solid var(--border);
  padding:0 28px;display:flex;align-items:center;justify-content:space-between;gap:16px;
}
.brand{display:flex;align-items:center;gap:10px;min-width:0}
.brand-mark{
  width:34px;height:34px;flex:none;
  display:grid;place-items:center;border-radius:4px;background:var(--paper);border:1px solid var(--border);
  padding:2px;
}
.brand-mark svg{width:28px;height:28px;display:block}
.brand-title{display:flex;align-items:baseline;gap:8px;min-width:0}
.brand-title strong{font-size:15px;letter-spacing:-.3px;font-weight:700}
.brand-title small{font:600 10px var(--mono);letter-spacing:1.4px;color:var(--gray)}
.view-pill{
  font:600 11px var(--mono);color:var(--muted);
  border-left:1px solid var(--border);padding-left:12px;margin-left:4px;white-space:nowrap;
}
.top-actions{display:grid;grid-auto-flow:column;grid-auto-columns:1fr;gap:8px;flex:none}
.top-actions>*{height:26px;justify-content:center;white-space:nowrap}
.conn-pill{
  display:inline-flex;align-items:center;gap:6px;
  font:600 11px var(--mono);padding:5px 9px;border-radius:4px;
  border:1px solid var(--border);background:var(--paper);color:var(--muted);
}
.conn-pill.ok{color:var(--green);border-color:#c6d9ce;background:#f3f9f5}
.conn-pill.warn{color:var(--red);border-color:#e2c3b7;background:#faf2ee}
.dot{display:inline-block;width:7px;height:7px;border-radius:50%;background:currentColor;flex:none}

.btn{
  display:inline-flex;align-items:center;gap:6px;
  padding:7px 11px;border-radius:4px;border:1px solid var(--border);
  background:var(--paper);font-size:12px;font-weight:600;transition:background .15s,border-color .15s;
}
.btn:hover{background:var(--surface);border-color:var(--gray)}
.btn.primary{background:var(--ink);color:var(--warm);border-color:var(--ink)}
.btn.primary:hover{background:#343942}
.btn.active-toggle{background:var(--ink);color:var(--warm);border-color:var(--ink);box-shadow:inset 0 -2px 0 var(--orange)}
.btn.sm{padding:4px 8px;font-size:11px}
.btn.danger{color:var(--red);border-color:#e2c3b7}
.btn.danger:hover{background:#f8eae5}
.ico{width:14px;height:14px;flex:none}

.content{max-width:1440px;margin:0 auto;padding:24px 28px 44px}
.page-head{display:flex;align-items:flex-end;justify-content:space-between;gap:16px;margin-bottom:20px;flex-wrap:wrap}
.eyebrow{font:700 10px var(--mono);letter-spacing:1.8px;color:#A85C43;margin-bottom:4px}
.page-head h1{margin:0 0 4px;font-size:26px;line-height:1.2;letter-spacing:-.6px}
.page-head p{margin:0;font-size:12px;color:var(--muted)}
.timestamp{text-align:right;font-size:11px;color:var(--muted)}
.timestamp b{display:block;font:600 12px var(--mono);color:var(--ink);margin-top:2px}

.kpis{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:12px;margin-bottom:24px}
.kpi{background:var(--paper);border:1px solid var(--border);border-radius:5px;padding:15px 16px}
.kpi-top{display:flex;justify-content:space-between;align-items:center;font-size:12px;color:var(--muted)}
.kpi-val{font:600 28px/1.2 var(--mono);letter-spacing:-1px;margin:8px 0 3px}
.kpi-val span{font-size:28px;font-weight:800;color:var(--gray);letter-spacing:0}
.kpi-val .kpi-status{font:400 16px "Noto Sans SC","DengXian",var(--sans);color:inherit;vertical-align:middle}
.kpi-sub{font-size:11px;color:var(--muted)}

.sec-head{display:flex;align-items:center;justify-content:space-between;gap:12px;margin:0 0 10px;flex-wrap:wrap}
.sec-head h2{margin:0;font-size:15px}
.sec-meta{font-size:11px;color:var(--muted);display:flex;align-items:center;gap:8px;flex-wrap:wrap}

.providers-grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(340px,1fr));gap:12px;margin-bottom:26px}
.card{background:var(--paper);border:1px solid var(--border);border-radius:5px;padding:15px 16px;display:flex;flex-direction:column}
.card-top{display:flex;align-items:flex-start;justify-content:space-between;gap:10px;margin-bottom:12px}
.card-title{font-weight:700;font-size:14px}
.card-sub{font:11px var(--mono);color:var(--muted);margin-top:2px}
.badge{display:inline-flex;align-items:center;gap:5px;font:600 11px var(--sans);white-space:nowrap}
.badge.good{color:var(--green)}
.badge.warn{color:var(--red)}
.badge.muted{color:var(--muted)}
.badge .dot{width:6px;height:6px}

.quota-block{margin:10px 0 12px;padding:10px 11px;background:var(--warm);border:1px solid var(--border);border-radius:4px}
.quota-row{margin-bottom:8px}
.quota-row:last-child{margin-bottom:0}
.quota-hdr{display:flex;justify-content:space-between;align-items:baseline;font-size:11px;color:var(--muted);gap:10px}
.quota-hdr span{min-width:0;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.quota-hdr strong{font:600 11px var(--mono);color:var(--ink);white-space:nowrap;flex-shrink:0}
.quota-specs{display:flex;flex-wrap:wrap;gap:4px;margin-top:4px}
.quota-spec-pill{font:10px var(--mono);color:var(--muted);background:#efeae0;border:1px solid var(--border);border-radius:3px;padding:1px 5px}
.bar{height:7px;background:#E2DED4;border-radius:2px;overflow:hidden;margin:5px 0 3px}
.bar-fill{height:100%;background:var(--ink)}
.bar-fill.low{background:var(--orange)}
.quota-foot{display:flex;justify-content:space-between;font:10px var(--mono);color:var(--muted)}

.spec-list{display:grid;gap:6px;margin:10px 0 12px}
.spec-item{
  display:flex;align-items:center;justify-content:space-between;gap:8px;
  padding:8px 10px;border:1px solid var(--border);border-radius:4px;background:#fffdf9;font-size:12px;
}
.spec-item code{font:600 11px var(--mono)}
.spec-meta{font:10px var(--mono);color:var(--muted)}
.card-actions{display:flex;align-items:center;justify-content:space-between;gap:8px;border-top:1px solid var(--border);margin-top:auto;padding-top:10px}

.pool-badge{font:600 10px var(--mono);padding:1px 6px;border-radius:3px;border:1px solid #CFC9BC;background:#EAE5DA;color:var(--ink);white-space:nowrap}
.pool-chip{font:500 10px var(--mono);padding:1px 6px;border-radius:3px;border:1px solid var(--border);background:var(--paper);color:var(--muted)}
.pool-chip.st-idle{background:#E4F0E9;border-color:#B4D3C0;color:#1F4E37}
.pool-chip.st-busy{background:#FBF0D9;border-color:#E3C58A;color:#6B4A0F}
.pool-chip.st-constrained{background:#F7E3DE;border-color:#DFB0A3;color:#7D2F1E}
.pool-chip.st-offline{background:#EAE7DF;border-color:#D2CEC4;color:#5B6068}

.matrix-legend{display:flex;align-items:center;gap:10px;flex-wrap:wrap;font-size:11px;color:var(--muted)}
.legend-item{display:inline-flex;align-items:center;gap:5px}
.legend-swatch{width:11px;height:11px;border-radius:3px;border:1px solid transparent;display:inline-block}
.matrix-groups{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:12px;align-items:stretch}
.os-group{background:var(--paper);border:1px solid var(--border);border-radius:5px;padding:13px 14px;display:flex;flex-direction:column}
.os-head{display:flex;align-items:center;justify-content:space-between;gap:8px;flex-wrap:wrap;margin-bottom:10px;padding-bottom:8px;border-bottom:1px solid #ECE8DF}
.os-title{font-weight:700;font-size:13px;display:flex;align-items:center;gap:6px}
.os-stats{display:flex;align-items:center;gap:7px;flex-wrap:wrap;font:10px var(--mono);color:var(--muted)}
.os-stats b{color:var(--ink);font-weight:600}
.runner-matrix{display:grid;grid-template-columns:repeat(auto-fill,minmax(94px,1fr));gap:7px;align-content:start}
.runner-tile{
  height:58px;padding:6px 8px;border-radius:5px;border:1px solid transparent;
  display:flex;flex-direction:column;justify-content:space-between;text-align:left;
  font-family:var(--sans);transition:border-color .15s,filter .15s;
}
.runner-tile:hover{filter:brightness(.97)}
.tile-top{display:flex;align-items:center;justify-content:space-between;gap:4px;font-size:11px;font-weight:700;line-height:1.2;white-space:nowrap;overflow:hidden}
.tile-vendor{overflow:hidden;text-overflow:ellipsis}
.tile-idx{font:600 10px var(--mono);opacity:.85;flex:none}
.tile-arch{font:600 10px var(--mono);letter-spacing:.4px;opacity:.9}

.st-idle{background:#E4F0E9;border-color:#B4D3C0;color:#1F4E37}
.st-busy{background:#FBF0D9;border-color:#E3C58A;color:#6B4A0F}
.st-creating, .pool-chip.st-creating{background:#E4ECF8;border-color:#B4C7E6;color:#29496F}
.st-releasing, .pool-chip.st-releasing{background:#eee6f7;border-color:#d2c0e3;color:#563d73}
.st-constrained{background:#F7E3DE;border-color:#DFB0A3;color:#7D2F1E}
.st-offline{background:#EAE7DF;border-color:#D2CEC4;color:#5B6068}

.detail-grid{display:grid;grid-template-columns:120px 1fr;gap:8px 12px;font-size:12px}
.detail-grid dt{color:var(--muted);font-weight:600}
.detail-grid dd{margin:0;word-break:break-all}
.detail-grid code{font:600 11px var(--mono)}

.panel{background:var(--paper);border:1px solid var(--border);border-radius:5px;overflow:hidden}
.panel-head{display:flex;align-items:center;justify-content:space-between;gap:10px;padding:12px 16px;border-bottom:1px solid var(--border);flex-wrap:wrap}
.panel-head h3{margin:0;font-size:13px}
.panel-body{padding:14px 16px}
.filters{display:flex;align-items:center;gap:8px;flex-wrap:wrap}
.input,select,textarea{
  background:var(--paper);border:1px solid var(--border);border-radius:4px;
  padding:7px 10px;font-size:12px;min-width:0;
}
.input:focus,select:focus,textarea:focus{border-color:var(--ink)}
table{width:100%;border-collapse:collapse;text-align:left;font-size:12px;overflow-wrap:anywhere}
th{background:var(--surface);color:var(--muted);font:600 10px var(--mono);letter-spacing:.4px}
th,td{padding:10px 14px;border-bottom:1px solid var(--border)}
tbody tr:last-child td{border-bottom:0}
tbody tr:hover{background:#F6F3EB}
.tag{font:10px var(--mono);border:1px solid var(--border);background:var(--warm);padding:2px 6px;border-radius:3px;display:inline-block;margin:1px 3px 1px 0}
.empty{padding:26px 16px;text-align:center;color:var(--muted);font-size:12px}

.lower-grid{display:grid;grid-template-columns:minmax(0,1.65fr) minmax(0,1fr);gap:12px;margin-top:24px;align-items:stretch}

.resource-card-list{flex:1;min-height:0;overflow-y:auto;display:grid;align-content:start;gap:6px;padding:8px}
.resource-card{display:grid;align-content:space-between;min-height:94px;border:1px solid var(--border);border-radius:8px;padding:6px 10px;background:var(--paper);min-width:0}
.resource-card-head{display:flex;justify-content:space-between;align-items:center;gap:8px}
.resource-card-title{font-size:13px;font-weight:650;line-height:18px;overflow-wrap:anywhere;min-width:0}
.resource-card-title a{color:inherit;text-decoration:underline;text-underline-offset:3px}
.resource-lifecycle{display:grid;grid-auto-flow:column;grid-auto-columns:minmax(0,1fr);flex:0 0 clamp(164px,46%,202px);overflow:hidden;min-width:0;border-radius:999px;border:1px solid var(--border);background:var(--warm)}
.resource-phase{display:flex;align-items:center;justify-content:center;padding:1px 2px;font-size:10px;line-height:15px;white-space:nowrap;font-weight:650}
.resource-phase+.resource-phase{border-left:1px solid var(--paper)}
.resource-phase[data-stage="upcoming"]{filter:saturate(0);opacity:.72}
.resource-phase[data-stage="past"]{opacity:.8}
.resource-phase[aria-current]:is(.st-creating,.st-busy,.st-idle,.st-releasing){animation:resource-phase-pulse 2s ease-in-out infinite}
@keyframes resource-phase-pulse{50%{background-color:color-mix(in srgb,currentColor 30%,var(--paper))}}
@media (prefers-reduced-motion:reduce){.resource-phase[aria-current]{animation:none}}
.resource-phase.st-released{background:#E9ECE9;color:#414F48}
.resource-phase.st-unknown{background:#F1EBDF;color:#5B6068}
.resource-phase.st-failed{background:#F7E3DE;color:#7D2F1E}
.resource-card-times dd{font-variant-numeric:tabular-nums}
.resource-card-facts{display:grid;grid-template-columns:minmax(0,1.65fr) minmax(0,.95fr) minmax(0,1.2fr);gap:4px 8px;margin:4px 0 0;font-size:12px;line-height:16px}
.resource-card-facts>div{display:flex;min-width:0;align-items:baseline;gap:5px}
.resource-card-facts dt{white-space:nowrap}
.resource-card-facts .resource-card-times{display:grid;justify-items:end;gap:1px;text-align:right}
.resource-card-times>div{display:flex;gap:5px;align-items:baseline}
.resource-card-facts dt,.resource-card-id{font-size:11px;color:var(--muted)}
.resource-card-facts dd{margin:0;min-width:0;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.resource-card-id{display:block;margin-top:3px;line-height:14px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}

@media (max-width:420px){
  .resource-card-facts{grid-template-columns:minmax(0,1.4fr) minmax(0,1fr)}
  .resource-card-facts>div:last-child{grid-column:1/-1;display:flex;justify-content:space-between;gap:8px}
}
.lower-grid>.panel{display:flex;flex-direction:column;height:380px}
.lower-grid .table-scroll{flex:1;min-height:0;overflow-y:auto}
.lower-grid thead th{position:sticky;top:0;z-index:1}
.logs{flex:1;min-height:0;display:flex;flex-direction:column;gap:9px;overflow-y:auto}
.log-row{display:grid;grid-template-columns:7px minmax(0,1fr) max-content;gap:9px;align-items:start;font-size:11px;padding-bottom:8px;border-bottom:1px solid #ECE8DF}
.log-row>div{overflow-wrap:anywhere}
.log-row:last-child{border-bottom:0;padding-bottom:0}
.log-row small{display:block;font:10px var(--mono);color:var(--muted);margin-top:2px}
.log-row time{font:10px var(--mono);color:var(--muted)}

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

@media(max-width:1024px){
  .kpis{grid-template-columns:repeat(2,minmax(0,1fr))}
  .matrix-groups{grid-template-columns:1fr}
  .lower-grid{grid-template-columns:minmax(0,1fr)}
  .settings-shell{grid-template-columns:1fr}
  .group-nav{display:flex;overflow-x:auto}
  .group-btn{flex:none;width:auto;min-width:160px}
}
@media(max-width:640px){
  .topbar{padding:0 14px}
  .brand-title{flex-wrap:wrap;gap:0 8px}
  .content{padding:18px 14px 32px}
  .view-pill{display:none}
  .kpis{grid-template-columns:1fr 1fr}
  th,td{padding-inline:8px}
}
</style>
</head>
<body>
<header class="topbar">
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
      <strong>CurioForge</strong>
      <small>RUNNERMELD</small>
      <span class="view-pill" id="view-pill">算力总览</span>
    </div>
  </div>
  <div class="top-actions">
    <span class="conn-pill" id="conn-pill"><span class="dot"></span>连接中</span>
    <button class="btn sm" id="btn-settings" type="button" title="打开设置"></button>
  </div>
</header>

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
  plus: '<path d="M12 5v14M5 12h14"/>',
  trash: '<path d="M3 6h18M8 6V4h8v2m-9 0 1 14h8l1-14"/>',
};
const ico = (name) => \`<svg class="ico" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">\${ICONS[name] || ""}</svg>\`;

let view = "observe";
let overview = null;
let overviewStale = false;
let archiveSnapshot = null;
let needsArchive = true;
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

function fmtTime(iso) {
  if (!iso) return "—";
  try {
    return new Date(iso).toLocaleString("zh-CN", { hour12: false });
  } catch {
    return String(iso);
  }
}

function fmtNum(n) {
  return Number.isFinite(Number(n)) ? Number(n).toLocaleString("en-US", { maximumFractionDigits: 2 }) : "—";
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

const archivedResource = (row) => row.archived === true;
const resourceKey = (row) => JSON.stringify([row.provider_id, row.resource_id]);

function mergeArchive(live, previous) {
  const rows = live.resources || [];
  const current = new Set(rows.map(resourceKey));
  const history = previous.resources.filter((row) => !current.has(resourceKey(row)))
    .slice(0, Math.max(0, 50 - rows.length));
  const visible = new Set(history.slice(0, Math.max(0, 30 - rows.length)).map(resourceKey));
  const liveSources = live.unavailable_sources || [];
  return {
    ...live,
    view_status: previous.unavailable.length ? "incomplete" : live.view_status,
    unavailable_sources: [...new Set([...liveSources, ...previous.unavailable])].sort(),
    resources: rows.concat(history),
    resource_jobs: (live.resource_jobs || []).concat(previous.jobs.filter((job) => visible.has(resourceKey(job)))),
    logs: previous.logs,
  };
}

const refreshOverview = singleFlightRefresh(async () => {
  const includeArchive = needsArchive || !archiveSnapshot;
  needsArchive = false;
  try {
    const next = await apiJson(includeArchive ? "/api/overview" : "/api/overview?scope=live",
      { signal: AbortSignal.timeout(30000) });
    if (includeArchive) {
      const resources = (next.resources || []).filter(archivedResource);
      const ids = new Set(resources.map(resourceKey));
      const unavailable = (next.unavailable_sources || []).filter((s) => s.endsWith(".history") || s === "logs");
      if (next.kernel_connected === false) unavailable.push("archive");
      archiveSnapshot = { resources, unavailable,
        jobs: (next.resource_jobs || []).filter((job) => ids.has(resourceKey(job))),
        logs: next.logs || [] };
      // A failed archive should not turn every following live hint into a
      // full scan. Terminal changes, reconnect and manual refresh can retry.
      overview = next;
    } else {
      if (next.view_status === "complete") {
        const activeKeys = new Set((next.resources || []).map(resourceKey));
        if ((overview?.resources || []).some((row) => !archivedResource(row) && !activeKeys.has(resourceKey(row)))) {
          // A known active resource disappeared. Repair history even if the
          // observer dropped its terminal hint.
          loadOverview(true).catch(() => {});
        }
      }
      overview = mergeArchive(next, archiveSnapshot);
    }
    overviewStale = false;
  } catch (err) {
    needsArchive ||= includeArchive;
    overviewStale = overview !== null;
    updateTopbar();
    if (view === "observe") {
      if (overview) renderObserve();
      else $("#content").innerHTML = '<div class="card empty" role="status">暂时无法加载运行总览</div>';
    }
    throw err;
  }
  updateTopbar();
  if (view === "observe") renderObserve();
});

function loadOverview(includeArchive = true) {
  needsArchive ||= includeArchive;
  return refreshOverview();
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
    pill.innerHTML = '<span class="dot"></span>状态未刷新';
  } else if (overview?.kernel_connected) {
    pill.className = "conn-pill ok";
    pill.innerHTML = '<span class="dot"></span>服务在线';
  } else {
    pill.className = "conn-pill warn";
    pill.innerHTML = '<span class="dot"></span>暂未连接';
  }
  const settingsButton = $("#btn-settings");
  const isSettingsView = view === "settings";
  settingsButton.classList.toggle("active-toggle", isSettingsView);
  settingsButton.innerHTML = isSettingsView
    ? ico("back") + "<span>返回总览</span>"
    : ico("settings") + "<span>设置</span>";
}

const MATRIX_LABELS = {
  idle: "空闲待命",
  busy: "执行中",
  creating: "创建中",
  releasing: "回收中",
  constrained: "并发受限",
  offline: "离线",
  unknown: "未知",
};

const DAEMON_LABELS = {
  online_idle: ["在线待命", "good"],
  online_busy: ["执行中", "good"],
  constrained: ["并发受限", "warn"],
  starting: ["启动中", "warn"],
  draining: ["排空中", "warn"],
  offline_supply: ["供给下线", "muted"],
  offline: ["已停用", "muted"],
  error: ["异常", "warn"],
};

const RES_LABELS = {
  ready: ["就绪", "good"],
  creating: ["创建中", "warn"],
  starting: ["启动中", "warn"],
  stopping: ["停机中", "muted"],
  stopped: ["已停机", "muted"],
  releasing: ["释放中", "muted"],
  released: ["已释放", "muted"],
  failed: ["失败", "warn"],
  uncertain: ["待对账", "warn"],
};

function badge(label, cls) {
  return \`<span class="badge \${cls || "muted"}"><span class="dot"></span>\${esc(label)}</span>\`;
}

const PROVIDER_STATUS_TEXT = {
  ready:"可提供算力", degraded:"部分功能不可用", disabled:"已停用",
  unconfigured:"待配置", blocked:"暂不可用", offline:"离线", error:"异常"
};
const QUOTA_UNITS = {minute:"分钟", credit:"点", core_hour:"核时", slot:"个"};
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
const RUN_STATE_TEXT = {running:"运行中", exited:"已退出", reserved:"待启动", registering:"注册中",
  never_started:"未启动", requesting:"准备中", executing:"已分配", releasing:"回收中",
  uncertain:"待确认", unresolved_uncertain:"待确认"};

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

function operationCopy(log, level, providerMap) {
  const component = String(log.component || log.source_domain || "");
  const raw = String(log.message || log.msg || "");
  const source = raw.includes("provider_azure_pipelines") ? "Azure Pipelines"
    : providerMap.get(component)?.display_name || GROUP_TEXT[component]?.[0]
      || ({cluster:"运行器", web:"控制台", http_server:"控制台", settings_registry:"设置"})[component] || "服务";
  const severity = ({INFO:"信息", WARN:"提醒", WARNING:"提醒", ERROR:"错误", DEBUG:"调试"})[level] || "信息";
  let message;
  if (/web HTTP server listening/i.test(raw)) message = "控制台已就绪";
  else if (/Registered declarative settings schema|Registered cluster settings schema/i.test(raw)) message = "设置已可用";
  else if (/Provider .+ registered with cluster/i.test(raw)) message = "云厂商已接入";
  else if (/Gitea authority snapshot failed/i.test(raw)) message = "暂时无法获取 Gitea 任务状态";
  else if (/webhook.+(fail|reject)|(?:fail|reject).+webhook/i.test(raw)) message = "未能接收 Gitea 任务通知";
  else message = level === "ERROR" ? "操作失败，请检查连接和设置"
    : level === "WARN" || level === "WARNING" ? "部分状态未能确认" : "收到一条运行记录";
  return {source, severity, message};
}

function renderQuotaDimensions(provider, runners) {
  const quota = provider?.quota;
  const dims = Array.isArray(quota?.dimensions) ? quota.dimensions : [];
  const pools = Array.isArray(provider?.shared_pools) ? provider.shared_pools : [];

  const specState = (sid) => {
    const list = (runners || []).filter((r) => r.provider_id === provider.provider_id && r.spec_id === sid);
    const states = list.map(normalizeMatrixState);
    if (states.includes("busy")) return "busy";
    if (states.includes("creating")) return "creating";
    if (states.includes("releasing")) return "releasing";
    if (states.includes("constrained")) return "constrained";
    if (states.includes("idle")) return "idle";
    return "offline";
  };

  if (!dims.length) {
    const label = quota?.label || "配额状态";
    const status = ({authoritative:"已获取", unavailable:"暂不可用", unconfigured:"待配置"})[quota?.status]
      || (quota?.label ? "暂未获取" : "待确认");
    return \`<div class="quota-block"><div class="quota-hdr"><span>\${esc(label)}</span><strong>\${esc(status)}</strong></div></div>\`;
  }
  return \`<div class="quota-block">\${dims.map((d, idx) => {
    const shown = {...d, ...d.display};
    const limit = Number(d.limit || 0);
    const used = Number(d.used || 0);
    const occupied = Number.isFinite(shown.occupied_percent) ? shown.occupied_percent : limit > 0 ? used / limit * 100 : 0;
    const pct = Math.min(100, Math.max(0, occupied));
    const low = Number.isFinite(d.remaining) && Number.isFinite(d.soft_limit_remaining)
      && d.remaining <= d.soft_limit_remaining;
    const boundSpecs = Array.isArray(shown.spec_ids) && shown.spec_ids.length ? shown.spec_ids
      : d.scope === "spec" && d.spec_id ? [d.spec_id] : [];
    const pool = boundSpecs.length
      ? pools.find(p => boundSpecs.some(id => p.spec_ids?.includes(id)))
      : idx === 0 ? pools[0] : null;
    const poolSpecSet = new Set(pool?.spec_ids || []);
    const poolOccupied = Number(pool?.active || 0) + Number(pool?.reserved || 0);
    const poolPill = pool
      ? \`<span class="pool-badge" title="\${esc(pool.name || pool.pool_id)}">共享并发 \${poolOccupied}/\${Number(pool.limit || 0)}</span>\`
      : "";
    const specPills = boundSpecs.map((s) => {
      if (poolSpecSet.has(s)) {
        const st = specState(s);
        return \`<span class="pool-chip st-\${st}" title="\${esc(s)}：\${esc(MATRIX_LABELS[st])}">\${esc(s)}</span>\`;
      }
      return \`<span class="quota-spec-pill">\${esc(s)}</span>\`;
    }).join("");
    const specsRow = (poolPill || specPills)
      ? \`<div class="quota-specs">\${poolPill}\${specPills}</div>\`
      : "";
    const reset = "重置 " + (d.reset_at?.slice(0, 10) || d.reset_date || "—");
    const usageNote = shown.note || (Number.isFinite(d.used) ? "已用 " + fmtNum(d.used) : "");
    const balance = Number.isFinite(shown.remaining) && Number.isFinite(shown.limit)
      ? "剩余 " + fmtNum(shown.remaining) + " / " + fmtNum(shown.limit) + " " + (QUOTA_UNITS[shown.unit] || "")
      : "暂未获取";
    return \`<div class="quota-row">
      <div class="quota-hdr"><span>\${esc(d.label || "使用额度")}</span><strong>\${esc(balance)}</strong></div>
      \${specsRow}
      <div class="bar"><div class="bar-fill \${low ? "low" : ""}" style="width:\${pct}%"></div></div>
      <div class="quota-foot"><span>\${esc(usageNote)}</span><span>\${esc(reset)}</span></div>
    </div>\`;
  }).join("")}</div>\`;
}

function vendorShortLabel(providerId, displayName) {
  const slug = String(providerId || "").replace(/^provider_/, "");
  if (slug === "azure_pipelines") return "AZURE";
  if (slug === "local") return "LOCAL";
  if (slug) return slug.replace(/_/g, "-").toUpperCase();
  return String(displayName || "VENDOR").slice(0, 10).toUpperCase();
}

function normalizeMatrixState(r) {
  const ms = String(r?.matrix_state || "").toLowerCase();
  if (ms === "idle" || ms === "busy" || ms === "creating" || ms === "releasing" || ms === "constrained" || ms === "offline" || ms === "unknown") return ms;
  return "unknown";
}

function computeEffectiveCapacity(providers) {
  let total = 0;
  for (const p of providers) {
    if (!p.enabled) continue;
    const healthySpecs = (p.specs || []).filter((s) => s.enabled && s.allocatable);
    const pooledSpecIds = new Set();
    for (const pool of p.shared_pools || []) {
      const specIds = Array.isArray(pool.spec_ids) ? pool.spec_ids : [];
      let sumInPool = 0;
      for (const s of healthySpecs) {
        if (specIds.includes(s.spec_id)) {
          pooledSpecIds.add(s.spec_id);
          sumInPool += Number(s.capacity || 0);
        }
      }
      if (sumInPool > 0) {
        total += Math.min(sumInPool, Number(pool.limit || 0));
      }
    }
    for (const s of healthySpecs) {
      if (!pooledSpecIds.has(s.spec_id)) {
        total += Number(s.capacity || 0);
      }
    }
  }
  return total;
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

// Placeholder slots describe capacity, not a particular resource.
function resourcePhase(resource, runner) {
  if (resource.state === "released") return "released";
  if (runner && runner.spec_id === resource.spec_id) return normalizeMatrixState(runner);
  if (["creating", "starting"].includes(resource.state)) return "creating";
  if (["stopping", "stopped", "releasing"].includes(resource.state)) return "releasing";
  return resource.state === "failed" ? "failed" : "unknown";
}

function resourceLifecycle(phase) {
  const labels = { ...MATRIX_LABELS, released: "已释放", failed: "失败" };
  const phases = ["creating", phase === "idle" ? "idle" : "busy", "releasing", "released"];
  const currentIndex = phases.indexOf(phase);
  const segments = (currentIndex >= 0 ? phases : [phase]).map((step) =>
    \`<span class="resource-phase st-\${step}"\${step === phase ? ' aria-current="step"' : phases.indexOf(step) > currentIndex ? ' data-stage="upcoming"' : ' data-stage="past"'}>\${esc(labels[step])}</span>\`);
  return \`<div class="resource-lifecycle" role="group" aria-label="当前状态：\${esc(labels[phase])}">\${segments.join("")}</div>\`;
}

function tickingDuration(start, now) {
  return Number.isFinite(start) && start > 0 ? Math.max(0, now - start) : null;
}

function updateResourceClocks(now = Date.now()) {
  document.querySelectorAll("[data-resource-started]").forEach((node) => {
    node.textContent = resourceDuration(tickingDuration(Number(node.dataset.resourceStarted), now));
  });
}

function resourceCards(resources, overview, providerMap, incomplete) {
  if (!resources.length) return '<div class="empty">' +
    (incomplete ? '暂时无法获取计算资源' : '暂无计算资源记录') + '</div>';
  const key = (row) => JSON.stringify([row.provider_id, row.resource_id]);
  const jobs = new Map((overview.resource_jobs || []).map((row) => [key(row), row]));
  const allocationKey = (provider, allocation) => JSON.stringify([provider, allocation]);
  const runners = new Map((overview.cluster?.online ?
    (overview.cluster.matrix_slots ?? overview.cluster.runners ?? []) : [])
    .filter((row) => !row.slot_only && row.active_allocation_id)
    .map((row) => [allocationKey(row.provider_id, row.active_allocation_id), row]));
  const now = Date.now();
  return resources.slice(0, 30).map((resource) => {
    const job = jobs.get(key(resource));
    const provider = providerMap.get(resource.provider_id);
    const spec = provider?.specs?.find((s) => s.spec_id === resource.spec_id);
    const platform = [spec?.os, spec?.arch && String(spec.arch).toUpperCase()]
      .filter((value) => value && value !== "unknown" && value !== "UNKNOWN").join(" / ");
    const title = job?.name || (job ? "任务 #" + job.job_id :
      overview.resource_jobs_status === "unavailable" ? "任务信息暂不可用" : "暂无已确认的任务");
    const href = resourceJobUrl(job?.url);
    const titleHtml = href ? \`<a href="\${esc(href)}" target="_blank" rel="noopener noreferrer">\${esc(title)}</a>\` : esc(title);
    const phase = resourcePhase(resource, runners.get(allocationKey(resource.provider_id, resource.client_ref)));
    const terminal = ["released", "failed"].includes(resource.state);
    const began = job?.started_at_ms;
    const taskElapsed = tickingDuration(began, now);
    const jobLive = !resource.last_known && job?.status === "in_progress" && !terminal && taskElapsed !== null;
    const time = resourceDuration(jobLive ? taskElapsed : job?.duration_ms);
    const providerDuration = resource.compute_usage?.duration_ms;
    const hasProviderDuration = Number.isFinite(providerDuration) && providerDuration >= 0;
    const createdAt = Date.parse(resource.created_at);
    const creationElapsed = tickingDuration(createdAt, now);
    const cardLive = !resource.last_known && !terminal && !hasProviderDuration && creationElapsed !== null;
    const cloudTime = resource.state === "released" && !hasProviderDuration ? "待确认" :
      resourceDuration(hasProviderDuration ? providerDuration : cardLive ? creationElapsed : null);
    const runner = job?.runner_id ? "#" + job.runner_id : job?.runner_name || "—";
    return \`<article class="resource-card">
      <div class="resource-card-head"><div class="resource-card-title">\${titleHtml}</div>\${resourceLifecycle(phase)}</div>
      \${resource.last_known ? '<div role="status">厂商域未在线，显示最后确认的记录。'
        + (resource.updated_at ? '记录时间：' + esc(fmtTime(resource.updated_at)) + '。' : '')
        + (resource.cleanup_pending ? '运行器身份待清理。' : '') + '</div>' : ""}
      <dl class="resource-card-facts">
        <div><dt>运行器</dt><dd title="\${esc(job?.runner_name || runner)}">\${esc(runner)}</dd></div>
        <div><dt>架构</dt><dd title="\${esc(platform || resource.spec_id || "—")}">\${esc(platform || resource.spec_id || "—")}</dd></div>
        <div class="resource-card-times">
          <div><dt title="\${cardLive ? '从资源创建开始计时，包含创建及回收等待，不等于云占用时间' : '云厂商记录的资源占用时间，不含排队，也不代表费用'}">\${cardLive ? "已用时" : "云占用"}</dt><dd\${cardLive ? ' data-resource-started="' + createdAt + '"' : ''}>\${esc(cloudTime)}</dd></div>
          <div><dt>任务执行</dt><dd\${jobLive ? ' data-resource-started="' + began + '"' : ''}>\${esc(time)}</dd></div>
        </div>
      </dl>
      <code class="resource-card-id">\${esc(provider?.display_name || "云厂商")} · \${esc(resource.spec_id || "规格待确认")}</code>
    </article>\`;
  }).join("");
}

function renderObserve() {
  const o = overview || { providers: [], resources: [], logs: [], cluster: { runners: [], allocations: [] } };
  const incomplete = o.view_status === "incomplete";
  const unavailable = o.unavailable_sources ?? [];
  const supplyUnavailable = unavailable.some((name) => name === "runtime" || name.startsWith("cluster.supply.") || /[.]meta$|[.]specs$/.test(name) && name.startsWith("provider_"));
  const matrixUnavailable = !o.cluster?.online || unavailable.includes("cluster.matrix");
  const resourcesUnavailable = o.active_resource_count === null;
  const supplyNumber = (n) => supplyUnavailable ? "?" : n;
  const matrixNumber = (n) => matrixUnavailable ? "?" : n;
  const resourceNumber = (n) => resourcesUnavailable ? "?" : n;
  const gitea = o.cluster?.gitea_setup;
  const giteaDiagnostic = gitea?.diagnostic
    ? GITEA_SETUP_HELP[gitea.diagnostic] || "接入未完成，请检查连接和任务通知地址。" : "";
  const providers = (o.providers || []).filter((p) => p.online);
  const providerMap = new Map(providers.map((p) => [p.provider_id, p]));
  const clusterOnline = Boolean(o.cluster?.online);
  const runners = clusterOnline ? (o.cluster?.runners || []) : [];
  const matrixSlots = clusterOnline ? (o.cluster?.matrix_slots ?? runners) : [];
  const cleanupCount = o.cluster?.cleanup_obligations?.length ?? 0;
  const resources = o.resources || [];

  const allSpecs = providers.flatMap((p) => (p.specs || []).map((s) => ({ ...s, _provider_enabled: p.enabled })));
  const healthySpecs = allSpecs.filter((s) => s._provider_enabled && s.enabled && s.allocatable).length;
  const targetRunners = allSpecs.reduce((a, s) => a + Number(s.capacity || 0), 0);
  const effectiveCap = computeEffectiveCapacity(providers);
  const idleRunners = runners.filter((r) => normalizeMatrixState(r) === "idle").length;
  const busyRunners = runners.filter((r) => normalizeMatrixState(r) === "busy").length;
  const constrainedRunners = runners.filter((r) => normalizeMatrixState(r) === "constrained").length;
  const activeResources = o.active_resource_count ?? "?";
  const releasingResources = resources.filter((r) => ["stopping", "releasing"].includes(r.state)).length;
  const runningDaemons = runners.filter((r) => r.daemon_state === "running").length;
  const uncertainResources = resources.filter((r) => r.state === "uncertain").length;

  const osSections = [
    { key: "linux", label: "Linux" },
    { key: "windows", label: "Windows" },
    { key: "macos", label: "macOS" },
  ];
  const knownOs = new Set(osSections.map((s) => s.key));
  if (matrixSlots.some((r) => !knownOs.has(String(r.os || "").toLowerCase())))
    osSections.push({ key: "unknown", label: "平台未知" });

  const archRank = (a) => (String(a || "").toLowerCase() === "x64" ? 0 : 1);

  $("#content").innerHTML = \`
    <div class="page-head">
      <div>
        <div class="eyebrow">RUNNERMELD</div>
        <h1>算力与任务总览</h1>
        <p>查看可用算力、运行器状态和任务用时。</p>
      </div>
      <div class="timestamp">更新时间<b>\${esc(fmtTime(o.observed_at))}</b></div>
    </div>

    \${overviewStale ? '<div class="card empty" role="status" data-view-status="stale">刷新失败，以下为上次读取的状态。</div>' : ""}
    \${incomplete ? '<div class="card empty" role="status" data-view-status="incomplete">部分状态暂未获取，问号不代表没有资源。</div>' : ""}
    \${cleanupCount ? '<div role="status">有 ' + cleanupCount + ' 个运行器身份待清理。</div>' : ""}
    <section class="kpis">
      <div class="kpi"><div class="kpi-top">可用规格 / 全部规格</div><div class="kpi-val">\${supplyNumber(healthySpecs)}<span> / \${supplyNumber(allSpecs.length)}</span></div><div class="kpi-sub">跨 \${providers.length} 个在线厂商 · 最多同时运行 \${supplyNumber(effectiveCap)}</div></div>
      <div class="kpi"><div class="kpi-top">运行器（当前 / 目标）</div><div class="kpi-val">\${matrixNumber(runners.length)}<span> / \${supplyNumber(targetRunners)}</span></div><div class="kpi-sub">空闲 \${matrixNumber(idleRunners)} · 执行中 \${matrixNumber(busyRunners)} · 受限 \${matrixNumber(constrainedRunners)}</div></div>
      <div class="kpi"><div class="kpi-top">在用资源 / 已启动运行器</div><div class="kpi-val">\${activeResources}<span> / \${matrixNumber(runningDaemons)}</span></div><div class="kpi-sub">正在回收 \${resourceNumber(releasingResources)} · 状态待确认 \${resourceNumber(uncertainResources)}</div></div>
      <div class="kpi"><div class="kpi-top">Gitea 接入</div><div class="kpi-val"><span class="kpi-status">\${!clusterOnline ? "待确认" : o.cluster?.gitea_url ? "已配置" : "未配置"}</span></div><div class="kpi-sub">\${esc(clusterOnline ? (o.cluster?.gitea_url || "在设置中配置 Gitea 地址") : "暂时无法读取连接设置")}</div>
        \${clusterOnline && gitea ? \`<div class="kpi-sub">注册令牌：\${esc(REG_TEXT[gitea.registration] || "待确认")} · 任务通知：\${esc(REG_TEXT[gitea.webhook] || "待确认")}</div>
          \${giteaDiagnostic ? \`<div class="kpi-sub">\${esc(giteaDiagnostic)}</div>\` : ""}\` : ""}
      </div>
    </section>

    <div class="sec-head">
      <h2>云厂商与可用额度</h2>
      <div class="sec-meta">
        <span>额度和并发上限按厂商分别显示。</span>
      </div>
    </div>
    <section class="providers-grid">
      \${providers.length ? providers.map((p) => \`
        <article class="card">
          <div class="card-top">
            <div>
              <div class="card-title">\${esc(p.display_name)}</div>
              <div class="card-sub">\${esc(p.online ? "服务在线" : "服务离线")}</div>
            </div>
            \${p.status === "unknown" ? badge("状态未知", "warn") : !p.enabled ? badge("已停用", "muted") : badge(PROVIDER_STATUS_TEXT[p.status] || "暂不可用", p.status === "ready" ? "good" : "warn")}
          </div>
          \${renderQuotaDimensions(p, matrixSlots)}
          <div class="spec-list">
            \${(p.specs || []).length ? p.specs.map((s) => \`
              <div class="spec-item">
                <div>
                  <code>\${esc(s.spec_id)}</code>
                  <div class="spec-meta">并发目标 \${fmtNum(s.capacity)} · 活跃 \${fmtNum(s.active_count || 0)} · \${esc(({ephemeral:"按需启动", persistent:"常驻"})[s.lifecycle_mode] || "方式待确认")}</div>
                </div>
                <div style="display:flex;align-items:center;gap:8px">
                  \${s.enabled && s.allocatable ? badge("可分配", "good") : badge(!s.enabled ? "已停用" : s.supply_stage === "blocked" ? "暂不可用" : "不可分配", "warn")}
                  <input type="checkbox" class="switch" data-spec-toggle="\${esc(p.provider_id)}|\${esc(s.spec_id)}" \${s.enabled ? "checked" : ""} aria-label="启用或停用此规格">
                </div>
              </div>
            \`).join("") : p.specs_status === "unknown" ? '<div class="empty">暂时无法获取规格</div>' : '<div class="empty" style="padding:12px">暂无规格</div>'}
          </div>
          <div class="card-actions">
            <button class="btn sm" type="button" data-provider-reconcile="\${esc(p.provider_id)}">\${ico("refresh")}刷新额度与状态</button>
            <button class="btn sm" type="button" data-open-domain-settings="\${esc(p.provider_id)}">\${ico("settings")}厂商设置</button>
          </div>
        </article>
      \`).join("") : incomplete ? '<div class="empty">暂时无法获取厂商状态</div>' : '<div class="card empty">暂无在线厂商</div>'}
    </section>

    \${clusterOnline ? \`
    <div class="sec-head">
      <h2>运行器槽位</h2>
      <div class="filters">
        <div class="matrix-legend">
          <span class="legend-item"><i class="legend-swatch st-idle"></i>空闲待命</span>
          <span class="legend-item"><i class="legend-swatch st-busy"></i>执行中</span>
          <span class="legend-item"><i class="legend-swatch st-creating"></i>创建中</span>
          <span class="legend-item"><i class="legend-swatch st-releasing"></i>回收中</span>
          <span class="legend-item"><i class="legend-swatch st-constrained"></i>并发受限</span>
          <span class="legend-item"><i class="legend-swatch st-offline"></i>离线</span>
        </div>
        <button class="btn sm" type="button" id="btn-cluster-reconcile">\${ico("refresh")}检查运行器状态</button>
      </div>
    </div>
    <section class="matrix-groups">
      \${osSections.map((sec) => {
        const list = matrixSlots
          .filter((r) => {
            const os = String(r.os || "").toLowerCase();
            return knownOs.has(os) ? os === sec.key : sec.key === "unknown";
          })
          .sort((a, b) =>
            archRank(a.arch) - archRank(b.arch) ||
            String(a.provider_id || "").localeCompare(String(b.provider_id || "")) ||
            Number(a.index || 0) - Number(b.index || 0) ||
            String(a.runner_id || "").localeCompare(String(b.runner_id || ""))
          );
        const cIdle = list.filter((r) => normalizeMatrixState(r) === "idle").length;
        const cBusy = list.filter((r) => normalizeMatrixState(r) === "busy").length;
        const cCon = list.filter((r) => normalizeMatrixState(r) === "constrained").length;
        const cOff = list.filter((r) => normalizeMatrixState(r) === "offline").length;
        const cCreating = list.filter((r) => normalizeMatrixState(r) === "creating").length;
        const cReleasing = list.filter((r) => normalizeMatrixState(r) === "releasing").length;
        const cUnknown = list.length - cIdle - cBusy - cCon - cOff - cCreating - cReleasing;
        return \`<div class="os-group">
          <div class="os-head">
            <div class="os-title">\${esc(sec.label)}</div>
            <div class="os-stats">
              <span>总数 <b>\${list.length}</b></span>
              <span>空闲 <b>\${cIdle}</b></span>
              <span>执行中 <b>\${cBusy}</b></span>
              \${cCreating ? \`<span>创建中 <b>\${cCreating}</b></span>\` : ""}
              \${cReleasing ? \`<span>回收中 <b>\${cReleasing}</b></span>\` : ""}
              <span>受限 <b>\${cCon}</b></span>
              <span>离线 <b>\${cOff}</b></span>
              \${cUnknown ? \`<span>未知 <b>\${cUnknown}</b></span>\` : ""}
            </div>
          </div>
          \${list.length ? \`<div class="runner-matrix">\${list.map((r) => {
            const st = normalizeMatrixState(r);
            const p = providerMap.get(r.provider_id);
            const vendor = vendorShortLabel(r.provider_id, p?.display_name);
            const archText = String(r.arch || "x64").toUpperCase();
            const idxText = "#" + String(r.index || 1).padStart(2, "0");
            const tip = [
              r.slot_only ? "此槽位尚未启动运行器" : \`Runner ID: \${r.runner_id}\`,
              \`厂商: \${p?.display_name || r.provider_id}\`,
              \`规格: \${r.spec_id}\`,
              \`平台: \${sec.label} / \${archText}\`,
              \`状态: \${MATRIX_LABELS[st]}\`,
              r.constrained_reason ? \`受限原因: \${r.constrained_reason}\` : "",
            ].filter(Boolean).join("\\n");
            return \`<button type="button" class="runner-tile st-\${st}" data-runner-detail="\${esc(r.runner_id)}" title="\${esc(tip)}">
              <div class="tile-top"><span class="tile-vendor">\${esc(vendor)}</span><span class="tile-idx">\${esc(idxText)}</span></div>
              <div class="tile-arch">\${esc(archText)}</div>
            </button>\`;
          }).join("")}</div>\` : incomplete ? '<div class="empty">暂时无法获取运行器状态</div>' : '<div class="empty" style="padding:14px">此平台暂无运行器槽位</div>'}
        </div>\`;
      }).join("")}
    </section>
    \` : ""}

    <section class="lower-grid">
      <div class="panel">
        <div class="panel-head"><h3>计算资源与任务</h3><small class="sec-meta">\${resources.length} 条近期记录</small></div>
        <div class="resource-card-list">\${resourceCards(resources, o, providerMap, resourcesUnavailable)}</div>
      </div>

      <div class="panel">
        <div class="panel-head"><h3>运行动态</h3><small class="sec-meta">\${(o.logs || []).length} 条</small></div>
        <div class="panel-body logs">
          \${(o.logs || []).length ? o.logs.map((l) => {
            const lvl = String(l.level || "INFO").toUpperCase();
            const dotColor = lvl === "ERROR" ? "var(--red)" : (lvl === "WARN" || lvl === "WARNING") ? "var(--orange)" : "var(--gray)";
            const event = operationCopy(l, lvl, providerMap);
            const tsText = typeof l.ts === "number" && Number.isFinite(l.ts)
              ? new Date(l.ts * 1000).toTimeString().slice(0, 8)
              : String(l.timestamp || "").slice(11, 19);
            return \`
            <div class="log-row">
              <span class="dot" style="margin-top:6px;color:\${dotColor}"></span>
              <div>\${esc(event.message)}<small>\${esc(event.source)} · \${esc(event.severity)}</small></div>
              <time>\${esc(tsText)}</time>
            </div>
          \`;
          }).join("") : '<div class="empty">暂无运行动态</div>'}
        </div>
      </div>
    </section>

    <footer class="footer">
      <span>CURIOFORGE · RUNNERMELD</span>
      <span>按需启用云端运行器</span>
    </footer>
  \`;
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

function openRunnerDetailModal(runnerId) {
  const runners = overview?.cluster?.matrix_slots ?? overview?.cluster?.runners ?? [];
  const allocations = overview?.cluster?.allocations || [];
  const resources = overview?.resources || [];
  const providers = overview?.providers || [];

  const r = runners.find((x) => x.runner_id === runnerId);
  if (!r) return;
  const p = providers.find((x) => x.provider_id === r.provider_id);
  const alloc = r.active_allocation_id
    ? allocations.find((a) => a.allocation_id === r.active_allocation_id)
    : null;
  const res = alloc?.resource_id
    ? resources.find((x) => x.resource_id === alloc.resource_id)
    : null;
  const pool = r.pool_id
    ? (p?.shared_pools || []).find((pl) => pl.pool_id === r.pool_id)
    : null;
  const st = normalizeMatrixState(r);
  const [daemonLbl] = DAEMON_LABELS[r.daemon_state] || [RUN_STATE_TEXT[r.daemon_state] || "待确认"];

  const dlg = $("#modal");
  dlg.innerHTML = \`
    <div class="panel-head">
      <h3>运行器详情 · \${esc(r.slot_only ? r.spec_id : r.display_name || "运行器")}</h3>
      <button class="dlg-close" type="button" id="dlg-close">×</button>
    </div>
    <div class="panel-body">
      <dl class="detail-grid">
        <dt>可用状态</dt><dd><span class="pool-chip st-\${st}">\${esc(MATRIX_LABELS[st])}</span>\${r.constrained_reason ? \` <span style="color:var(--muted)">（\${esc(r.constrained_reason)}）</span>\` : ""}</dd>
        <dt>Gitea 运行器</dt><dd><code>\${esc(r.gitea_runner_name || "—")}</code> · \${esc(REG_TEXT[r.registration_state] || "—")}</dd>
        <dt>运行状态</dt><dd>\${esc(daemonLbl)}</dd>
        <dt>厂商与规格</dt><dd>\${esc(p?.display_name || r.provider_id)} / <code>\${esc(r.spec_id)}</code></dd>
        <dt>平台与架构</dt><dd>\${esc(String(r.os || "—").toUpperCase())} / \${esc(String(r.arch || "—").toUpperCase())}</dd>
        <dt>Gitea 标签</dt><dd>\${(r.labels || []).map((l) => \`<span class="tag">\${esc(l)}</span>\`).join("") || "—"}</dd>
        <dt>当前分配</dt><dd>\${alloc ? \`<code>\${esc(alloc.spec_id || r.spec_id)}</code>（\${esc(RUN_STATE_TEXT[alloc.session_phase] || "待确认")}）\` : "暂无计算资源分配"}</dd>
        <dt>关联计算资源</dt><dd>\${res ? \`<code>\${esc(res.spec_id || r.spec_id)}</code> · \${esc(RES_LABELS[res.state]?.[0] || "待确认")}\` : (alloc?.resource_id ? \`<code>\${esc(alloc.resource_id)}</code>\` : "—")}</dd>
        <dt>共享并发</dt><dd>\${pool ? \`\${esc(pool.name || pool.pool_id)}（\${Number(pool.active || 0) + Number(pool.reserved || 0)} / \${Number(pool.limit || 0)}）\` : "不受共享并发限制"}</dd>
        <dt>最近更新时间</dt><dd>\${esc(fmtTime(r.updated_at))}</dd>
        \${r.last_error ? \`<dt>最近错误</dt><dd style="color:var(--red)">\${esc(r.last_error)}</dd>\` : ""}
      </dl>
      <div style="display:flex;justify-content:flex-end;margin-top:16px">
        <button type="button" class="btn" id="dlg-cancel">关闭</button>
      </div>
    </div>
  \`;
  $("#dlg-close").onclick = () => dlg.close();
  $("#dlg-cancel").onclick = () => dlg.close();
  dlg.showModal();
}

$("#btn-settings").onclick = async () => {
  if (view === "observe") {
    view = "settings";
    updateTopbar();
    await loadSettings().catch((e) => toast(e.message));
  } else {
    if (dirty && !confirm("有未保存的修改，确定返回总览？")) return;
    dirty = false;
    view = "observe";
    updateTopbar();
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
    if (btn.dataset.openDomainSettings) {
      selectedDomain = btn.dataset.openDomainSettings;
      view = "settings";
      updateTopbar();
      await loadSettings().catch((err) => toast(err.message));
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
    if (btn.id === "btn-cluster-reconcile") {
      try {
        await apiJson("/api/cluster/reconcile", { method: "POST", body: "{}" });
        toast("运行器状态已更新");
        await loadOverview();
      } catch (err) { toast(err.message); }
      return;
    }
    if (btn.dataset.runnerDetail) {
      openRunnerDetailModal(btn.dataset.runnerDetail);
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

  const input = e.target.closest("input[type=checkbox]");
  if (input && input.dataset.specToggle) {
    const [pid, sid] = input.dataset.specToggle.split("|");
    try {
      await apiJson(\`/api/providers/\${encodeURIComponent(pid)}/enabled\`, {
        method: "POST",
        body: JSON.stringify({ spec_id: sid, enabled: input.checked }),
      });
      toast(\`\${input.checked ? "规格已启用" : "规格已停用"}\`);
      await loadOverview();
    } catch (err) {
      input.checked = !input.checked;
      toast(err.message);
    }
  }
});

// Connect SSE before the first read when possible. A fallback still loads the
// page if SSE is blocked; a later connection then closes that observation gap.
const es = new EventSource("/api/events");
const refreshVisible = (includeArchive = true) => {
  if (view === "observe") loadOverview(includeArchive).catch(() => {});
  else if (!dirty) loadSettings().catch(() => {});
};
const initialRead = setTimeout(refreshVisible, 1200);
es.addEventListener("connected", () => {
  clearTimeout(initialRead);
  refreshVisible();
});
es.addEventListener("invalidate", (event) => {
  let hint;
  try { hint = JSON.parse(event?.data || "null"); } catch {}
  // A reconnect or manual refresh includes both sections even if a
  // prior notification was lost. Unrecognized hints also refresh both.
  refreshVisible(hint?.include_archive !== false);
});
updateTopbar();
setInterval(updateResourceClocks, 1000);
</script>
</body>
</html>
`;
