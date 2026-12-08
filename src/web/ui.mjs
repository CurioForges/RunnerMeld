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
      <span class="view-pill" id="view-pill">资源观测</span>
    </div>
  </div>
  <div class="top-actions">
    <span class="conn-pill" id="conn-pill"><span class="dot"></span>连接中</span>
    <button class="btn sm" id="btn-settings" type="button" title="按域管理设置项"></button>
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
    throw new Error(body?.error?.message || \`请求失败 (\${res.status})\`);
  }
  return body;
}

async function loadOverview() {
  overview = await apiJson("/api/overview");
  updateTopbar();
  if (view === "observe") renderObserve();
}

async function loadSettings() {
  settingsData = await apiJson("/api/settings/groups");
  const groups = settingsData.groups || [];
  if (!selectedDomain || !groups.some((g) => g.domain_id === selectedDomain)) {
    selectedDomain = groups[0]?.domain_id || null;
  }
  resetDraftForSelected();
  if (view === "settings") renderSettings();
}

function resetDraftForSelected() {
  const g = (settingsData?.groups || []).find((x) => x.domain_id === selectedDomain);
  draftValues = g ? structuredClone(g.values || {}) : {};
  dirty = false;
}

function updateTopbar() {
  $("#view-pill").textContent = view === "observe" ? "资源观测" : "域设置";
  const pill = $("#conn-pill");
  if (overview?.kernel_connected) {
    pill.className = "conn-pill ok";
    pill.innerHTML = '<span class="dot"></span>内核在线';
  } else {
    pill.className = "conn-pill warn";
    pill.innerHTML = '<span class="dot"></span>等待域上线';
  }
  const settingsButton = $("#btn-settings");
  const isSettingsView = view === "settings";
  settingsButton.classList.toggle("active-toggle", isSettingsView);
  settingsButton.innerHTML = isSettingsView
    ? ico("back") + "<span>返回观测</span>"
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

function renderQuotaDimensions(provider, runners) {
  const quota = provider?.quota;
  const dims = quota?.dimensions || [];
  const pools = Array.isArray(provider?.shared_pools) ? provider.shared_pools : [];
  const primaryPool = pools[0] || null;
  const poolOccupied = primaryPool ? Number(primaryPool.active || 0) + Number(primaryPool.reserved || 0) : 0;
  const poolLimit = primaryPool ? Number(primaryPool.limit || 0) : 0;
  const poolSpecSet = new Set(Array.isArray(primaryPool?.spec_ids) ? primaryPool.spec_ids : []);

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
    return \`<div class="quota-block"><div class="quota-hdr"><span>配额状态</span><strong>\${esc(quota?.status || "unknown")}</strong></div></div>\`;
  }
  return \`<div class="quota-block">\${dims.map((d, idx) => {
    const limit = Number(d.limit || 0);
    const used = Number(d.used || 0);
    const pct = limit > 0 ? Math.min(100, (used / limit) * 100) : 0;
    const low = d.remaining !== undefined && d.soft_limit_remaining !== undefined && Number(d.remaining) <= Number(d.soft_limit_remaining);
    const boundSpecs = Array.isArray(d.spec_ids) && d.spec_ids.length
      ? d.spec_ids
      : d.scope === "spec" && d.spec_id
        ? [d.spec_id]
        : [];
    const poolPill = idx === 0 && primaryPool
      ? \`<span class="pool-badge" title="\${esc(primaryPool.name || primaryPool.pool_id)}">共享并发 \${poolOccupied}/\${poolLimit}</span>\`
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
    return \`<div class="quota-row">
      <div class="quota-hdr"><span>\${esc(d.name || "quota")}</span><strong>\${fmtNum(d.remaining)} / \${fmtNum(limit)} \${esc(d.unit || "")}</strong></div>
      \${specsRow}
      <div class="bar"><div class="bar-fill \${low ? "low" : ""}" style="width:\${pct}%"></div></div>
      <div class="quota-foot"><span>已用 \${fmtNum(used)}</span><span>重置 \${esc(d.reset_at ? d.reset_at.slice(0, 10) : "—")}</span></div>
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

function resourceCards(resources, overview, providerMap, incomplete) {
  if (!resources.length) return '<div class="empty">' +
    (incomplete ? '计算资源未核实' : '没有底层计算资源记录') + '</div>';
  const key = (row) => JSON.stringify([row.provider_id, row.resource_id]);
  const jobs = new Map((overview.resource_jobs || []).map((row) => [key(row), row]));
  return resources.slice(0, 30).map((resource) => {
    const job = jobs.get(key(resource));
    const provider = providerMap.get(resource.provider_id);
    const spec = provider?.specs?.find((s) => s.spec_id === resource.spec_id);
    const platform = [spec?.os, spec?.arch && String(spec.arch).toUpperCase()]
      .filter((value) => value && value !== "unknown" && value !== "UNKNOWN").join(" / ");
    const title = job?.name || (job ? "任务 #" + job.job_id :
      overview.resource_jobs_status === "unavailable" ? "任务信息暂不可用" : "未确认关联任务");
    const href = resourceJobUrl(job?.url);
    const titleHtml = href ? \`<a href="\${esc(href)}" target="_blank" rel="noopener noreferrer">\${esc(title)}</a>\` : esc(title);
    const [label, cls] = RES_LABELS[resource.state] || [resource.state || "unknown", "muted"];
    const began = Number.isFinite(job?.started_at_ms) && job.started_at_ms > 0 ? job.started_at_ms : null;
    const live = job?.status === "in_progress" && began !== null && ["ready", "starting"].includes(resource.state);
    const time = resourceDuration(live ? Math.max(0, Date.now() - began) : job?.duration_ms);
    const runner = job?.runner_name || (job?.runner_id ? "#" + job.runner_id : "—");
    return \`<article class="resource-card">
      <div class="resource-card-head"><div class="resource-card-title">\${titleHtml}</div>\${badge(label, cls)}</div>
      <dl class="resource-card-facts">
        <div><dt>运行器</dt><dd title="\${esc(runner)}">\${esc(runner)}</dd></div>
        <div><dt>架构</dt><dd title="\${esc(platform || resource.spec_id || "—")}">\${esc(platform || resource.spec_id || "—")}</dd></div>
        <div class="resource-card-times">
          <div><dt title="Azure 宿主作业占用时间，不含排队；不是账单扣费金额">云占用</dt><dd>\${esc(resourceDuration(resource.compute_usage?.duration_ms))}</dd></div>
          <div><dt>任务执行</dt><dd\${live ? ' data-resource-started="' + began + '"' : ''}>\${esc(time)}</dd></div>
        </div>
      </dl>
      <code class="resource-card-id">\${esc(provider?.display_name || resource.provider_id)} · \${esc(resource.resource_id)}</code>
    </article>\`;
  }).join("");
}

function renderObserve() {
  const o = overview || { providers: [], resources: [], logs: [], cluster: { runners: [], allocations: [] } };
  const incomplete = o.view_status === "incomplete";
  const kpiNumber = (n) => incomplete ? "?" : n;
  const providers = (o.providers || []).filter((p) => p.online);
  const providerMap = new Map(providers.map((p) => [p.provider_id, p]));
  const clusterOnline = Boolean(o.cluster?.online);
  const runners = clusterOnline ? (o.cluster?.runners || []) : [];
  const matrixSlots = clusterOnline ? (o.cluster?.matrix_slots ?? runners) : [];
  const allocations = clusterOnline ? (o.cluster?.allocations || []) : [];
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
        <div class="eyebrow">COMPUTE SUPPLY &amp; RUNNER AVAILABILITY</div>
        <h1>算力供给与运行器可用性观测</h1>
        <p>单一真相源直读 kernel.storage · Cluster 按厂商规格容量自动协调逻辑 Runner，无需手动逐个维护。</p>
      </div>
      <div class="timestamp">观测时间<b>\${esc(fmtTime(o.observed_at))}</b></div>
    </div>

    \${incomplete ? '<div class="card empty" role="status" data-view-status="incomplete">状态读取不完整。问号表示尚未核实，不代表没有运行器或资源。</div>' : ""}
    <section class="kpis">
      <div class="kpi"><div class="kpi-top">可分配规格 / 规格总数</div><div class="kpi-val">\${kpiNumber(healthySpecs)}<span> / \${kpiNumber(allSpecs.length)}</span></div><div class="kpi-sub">跨 \${providers.length} 个在线厂商 · 有效并发上限 \${kpiNumber(effectiveCap)}</div></div>
      <div class="kpi"><div class="kpi-top">逻辑 Runner（实际 / 目标）</div><div class="kpi-val">\${kpiNumber(runners.length)}<span> / \${kpiNumber(targetRunners)}</span></div><div class="kpi-sub">空闲 \${kpiNumber(idleRunners)} · 执行中 \${kpiNumber(busyRunners)} · 受限 \${kpiNumber(constrainedRunners)}</div></div>
      <div class="kpi"><div class="kpi-top">活跃资源 / 运行中 Runner</div><div class="kpi-val">\${activeResources}<span> / \${kpiNumber(runningDaemons)}</span></div><div class="kpi-sub">回收中资源 \${kpiNumber(releasingResources)} · 待对账资源 \${kpiNumber(uncertainResources)}</div></div>
      <div class="kpi"><div class="kpi-top">Gitea 调度平台</div><div class="kpi-val"><span class="kpi-status">\${clusterOnline ? "已连接" : "未连接"}</span></div><div class="kpi-sub">\${esc(clusterOnline ? (o.cluster?.gitea_url || "在设置中配置 Gitea 地址") : "等待调度域上线")}</div></div>
    </section>

    <div class="sec-head">
      <h2>厂商算力供给与原生额度</h2>
      <div class="sec-meta">
        <span>额度以厂商原生单位展示，不跨厂商相加 · 调整规格容量即自动扩缩 Runner</span>
      </div>
    </div>
    <section class="providers-grid">
      \${providers.length ? providers.map((p) => \`
        <article class="card">
          <div class="card-top">
            <div>
              <div class="card-title">\${esc(p.display_name)}</div>
              <div class="card-sub">\${esc(p.provider_id)} · 域在线</div>
            </div>
            \${p.status === "unknown" ? badge("状态未知", "warn") : !p.enabled ? badge("已停用", "muted") : badge(p.status === "ready" ? "允许供给" : p.status, p.status === "ready" ? "good" : "warn")}
          </div>
          \${renderQuotaDimensions(p, matrixSlots)}
          <div class="spec-list">
            \${(p.specs || []).length ? p.specs.map((s) => \`
              <div class="spec-item">
                <div>
                  <code>\${esc(s.spec_id)}</code>
                  <div class="spec-meta">目标并发 \${fmtNum(s.capacity)} · 活跃 \${fmtNum(s.active_count || 0)} · \${esc(s.lifecycle_mode || "ephemeral")}</div>
                </div>
                <div style="display:flex;align-items:center;gap:8px">
                  \${s.enabled && s.allocatable ? badge("可分配", "good") : badge(s.supply_stage || "不可分配", "warn")}
                  <input type="checkbox" class="switch" data-spec-toggle="\${esc(p.provider_id)}|\${esc(s.spec_id)}" \${s.enabled ? "checked" : ""} aria-label="切换规格开关">
                </div>
              </div>
            \`).join("") : p.specs_status === "unknown" ? '<div class="empty">规格未核实</div>' : '<div class="empty" style="padding:12px">暂无规格记录</div>'}
          </div>
          <div class="card-actions">
            <button class="btn sm" type="button" data-provider-reconcile="\${esc(p.provider_id)}">\${ico("refresh")}对账刷新</button>
            <button class="btn sm" type="button" data-open-domain-settings="\${esc(p.provider_id)}">\${ico("settings")}厂商设置</button>
          </div>
        </article>
      \`).join("") : incomplete ? '<div class="empty">厂商域未核实</div>' : '<div class="card empty">当前没有在线的 provider_* 厂商域</div>'}
    </section>

    \${clusterOnline ? \`
    <div class="sec-head">
      <h2>Cluster 运行器槽位（按平台分组）</h2>
      <div class="filters">
        <div class="matrix-legend">
          <span class="legend-item"><i class="legend-swatch st-idle"></i>空闲待命</span>
          <span class="legend-item"><i class="legend-swatch st-busy"></i>执行中</span>
          <span class="legend-item"><i class="legend-swatch st-creating"></i>创建中</span>
          <span class="legend-item"><i class="legend-swatch st-releasing"></i>回收中</span>
          <span class="legend-item"><i class="legend-swatch st-constrained"></i>并发受限</span>
          <span class="legend-item"><i class="legend-swatch st-offline"></i>离线</span>
        </div>
        <button class="btn sm" type="button" id="btn-cluster-reconcile">\${ico("refresh")}协调巡检</button>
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
              r.slot_only ? "逻辑槽位（尚无 Runner）" : \`Runner ID: \${r.runner_id}\`,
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
          }).join("")}</div>\` : incomplete ? '<div class="empty">运行器未核实</div>' : '<div class="empty" style="padding:14px">该平台当前无逻辑 Runner</div>'}
        </div>\`;
      }).join("")}
    </section>
    \` : ""}

    <section class="lower-grid">
      <div class="panel">
        <div class="panel-head"><h3>底层计算资源实例（Provider）</h3><small class="sec-meta">\${resources.length} 条展示记录（历史为限量样本）</small></div>
        <div class="resource-card-list">\${resourceCards(resources, o, providerMap, incomplete)}</div>
      </div>

      <div class="panel">
        <div class="panel-head"><h3>调度与运行日志（hub_logs）</h3><small class="sec-meta">\${(o.logs || []).length} 条</small></div>
        <div class="panel-body logs">
          \${(o.logs || []).length ? o.logs.map((l) => {
            const lvl = String(l.level || "INFO").toUpperCase();
            const dotColor = lvl === "ERROR" ? "var(--red)" : (lvl === "WARN" || lvl === "WARNING") ? "var(--orange)" : "var(--gray)";
            const src = l.component || l.source_domain || "kernel";
            const tsText = typeof l.ts === "number" && Number.isFinite(l.ts)
              ? new Date(l.ts * 1000).toTimeString().slice(0, 8)
              : String(l.timestamp || "").slice(11, 19);
            return \`
            <div class="log-row">
              <span class="dot" style="margin-top:6px;color:\${dotColor}"></span>
              <div>\${esc(l.message || l.msg || "")}<small>\${esc(src)} · \${esc(lvl)}</small></div>
              <time>\${esc(tsText)}</time>
            </div>
          \`;
          }).join("") : '<div class="empty">暂无运行日志记录</div>'}
        </div>
      </div>
    </section>

    <footer class="footer">
      <span>CURIOFORGE · RUNNERMELD</span>
      <span>单一真相源（kernel.storage）· 不接管 Gitea 任务调度</span>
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
        <div class="eyebrow">SETTINGS / UNIFIED DECLARATIVE REGISTRY</div>
        <h1>域设置（按域分组透传）</h1>
        <p>所有设置项由各域上线时动态注册至 web 域，统一组件渲染并原样透传回各自所属域管理。</p>
      </div>
      <div class="timestamp">已注册设置域<b>\${groups.length} 个</b></div>
    </div>

    \${groups.length ? \`
      <div class="settings-shell">
        <aside class="panel">
          <div class="panel-head"><h3>已注册域</h3><small class="sec-meta">按域分组</small></div>
          <div class="group-nav">
            \${groups.map((g) => \`
              <button type="button" class="group-btn \${g.domain_id === selectedDomain ? "selected" : ""}" data-select-group="\${esc(g.domain_id)}">
                <div><strong>\${esc(g.schema.group_title)}</strong><small>\${esc(g.domain_id)}</small></div>
                \${g.online ? badge("在线", "good") : badge("离线", "warn")}
              </button>
            \`).join("")}
          </div>
        </aside>

        <section class="panel">
          <div class="settings-head">
            <div>
              <h2>\${esc(active.schema.group_title)}</h2>
              <p>\${esc(active.schema.group_description || active.domain_id)}</p>
            </div>
            \${active.online ? badge("直接透传至 " + active.domain_id, "good") : badge("域离线 · 只读", "warn")}
          </div>

          \${active.error ? \`<div style="padding:10px 20px;background:#faf2ee;border-bottom:1px solid #e2c3b7;color:var(--red);font-size:12px">\${esc(active.error)}</div>\` : ""}

          <form id="settings-form">
            \${active.schema.sections.map((sec) => \`
              <div class="form-section">
                <h3>\${esc(sec.title)}</h3>
                \${sec.description ? \`<p class="sec-desc">\${esc(sec.description)}</p>\` : ""}
                <div class="field-grid">
                  \${sec.fields.map((f) => renderWidget(f, draftValues[f.key], !active.online, active.values)).join("")}
                </div>
              </div>
            \`).join("")}
            <div class="form-footer">
              <span id="form-msg" class="form-msg">\${dirty ? "存在未保存的修改" : "配置值实时读取自所属域，web 域不留副本"}</span>
              <div style="display:flex;gap:8px">
                <button type="button" class="btn" id="btn-reset-settings" \${dirty ? "" : "disabled"}>撤销修改</button>
                <button type="submit" class="btn primary" id="btn-save-settings" \${active.online ? "" : "disabled"}>保存并透传至 \${esc(active.domain_id)}</button>
              </div>
            </div>
          </form>
        </section>
      </div>
    \` : '<div class="card empty">尚未收到任何域的 register_settings_schema 注册消息。厂商域或 cluster 域上线后将自动在此分组展示。</div>'}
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
        const payloadValues = {};
        for (const [k, v] of Object.entries(draftValues)) {
          if (k.endsWith("_configured") || k.endsWith("_hint")) continue;
          payloadValues[k] = v;
        }
        await apiJson(\`/api/settings/\${encodeURIComponent(selectedDomain)}\`, {
          method: "PUT",
          body: JSON.stringify({ values: payloadValues }),
        });
        dirty = false;
        toast(\`已透传保存至 \${selectedDomain}\`);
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
  const [daemonLbl] = DAEMON_LABELS[r.daemon_state] || [r.daemon_state || "—"];

  const dlg = $("#modal");
  dlg.innerHTML = \`
    <div class="panel-head">
      <h3>运行器详情 · \${esc(r.slot_only ? r.spec_id : r.runner_id)}</h3>
      <button class="dlg-close" type="button" id="dlg-close">×</button>
    </div>
    <div class="panel-body">
      <dl class="detail-grid">
        <dt>矩阵状态</dt><dd><span class="pool-chip st-\${st}">\${esc(MATRIX_LABELS[st])}</span>\${r.constrained_reason ? \` <span style="color:var(--muted)">（\${esc(r.constrained_reason)}）</span>\` : ""}</dd>
        <dt>Gitea 注册身份</dt><dd><code>\${esc(r.gitea_runner_name || "—")}</code> · \${esc(r.registration_state || "—")}</dd>
        <dt>守护进程状态</dt><dd>\${esc(daemonLbl)} (<code>\${esc(r.daemon_state || "—")}</code>)</dd>
        <dt>静态绑定</dt><dd>\${esc(p?.display_name || r.provider_id)} / <code>\${esc(r.spec_id)}</code></dd>
        <dt>平台与架构</dt><dd>\${esc(String(r.os || "—").toUpperCase())} / \${esc(String(r.arch || "—").toUpperCase())}</dd>
        <dt>Gitea 标签</dt><dd>\${(r.labels || []).map((l) => \`<span class="tag">\${esc(l)}</span>\`).join("") || "—"}</dd>
        <dt>当前容量分配</dt><dd>\${alloc ? \`<code>\${esc(alloc.allocation_id)}</code>（阶段：\${esc(alloc.session_phase || "—")}）\` : "当前无已知分配"}</dd>
        <dt>关联计算资源</dt><dd>\${res ? \`<code>\${esc(res.resource_id)}</code> · \${esc(res.state)}\${res.provider_instance_ref ? \` (\${esc(res.provider_instance_ref)})\` : ""}\` : (alloc?.resource_id ? \`<code>\${esc(alloc.resource_id)}</code>\` : "—")}</dd>
        <dt>共享并发池</dt><dd>\${pool ? \`\${esc(pool.name || pool.pool_id)}（\${Number(pool.active || 0) + Number(pool.reserved || 0)} / \${Number(pool.limit || 0)}）\` : "无跨规格共享池限制"}</dd>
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
    if (dirty && !confirm("存在未保存的设置修改，确定返回观测页？")) return;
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
      if (dirty && !confirm("切换域将丢弃当前未保存修改，继续？")) return;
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
        toast(\`已触发 \${pid} 权威对账\`);
        await loadOverview();
      } catch (err) { toast(err.message); }
      return;
    }
    if (btn.id === "btn-cluster-reconcile") {
      try {
        await apiJson("/api/cluster/reconcile", { method: "POST", body: "{}" });
        toast("已触发 cluster 状态协调巡检");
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
      toast(\`已更新 \${pid} / \${sid} 供给开关\`);
      await loadOverview();
    } catch (err) {
      input.checked = !input.checked;
      toast(err.message);
    }
  }
});

// Connect SSE for stateless invalidation hints
const es = new EventSource("/api/events");
es.addEventListener("invalidate", () => {
  if (view === "observe") loadOverview().catch(() => {});
  else if (!dirty) loadSettings().catch(() => {});
});

updateTopbar();
loadOverview().catch((err) => {
  $("#content").innerHTML = \`<div class="card empty">加载状态失败：\${esc(err.message)}</div>\`;
});
setInterval(() => {
  document.querySelectorAll("[data-resource-started]").forEach((node) => {
    node.textContent = resourceDuration(Math.max(0, Date.now() - Number(node.dataset.resourceStarted)));
  });
}, 1000);
</script>
</body>
</html>
`;
