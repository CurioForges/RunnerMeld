/**
 * Zero-dependency HTTP/1.1 + SSE server for the `web` domain.
 *
 * Binds to the kernel-assigned internal endpoint `domain.bindings.http`
 * (or a configurable loopback fallback for local unit tests).
 */

import http from "node:http";
import { INDEX_HTML } from "./ui.mjs";

const MAX_BODY_BYTES = 64 * 1024;
const MAX_WEBHOOK_BODY_BYTES = 512 * 1024;

async function readRawBody(req, maxBytes = MAX_WEBHOOK_BODY_BYTES) {
  const chunks = [];
  let total = 0;
  for await (const chunk of req) {
    total += chunk.length;
    if (total > maxBytes) {
      const err = new Error(`Webhook 请求体超过 ${Math.floor(maxBytes / 1024)} KiB 限制`);
      err.httpStatus = 413;
      throw err;
    }
    chunks.push(chunk);
  }
  return Buffer.concat(chunks).toString("utf8");
}

const HTML_HEADERS = {
  "Content-Type": "text/html; charset=utf-8",
  "Cache-Control": "no-store",
  "X-Content-Type-Options": "nosniff",
  "Referrer-Policy": "no-referrer",
  "Content-Security-Policy":
    "default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'",
};

function sendJson(res, status, body) {
  if (res.headersSent) return;
  res.writeHead(status, {
    "Content-Type": "application/json; charset=utf-8",
    "Cache-Control": "no-store",
    "X-Content-Type-Options": "nosniff",
  });
  res.end(JSON.stringify(body));
}

async function readJsonBody(req) {
  const ct = String(req.headers["content-type"] || "");
  if (ct && !ct.toLowerCase().startsWith("application/json")) {
    const err = new Error("仅接受 application/json 请求体");
    err.httpStatus = 415;
    throw err;
  }
  const chunks = [];
  let total = 0;
  for await (const chunk of req) {
    total += chunk.length;
    if (total > MAX_BODY_BYTES) {
      const err = new Error("请求体超过 64 KiB 限制");
      err.httpStatus = 413;
      throw err;
    }
    chunks.push(chunk);
  }
  const text = Buffer.concat(chunks).toString("utf8").trim();
  if (!text) return {};
  try {
    const parsed = JSON.parse(text);
    if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
      throw new Error("JSON 顶层必须为对象");
    }
    return parsed;
  } catch (e) {
    const err = new Error(`JSON 解析失败: ${e.message}`);
    err.httpStatus = 400;
    throw err;
  }
}

function isSameOriginMutation(req) {
  const origin = req.headers.origin;
  const host = req.headers.host;
  if (!origin || !host) return true;
  return origin === `http://${host}` || origin === `https://${host}`;
}

export class WebHttpServer {
  constructor(bridge, { host = "127.0.0.1", port = 8795, logger = null } = {}) {
    this.bridge = bridge;
    this.host = host;
    this.port = port;
    this.logger = logger;
    this.clients = new Set();
    this.server = null;
    this.heartbeat = null;
  }

  broadcastInvalidate(payload = {}) {
    const frame = `event: invalidate\ndata: ${JSON.stringify({
      ts: new Date().toISOString(),
      ...payload,
    })}\n\n`;
    for (const res of this.clients) {
      try {
        res.write(frame);
      } catch {
        this.clients.delete(res);
      }
    }
  }

  async _handle(req, res) {
    const method = req.method || "GET";
    const url = new URL(req.url || "/", `http://${req.headers.host || "localhost"}`);
    const path = url.pathname;

    if (method === "GET" && path === "/") {
      res.writeHead(200, HTML_HEADERS);
      res.end(INDEX_HTML);
      return;
    }

    if (method === "GET" && path === "/api/overview") {
      const data = await this.bridge.getOverview();
      sendJson(res, 200, data);
      return;
    }

    if (method === "GET" && path === "/api/settings/groups") {
      const data = await this.bridge.getSettingsGroups();
      sendJson(res, 200, data);
      return;
    }

    if (method === "GET" && path === "/api/events") {
      res.writeHead(200, {
        "Content-Type": "text/event-stream; charset=utf-8",
        "Cache-Control": "no-cache",
        Connection: "keep-alive",
      });
      res.flushHeaders();
      this.clients.add(res);
      res.write(`event: connected\ndata: ${JSON.stringify({ ts: new Date().toISOString() })}\n\n`);
      req.on("close", () => this.clients.delete(res));
      return;
    }

    // A01: Gitea System Webhook ingress (server-to-server, authenticated by HMAC-SHA256 in cluster).
    // Strictly wakes cluster reconcile; never persists webhook payload or mutates resources inline.
    if (method === "POST" && path === "/api/webhooks/gitea") {
      const rawBody = await readRawBody(req, MAX_WEBHOOK_BODY_BYTES);
      const event = String(req.headers["x-gitea-event"] || "").trim();
      const deliveryId = String(req.headers["x-gitea-delivery"] || "").trim();
      const signature = String(req.headers["x-gitea-signature"] || "").trim();
      const out = await this.bridge.forwardCommand(
        "cluster.handle_gitea_webhook",
        "HandleGiteaWebhook",
        {
          event,
          delivery_id: deliveryId,
          signature,
          raw_body: rawBody,
        },
        { injectOperationId: false }
      );
      const httpStatus = out.status === 200 && out.body?.accepted ? 202 : out.status;
      sendJson(res, httpStatus, out.body);
      return;
    }

    if (method !== "GET" && !isSameOriginMutation(req)) {
      sendJson(res, 403, { error: { code: "forbidden", message: "拒绝跨源修改请求" } });
      return;
    }

    // Settings pass-through: PUT /api/settings/:domainId
    const settingsMatch = path.match(/^\/api\/settings\/([a-z0-9_]+)$/);
    if (method === "PUT" && settingsMatch) {
      const body = await readJsonBody(req);
      const values = body.values !== undefined ? body.values : body;
      const out = await this.bridge.saveDomainSettings(settingsMatch[1], values);
      if (out.status === 200) {
        this.broadcastInvalidate({ source: settingsMatch[1], reason: "settings_saved" });
      }
      sendJson(res, out.status, out.body);
      return;
    }

    // Provider quick controls
    const providerEnabledMatch = path.match(/^\/api\/providers\/(provider_[a-z0-9_]+)\/enabled$/);
    if (method === "POST" && providerEnabledMatch) {
      const body = await readJsonBody(req);
      const out = await this.bridge.forwardCommand(
        `${providerEnabledMatch[1]}.set_enabled`,
        "SetProviderEnabled",
        body
      );
      if (out.status === 200) {
        this.broadcastInvalidate({ source: providerEnabledMatch[1], reason: "provider_enabled" });
      }
      sendJson(res, out.status, out.body);
      return;
    }

    const providerReconcileMatch = path.match(/^\/api\/providers\/(provider_[a-z0-9_]+)\/reconcile$/);
    if (method === "POST" && providerReconcileMatch) {
      const body = await readJsonBody(req);
      const out = await this.bridge.forwardCommand(
        `${providerReconcileMatch[1]}.reconcile`,
        "ReconcileProvider",
        body,
        { injectOperationId: false }
      );
      if (out.status === 200) {
        this.broadcastInvalidate({ source: providerReconcileMatch[1], reason: "provider_reconciled" });
      }
      sendJson(res, out.status, out.body);
      return;
    }

    // Cluster runner management commands
    if (method === "POST" && path === "/api/cluster/runners") {
      const body = await readJsonBody(req);
      const out = await this.bridge.forwardCommand("cluster.register_runner", "RegisterRunner", body);
      if (out.status === 200) {
        this.broadcastInvalidate({ source: "cluster", reason: "runner_registered" });
      }
      sendJson(res, out.status, out.body);
      return;
    }

    if (method === "POST" && path === "/api/cluster/runners/enabled") {
      const body = await readJsonBody(req);
      const out = await this.bridge.forwardCommand(
        "cluster.set_runner_enabled",
        "SetRunnerEnabled",
        body
      );
      if (out.status === 200) {
        this.broadcastInvalidate({ source: "cluster", reason: "runner_enabled" });
      }
      sendJson(res, out.status, out.body);
      return;
    }

    const runnerMatch = path.match(/^\/api\/cluster\/runners\/([a-zA-Z0-9._-]+)$/);
    if (method === "PATCH" && runnerMatch) {
      const body = await readJsonBody(req);
      const out = await this.bridge.forwardCommand("cluster.update_runner", "UpdateRunner", {
        ...body,
        runner_id: runnerMatch[1],
      });
      if (out.status === 200) {
        this.broadcastInvalidate({ source: "cluster", reason: "runner_updated" });
      }
      sendJson(res, out.status, out.body);
      return;
    }

    if (method === "DELETE" && runnerMatch) {
      const out = await this.bridge.forwardCommand("cluster.remove_runner", "RemoveRunner", {
        runner_id: runnerMatch[1],
      });
      if (out.status === 200) {
        this.broadcastInvalidate({ source: "cluster", reason: "runner_removed" });
      }
      sendJson(res, out.status, out.body);
      return;
    }

    if (method === "POST" && path === "/api/cluster/reconcile") {
      const body = await readJsonBody(req);
      const out = await this.bridge.forwardCommand("cluster.reconcile", "ReconcileCluster", body, {
        injectOperationId: false,
      });
      if (out.status === 200) {
        this.broadcastInvalidate({ source: "cluster", reason: "cluster_reconciled" });
      }
      sendJson(res, out.status, out.body);
      return;
    }

    sendJson(res, 404, { error: { code: "not_found", message: `未找到路由 ${method} ${path}` } });
  }

  async start() {
    this.server = http.createServer((req, res) => {
      this._handle(req, res).catch((err) => {
        const status = err?.httpStatus || 500;
        const message = err?.message || "Web 服务内部错误";
        if (this.logger && status >= 500) {
          this.logger.error(`HTTP ${req.method} ${req.url} failed: ${message}`);
        }
        sendJson(res, status, { error: { code: status >= 500 ? "internal_error" : "invalid_request", message } });
      });
    });

    await new Promise((resolve, reject) => {
      this.server.once("error", reject);
      this.server.listen(this.port, this.host, () => {
        this.server.off("error", reject);
        const addr = this.server.address();
        if (addr && typeof addr === "object") {
          this.port = addr.port;
        }
        resolve();
      });
    });

    this.heartbeat = setInterval(() => {
      for (const res of this.clients) {
        try {
          res.write(": heartbeat\n\n");
        } catch {
          this.clients.delete(res);
        }
      }
    }, 15000);
    this.heartbeat.unref();
    return { host: this.host, port: this.port };
  }

  async stop() {
    if (this.heartbeat) {
      clearInterval(this.heartbeat);
      this.heartbeat = null;
    }
    for (const res of this.clients) {
      try {
        res.end();
      } catch {
        // ignore
      }
    }
    this.clients.clear();
    if (this.server) {
      const srv = this.server;
      this.server = null;
      await new Promise((resolve) => srv.close(() => resolve()));
    }
  }
}
