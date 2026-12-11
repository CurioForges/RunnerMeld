/**
 * RunnerMeld `web` domain entry point (Node.js ESM + official Atelier Node SDK).
 *
 * Responsibilities:
 * - Hosts the sidebar-free single-page CurioForge console over `domain.bindings.http`
 * - Accepts declarative settings widget schemas via `web.register_settings_schema`
 * - Reads all business state directly from authoritative `store_cluster` and
 *   `store_provider_*` tables via `kernel.storage` (`storageQuery`) — zero replicas
 * - Passes settings edits and management commands straight through to owning domains
 */

import { AtelierDomain, DomainExecutionFailed } from "atelier-sdk";
import { WebHttpServer } from "./http_server.mjs";
import { KernelBridge } from "./kernel_bridge.mjs";
import { SchemaValidationError, SettingsSchemaRegistry } from "./schema_registry.mjs";

const domain = new AtelierDomain("web");
const schemaRegistry = new SettingsSchemaRegistry();
const bridge = new KernelBridge(domain, schemaRegistry);
let httpServer = null;

domain.handler(
  "get_info",
  async () => ({
    domain_id: "web",
    bindings: domain.bindings,
    registered_settings_domains: schemaRegistry.listAll().map((s) => s.domain_id),
  }),
  "Return stateless Web domain runtime metadata without holding business state replicas"
);

domain.handler(
  "register_settings_schema",
  async (msg) => {
    const owner = msg?.source_domain;
    try {
      const saved = schemaRegistry.register(owner, msg?.data);
      domain.logger.info(`Registered declarative settings schema for ${owner}`, {
        component: "settings_registry",
        source_domain: owner,
        sections: saved.sections.length,
      });
      if (httpServer) {
        httpServer.broadcastInvalidate({ source: owner, reason: "settings_schema_registered" });
      }
      return {
        registered: true,
        domain_id: saved.domain_id,
        sections: saved.sections.length,
      };
    } catch (err) {
      if (err instanceof SchemaValidationError) {
        throw new DomainExecutionFailed({
          error: {
            code: "invalid_request",
            message: err.message,
            retryable: false,
            details: { domain_id: owner },
          },
        });
      }
      throw err;
    }
  },
  "Register or update declarative UI settings widget schema for msg.source_domain"
);

domain.onNotify((payload) => {
  if (httpServer) {
    // NotifyEvent wraps the writer's original payload in details.
    const body = payload?.details;
    const fields = body?.details;
    httpServer.broadcastInvalidate({
      source: payload?.source_domain || "kernel",
      reason: payload?.notification_type || body?.title || "state_changed",
      category: fields?.category,
      history_changed: fields?.history_changed,
    });
  }
});

domain.onObservation((payload) => {
  // Only invalidate UI on domain lifecycle changes (never on ordinary StorageQuery/QueryRuntime messages)
  const msgType = payload?.message_type || payload?.event_type || "";
  if (httpServer && (msgType === "DomainStatusChanged" || msgType === "DomainStateSnapshot")) {
    httpServer.broadcastInvalidate({
      source: payload?.domain_id || "kernel",
      reason: msgType,
    });
  }
});

await domain.runAsync({
  async onStart() {
    const binding = domain.bindings?.http || {
      host: process.env.WEB_HOST || "127.0.0.1",
      port: Number(process.env.WEB_PORT || 8795),
    };
    httpServer = new WebHttpServer(bridge, {
      host: binding.host,
      port: binding.port,
      logger: domain.logger,
    });
    const addr = await httpServer.start();
    domain.logger.info(`RunnerMeld web HTTP server listening on http://${addr.host}:${addr.port}`, {
      component: "http_server",
    });

    // Subscribe AFTER onStart returns so atelier-sdk sends {"frame_type":"ready"}
    // immediately and the kernel activates managed port forwarding without deadlocking.
    setImmediate(async () => {
      try {
        await domain.subscribeNotify();
        await domain.subscribeObserver();
      } catch (err) {
        domain.logger.warn(`Failed to subscribe kernel event streams: ${err?.message || err}`, {
          component: "web",
        });
      }
    });
  },
  async onClose() {
    if (httpServer) {
      await httpServer.stop();
      httpServer = null;
    }
  },
});
