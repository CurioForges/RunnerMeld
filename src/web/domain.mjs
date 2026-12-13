/** RunnerMeld Web: addressed owner snapshots, HTTP/SSE, and pass-through controls. */

import { AtelierDomain, DomainExecutionFailed } from "atelier-sdk";
import { WebHttpServer } from "./http_server.mjs";
import { KernelBridge } from "./kernel_bridge.mjs";
import { OwnerViews } from "./owner_views.mjs";
import { SchemaValidationError, SettingsSchemaRegistry } from "./schema_registry.mjs";

const domain = new AtelierDomain("web");
const schemaRegistry = new SettingsSchemaRegistry();
let httpServer = null;
const views = new OwnerViews(domain, (event, data) => httpServer?.broadcast(event, data));
const bridge = new KernelBridge(domain, schemaRegistry, views);

domain.handler("accept_view", (msg) => ({ accepted: views.accept(msg.source_domain, msg.data) }),
  "Accept a versioned view from its owning domain");
domain.handler("accept_history", (msg) => ({ accepted: views.acceptHistory(msg.source_domain, msg.data) }),
  "Accept a completed task update only from Cluster");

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

domain.onObservation((payload) => {
  const type = payload?.message_type || payload?.event_type || "";
  if (type === "DomainStatusChanged" || type === "DomainStateSnapshot") {
    if (payload?.domain_id === "web") return;
    bridge.resyncViews()?.catch(() => {});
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
        await domain.subscribeObserver();
      } catch (err) {
        domain.logger.warn(`Failed to subscribe kernel event streams: ${err?.message || err}`, {
          component: "web",
        });
      } finally {
        bridge.resyncViews(true)?.catch(() => {});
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
