/** HTTP-to-owner command bridge. Web uses no direct business-store reads. */

import crypto from "node:crypto";

const isObject = (value) => value !== null && typeof value === "object" && !Array.isArray(value);

function extractDomains(runtimePayload) {
  const result = {};
  if (!runtimePayload || typeof runtimePayload !== "object") return result;
  const raw = runtimePayload.domains;
  if (Array.isArray(raw)) {
    for (const item of raw) {
      if (!item || typeof item !== "object") continue;
      const did = item.domain_id || item.domain || item.id;
      if (typeof did !== "string" || !did) continue;
      const status = String(item.status || item.state || "unknown").toLowerCase();
      result[did] = {
        domain_id: did,
        status,
        active: status === "active",
        handlers: Array.isArray(item.handlers) ? item.handlers : [],
      };
    }
  } else if (raw && typeof raw === "object") {
    for (const [did, item] of Object.entries(raw)) {
      if (item && typeof item === "object") {
        const status = String(item.status || item.state || "unknown").toLowerCase();
        result[did] = {
          domain_id: did,
          status,
          active: status === "active",
          handlers: Array.isArray(item.handlers) ? item.handlers : [],
        };
      } else {
        const status = String(item || "unknown").toLowerCase();
        result[did] = {
          domain_id: did,
          status,
          active: status === "active",
          handlers: [],
        };
      }
    }
  }
  return result;
}

export function formatDomainError(err) {
  const payload = err && typeof err.data === "object" && err.data !== null ? err.data : {};
  const nested = payload.error && typeof payload.error === "object" ? payload.error : null;
  const code = String(nested?.code || err?.status || "request_failed");
  const message = String(
    nested?.message || payload.reason || payload.message || err?.message || "请求目标域失败"
  );
  const details = nested?.details && typeof nested.details === "object" ? nested.details : {};

  const statusMap = {
    invalid_request: 400,
    contract_invalid: 400,
    unauthorized: 401,
    not_found: 404,
    conflict: 409,
    disabled: 409,
    quota_exhausted: 409,
    quota_unavailable: 503,
    capacity_unavailable: 409,
    provider_unavailable: 503,
    target_invalid: 503,
    not_implemented: 501,
    timeout: 504,
  };

  return {
    status: statusMap[code] || 502,
    body: {
      error: { code, message, details },
    },
  };
}

function nextOpId(prefix) {
  return `${prefix}-${crypto.randomBytes(6).toString("hex")}`;
}

export class KernelBridge {
  constructor(domain, schemaRegistry, views = null) {
    this.domain = domain;
    this.schemaRegistry = schemaRegistry;
    this.views = views;
  }

  async getRuntimeDomains() {
    try {
      const runtime = await this.domain.queryRuntime();
      if (!(Array.isArray(runtime?.domains) || isObject(runtime?.domains))) return null;
      return extractDomains(runtime);
    } catch {
      return null;
    }
  }

  resyncViews(force = false) {
    return this.views?.sync(() => this.getRuntimeDomains(), { force });
  }

  getOverview() {
    return this.views?.snapshot() ?? { kernel_connected: false, cluster: { online:false }, providers: [] };
  }

  async getHistory(cursor) {
    return this.forwardCommand("cluster.get_web_history", "GetWebHistory", { cursor, limit:20 },
      { injectOperationId:false });
  }

  async getSettingsGroups() {
    const runtimeDomains = await this.getRuntimeDomains() ?? {};

    // Fallback discovery for active domains that booted before `runnermeld_web`
    const candidates = Object.entries(runtimeDomains)
      .filter(([did, rt]) => rt.active && (did === "cluster" || did.startsWith("provider_")))
      .map(([did]) => did)
      .sort();

    for (const did of candidates) {
      if (this.schemaRegistry.get(did) === null) {
        try {
          const receipt = await this.domain.request(
            `${did}.get_config_schema`,
            "GetConfigSchema",
            {},
            {},
            { timeout: 3000 }
          );
          if (receipt?.data && typeof receipt.data === "object") {
            this.schemaRegistry.register(did, receipt.data);
          }
        } catch {
          // Domain may not expose settings schema yet; ignore silently
        }
      }
    }

    const groups = [];
    for (const schema of this.schemaRegistry.listAll()) {
      const did = schema.domain_id;
      const rt = runtimeDomains[did];
      if (!rt || !rt.active) continue;

      let values = {};
      let error = null;
      try {
        const receipt = await this.domain.request(
          `${did}.get_config`,
          "GetConfig",
          {},
          {},
          { timeout: 5000 }
        );
        const data = receipt?.data && typeof receipt.data === "object" ? receipt.data : {};
        const supplied = isObject(data.values) ? data.values : data;
        for (const field of schema.sections.flatMap((section) => section.fields)) {
          const keys = field.widget === "secret" ? [field.key + "_configured"] : [field.key];
          for (const key of keys) {
            if (Object.hasOwn(supplied, key)) values[key] = supplied[key];
          }
        }
      } catch (err) {
        error = formatDomainError(err).body.error.message;
      }

      groups.push({
        domain_id: did,
        domain_kind: did === "cluster" ? "cluster" : "provider",
        online: true,
        runtime_status: rt.status,
        schema,
        values,
        error,
      });
    }

    return {
      observed_at: new Date().toISOString(),
      groups,
    };
  }

  async saveDomainSettings(domainId, values) {
    if (domainId !== "cluster" && !domainId.startsWith("provider_")) {
      return {
        status: 400,
        body: { error: { code: "invalid_request", message: `不允许向域 '${domainId}' 提交设置` } },
      };
    }
    if (!values || typeof values !== "object" || Array.isArray(values)) {
      return {
        status: 400,
        body: { error: { code: "invalid_request", message: "values 必须为键值对象" } },
      };
    }

    const operationId = nextOpId("web-cfg");
    try {
      const receipt = await this.domain.request(
        `${domainId}.set_config`,
        "SetConfig",
        {},
        { operation_id: operationId, values },
        { timeout: 15000 }
      );
      return {
        status: 200,
        body: {
          ok: true,
          domain_id: domainId,
          operation_id: operationId,
          result: receipt?.data ?? {},
        },
      };
    } catch (err) {
      return formatDomainError(err);
    }
  }

  async forwardCommand(target, messageType, payload = {}, { injectOperationId = true } = {}) {
    const data = payload && typeof payload === "object" && !Array.isArray(payload) ? { ...payload } : {};
    if (injectOperationId && !data.operation_id) {
      data.operation_id = nextOpId("web-op");
    }
    try {
      const receipt = await this.domain.request(target, messageType, {}, data, { timeout: 15000 });
      return {
        status: 200,
        body: {
          ok: true,
          target,
          result: receipt?.data ?? {},
        },
      };
    } catch (err) {
      return formatDomainError(err);
    }
  }
}
