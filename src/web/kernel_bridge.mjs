/**
 * Stateless kernel query and command pass-through bridge for `web`.
 *
 * Every read pulls authoritative state directly from each owning domain's
 * `store_<domain_id>` table via `domain.storageQuery({ domain, ... })`.
 * Management commands and settings edits are forwarded verbatim to owning
 * domain handlers without storing business state replicas in `web`.
 */

import crypto from "node:crypto";

const FULL_LIMIT = 2 ** 32 - 1;
const OPEN_ALLOCATIONS = ["requesting", "uncertain", "unresolved_uncertain", "executing", "releasing"];
const ACTIVE_RESOURCES = ["creating", "starting", "ready", "stopping", "releasing", "uncertain"];
const RESOURCE_HISTORY = ["released", "stopped", "failed"];

const isObject = (value) => value !== null && typeof value === "object" && !Array.isArray(value);

function extractRows(result, { limit, complete, record_id, filter }) {
  const raw = result?.records ?? result?.rows ?? result?.items;
  if (!Array.isArray(raw) || raw.length > limit
    || (result.count !== undefined && result.count !== raw.length)) throw new Error("invalid rows");
  if (complete && (raw.length >= limit || ["truncated", "has_more"].some(
    (key) => key in result && result[key] !== false
  ) || ("total" in result && result.total !== raw.length))) throw new Error("incomplete rows");
  const seen = new Set();
  return raw.map((row) => {
    if (!isObject(row)) throw new Error("invalid record");
    const data = "data" in row ? row.data : row;
    if (!isObject(data)) throw new Error("invalid record data");
    if ("record_id" in row) {
      if (typeof row.record_id !== "string" || !row.record_id || seen.has(row.record_id)
        || (record_id && row.record_id !== record_id)) throw new Error("invalid record identity");
      seen.add(row.record_id);
    }
    if (filter && Object.entries(filter).some(([key, value]) => data[key] !== value))
      throw new Error("row does not match authoritative filter");
    return data;
  });
}

function uniqueRows(groups, identity) {
  const seen = new Map();
  for (const group of groups) for (const row of group) {
    const id = row[identity];
    if (typeof id !== "string" || !id.trim() || seen.has(id)) throw new Error("invalid business identity");
    seen.set(id, row);
  }
  return [...seen.values()];
}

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
  constructor(domain, schemaRegistry) {
    this.domain = domain;
    this.schemaRegistry = schemaRegistry;
  }

  async readView(options, { limit = FULL_LIMIT, complete = true, identity = null } = {}) {
    const rows = extractRows(await this.domain.storageQuery({ limit, ...options }),
      { ...options, limit, complete });
    if (options.record_id && rows.length > 1) throw new Error("duplicate singleton");
    return identity ? uniqueRows([rows], identity) : rows;
  }

  async readByState(domain, category, field, states, identity, settings) {
    const groups = await Promise.all(states.map((state) =>
      this.readView({ domain, category, filter: { [field]: state } }, settings)));
    return uniqueRows(groups, identity);
  }

  async getRuntimeDomains() {
    try {
      const runtime = await this.domain.queryRuntime();
      return extractDomains(runtime);
    } catch {
      return {};
    }
  }

  async getOverview({ includeArchive = true } = {}) {
    const unavailable = [];
    const read = async (name, operation) => {
      try { return await operation(); }
      catch { unavailable.push(name); return null; }
    };
    const discovered = await read("runtime", async () => {
      const payload = await this.domain.queryRuntime();
      if (!(Array.isArray(payload?.domains) || isObject(payload?.domains))) throw new Error("invalid runtime");
      return extractDomains(payload);
    });
    const runtimeDomains = discovered ?? {};
    const providerIds = Object.entries(runtimeDomains)
      .filter(([did, rt]) => did.startsWith("provider_") && rt.active)
      .map(([did]) => did).sort();

    const providers = [];
    const activeResources = [];
    const historyRows = [];
    const resourceProvider = (pid, rows) => rows.map((row) => {
      if (row.provider_id !== undefined && row.provider_id !== pid) throw new Error("resource owner mismatch");
      return { ...row, provider_id: pid };
    });

    for (const pid of providerIds) {
      const rt = runtimeDomains[pid];
      const [metaRows, specs, resources, history, quotaRows] = await Promise.all([
        read(pid + ".meta", () => this.readView({ domain: pid, record_id: "state" }, { limit: 2 })),
        read(pid + ".specs", () => this.readView({ domain: pid, category: "spec" }, { identity: "spec_id" })),
        read(pid + ".resources", async () => resourceProvider(pid, await this.readByState(
          pid, "resource", "state", ACTIVE_RESOURCES, "resource_id"))),
        includeArchive ? read(pid + ".history", async () => resourceProvider(pid, await this.readByState(
          pid, "resource", "state", RESOURCE_HISTORY, "resource_id"))) : null,
        read(pid + ".quota", () => this.readView({ domain: pid, record_id: "current" }, { limit: 2 })),
      ]);
      const meta = metaRows?.[0];
      if (metaRows && !meta?.status) unavailable.push(pid + ".meta");
      const quota = quotaRows?.[0] ?? { status: "unknown", dimensions: [], observed_at: null };
      specs?.sort((a, b) => a.spec_id.localeCompare(b.spec_id));
      activeResources.push(...(resources ?? []));
      historyRows.push(...(history ?? []));

      providers.push({
        provider_id: pid,
        display_name: meta?.display_name || pid,
        runtime_status: rt.status,
        online: true,
        enabled: typeof meta?.enabled === "boolean" ? meta.enabled : null,
        status: meta?.status || "unknown",
        status_reason: meta?.status_reason ?? null,
        shared_pools: Array.isArray(meta?.shared_pools) ? meta.shared_pools : [],
        updated_at: meta?.updated_at ?? null,
        specs: specs ?? [],
        specs_status: specs === null ? "unknown" : "complete",
        quota,
        has_settings: this.schemaRegistry.get(pid) !== null,
      });
    }

    const clusterRt = runtimeDomains.cluster || { status: discovered ? "offline" : "unknown", active: false };
    // A stopped process cannot answer RPC, but the Kernel still owns its
    // persistent records. Never translate an unavailable read to "no duty".
    const [clusterMetaRows, open, cleanup] = await Promise.all([
      read("cluster.meta", () => this.readView({ domain: "cluster", record_id: "state" }, { limit: 2 })),
      read("cluster.allocations", () => this.readByState(
        "cluster", "allocation", "session_phase", OPEN_ALLOCATIONS, "allocation_id")),
      read("cluster.cleanup", () => this.readView({
        domain: "cluster", category: "allocation", filter: { session_phase: "closed", cleanup_pending: true },
      }, { identity: "allocation_id" })),
    ]);
    const clusterMeta = clusterMetaRows?.[0];
    if (clusterRt.active && clusterMetaRows && !clusterMeta?.cluster_status) unavailable.push("cluster.meta");
    const allocations = open ?? [];
    const cleanupObligations = cleanup ?? [];
    const key = (row) => JSON.stringify([row.provider_id, row.resource_id]);
    const activeKeys = new Set(activeResources.map(key));
    const linked = new Map();
    for (const allocation of [...allocations, ...cleanupObligations]) {
      const { provider_id: pid, resource_id: rid, allocation_id: aid } = allocation;
      if (typeof pid !== "string" || !/^provider_[a-z0-9_]+$/.test(pid) || typeof rid !== "string" || !rid
        || runtimeDomains[pid]?.active) continue;
      const id = key(allocation);
      if (linked.has(id)) {
        linked.set(id, null);
        unavailable.push(pid + ".linked_resources");
      } else {
        linked.set(id, { pid, rid, aid, spec: allocation.spec_id, cleanup: allocation.cleanup_pending === true });
      }
    }
    const lastKnown = [];
    for (const [id, ref] of linked) {
      if (!ref) continue;
      const { pid, rid, aid, spec, cleanup } = ref;
      const row = await read(pid + ".linked_resources", async () => {
        const [fact] = await this.readView({ domain: pid, category: "resource", record_id: "res:" + rid }, { limit: 2 });
        if (fact?.resource_id !== rid || fact.client_ref !== aid
          || (fact.provider_id !== undefined && fact.provider_id !== pid)
          || (spec && fact.spec_id !== spec)) throw new Error("unconfirmed linked resource");
        return { ...fact, provider_id: pid, last_known: true, cleanup_pending: cleanup };
      });
      if (row) {
        lastKnown.push(row);
        activeKeys.add(id);
      }
    }

    const resourceTime = (resource) => {
      const updated = Date.parse(resource.updated_at);
      return Number.isFinite(updated) ? updated : Date.parse(resource.created_at) || 0;
    };
    const newestFirst = (a, b) => resourceTime(b) - resourceTime(a)
      || a.provider_id.localeCompare(b.provider_id) || a.resource_id.localeCompare(b.resource_id);
    // Kernel v0.0.6 cannot sort these rows by provider update time.
    const current = [...activeResources, ...lastKnown].sort(newestFirst)
      .map((row) => ({ ...row, archived: false }));
    const visibleResources = current.concat(historyRows.filter((r) => !activeKeys.has(key(r)))
      .sort(newestFirst).slice(0, Math.max(0, 50 - current.length))
      .map((row) => ({ ...row, archived: true })));

    // Job identity is owned by Cluster; forward only visible resource references.
    const resourceRefs = visibleResources.slice(0, 30)
      .filter((r) => typeof r.client_ref === "string" && r.client_ref.startsWith("alloc-"))
      .map((r) => ({ provider_id: r.provider_id, resource_id: r.resource_id, allocation_id: r.client_ref }));
    const matrix = clusterRt.active ? await read("cluster.matrix", async () => {
      const receipt = await this.domain.request("cluster.get_runner_matrix", "GetRunnerMatrix", {}, { resources: resourceRefs }, { timeout: 10000 });
      const result = receipt?.data;
      if (!Array.isArray(result?.runners) || !Array.isArray(result?.matrix_slots)) throw new Error("invalid Cluster matrix");
      return result;
    }) : null;
    if (Array.isArray(matrix?.unavailable_supply)) {
      for (const source of matrix.unavailable_supply) {
        if (typeof source === "string") unavailable.push("cluster.supply." + source);
      }
    }
    const resourceJobsStatus = !resourceRefs.length ? "not_linked"
      : Array.isArray(matrix?.resource_jobs) && !matrix.history_unavailable ? "available" : "unavailable";

    const logs = includeArchive ? await read("logs", async () => {
      const logRes = await this.domain.queryLogs({ limit: 200 });
      if (!Array.isArray(logRes?.logs)) throw new Error("invalid log view");
      const activeLogs = logRes.logs.filter((l) => {
        const dom = l?.component || l?.source_domain;
        if (!dom || dom === "kernel" || dom === "settings_registry") return true;
        const rt = runtimeDomains[dom];
        return !rt || rt.active;
      });
      const opLogs = activeLogs.filter((l) => {
        const layer = String(l?.layer || "").toUpperCase();
        const lvl = String(l?.level || "INFO").toUpperCase();
        if (layer === "NOTIFY" && lvl !== "WARN" && lvl !== "WARNING" && lvl !== "ERROR") {
          return false;
        }
        return true;
      });
      return (opLogs.length ? opLogs : activeLogs).slice(0, 40);
    }) : null;

    return {
      observed_at: new Date().toISOString(),
      kernel_connected: discovered !== null,
      view_status: unavailable.length ? "incomplete" : "complete",
      unavailable_sources: [...new Set(unavailable)].sort(),
      active_resource_count: discovered !== null
        && !lastKnown.some((r) => ACTIVE_RESOURCES.includes(r.state))
        && !unavailable.some((name) => name.endsWith(".resources") || name.endsWith(".linked_resources"))
        ? activeResources.length : null,
      cluster: {
        domain_id: "cluster",
        runtime_status: clusterRt.status,
        online: clusterRt.active,
        cluster_status: clusterRt.active ? clusterMeta?.cluster_status || "unknown" : clusterRt.status,
        gitea_url: clusterRt.active ? clusterMeta?.gitea_url ?? null : null,
        gitea_setup: clusterRt.active ? clusterMeta?.gitea_setup ?? null : null,
        updated_at: clusterRt.active ? clusterMeta?.updated_at ?? null : null,
        runners: matrix?.runners ?? [],
        matrix_slots: matrix?.matrix_slots ?? [],
        allocations,
        cleanup_obligations: cleanupObligations,
      },
      providers,
      resources: visibleResources,
      resource_jobs: Array.isArray(matrix?.resource_jobs) ? matrix.resource_jobs : [],
      resource_jobs_status: resourceJobsStatus,
      ...(includeArchive ? { logs: logs ?? [] } : {}),
    };
  }

  async getSettingsGroups() {
    const runtimeDomains = await this.getRuntimeDomains();

    // Fallback discovery for active domains that booted before `web`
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
          const keys = field.widget === "secret" ? [field.key, field.key + "_configured", field.key + "_hint"] : [field.key];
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
