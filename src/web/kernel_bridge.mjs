/**
 * Stateless kernel query and command pass-through bridge for `web`.
 *
 * Every read pulls authoritative state directly from each owning domain's
 * `store_<domain_id>` table via `domain.storageQuery({ domain, ... })`.
 * Management commands and settings edits are forwarded verbatim to owning
 * domain handlers without storing business state replicas in `web`.
 */

import crypto from "node:crypto";

function extractRows(result) {
  if (!result || typeof result !== "object") return [];
  const raw = result.records ?? result.rows ?? result.items;
  if (!Array.isArray(raw)) return [];
  const rows = [];
  for (const row of raw) {
    if (!row || typeof row !== "object") continue;
    if (row.data && typeof row.data === "object" && !Array.isArray(row.data)) {
      rows.push(row.data);
    } else {
      rows.push(row);
    }
  }
  return rows;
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

// The allocation is the binding. One-shot rows are a view, not registration or
// availability claims. A Local identity with conflicting allocations is unknown.
export function projectRunners(identities, allocations, providers) {
  const open = allocations.filter((a) => a.session_phase !== "closed");
  const local = new Map();
  for (const a of open) {
    if (a.provider_id !== "provider_local") continue;
    const group = local.get(a.runner_id) ?? [];
    group.push(a);
    local.set(a.runner_id, group);
  }
  const ownedOneShots = new Set(open.filter((a) => a.provider_id === "provider_local"
    && a.runner_id === "local-" + a.allocation_id).map((a) => a.runner_id));
  const result = identities.filter((r) => !ownedOneShots.has(r.runner_id)
    && (!r.provider_id || r.provider_id === "provider_local")).map((r) => {
    const matches = (local.get(r.runner_id) ?? []).filter((a) => a.spec_id === r.spec_id);
    const ambiguous = (local.get(r.runner_id)?.length ?? 0) > 1 || (
      (local.get(r.runner_id)?.length ?? 0) !== matches.length);
    return {
      ...r,
      active_allocation_id: !ambiguous && matches.length === 1 ? matches[0].allocation_id : null,
      ...(ambiguous ? { matrix_state: "unknown", constrained_reason: "本地身份与分配归属冲突" } : {}),
    };
  });
  for (const a of open) {
    if (!a.provider_id || !a.allocation_id) continue;
    if (a.provider_id === "provider_local" && a.runner_id !== `local-${a.allocation_id}`) continue;
    const p = providers.find((provider) => provider.provider_id === a.provider_id);
    const spec = p?.specs?.find((item) => item.spec_id === a.spec_id);
    const pool = p?.shared_pools?.find((item) => item.spec_ids?.includes(a.spec_id));
    result.push({
      runner_id: a.runner_id?.startsWith("cloud-") || a.provider_id === "provider_local" ? a.runner_id : `cloud-${a.allocation_id}`,
      provider_id: a.provider_id,
      spec_id: a.spec_id,
      display_name: a.gitea_runner_name ?? a.allocation_id,
      gitea_runner_name: a.gitea_runner_name ?? null,
      active_allocation_id: a.allocation_id,
      registration_state: "unknown",
      daemon_state: "unknown",
      matrix_state: "unknown",
      constrained_reason: "分配记录不代表 Runner 当前在线",
      os: spec?.os,
      arch: spec?.arch,
      pool_id: pool?.pool_id,
      updated_at: a.finished_at ?? a.started_at,
    });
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

  async safeQuery(options) {
    try {
      const res = await this.domain.storageQuery({ limit: 500, ...options });
      return extractRows(res);
    } catch {
      return [];
    }
  }

  async getRuntimeDomains() {
    try {
      const runtime = await this.domain.queryRuntime();
      return extractDomains(runtime);
    } catch {
      return {};
    }
  }

  async getOverview() {
    const runtimeDomains = await this.getRuntimeDomains();
    const activeDomainSet = new Set(
      Object.entries(runtimeDomains)
        .filter(([, rt]) => rt.active)
        .map(([did]) => did)
    );
    const providerIds = [...activeDomainSet]
      .filter((did) => did.startsWith("provider_"))
      .sort();

    const providers = [];
    const allResources = [];

    for (const pid of providerIds) {
      const rt = runtimeDomains[pid];
      const [metaRows, specs, resources, quotaRows] = await Promise.all([
        this.safeQuery({ domain: pid, record_id: "state" }),
        this.safeQuery({ domain: pid, category: "spec" }),
        this.safeQuery({ domain: pid, category: "resource" }),
        this.safeQuery({ domain: pid, record_id: "current" }),
      ]);

      const meta = metaRows[0] || {};
      const quota = quotaRows[0] || {
        status: "unknown",
        dimensions: [],
        observed_at: null,
      };
      specs.sort((a, b) => String(a.spec_id || "").localeCompare(String(b.spec_id || "")));

      for (const r of resources) {
        allResources.push({ provider_id: pid, ...r });
      }

      providers.push({
        provider_id: pid,
        display_name: meta.display_name || pid,
        runtime_status: rt.status,
        online: true,
        enabled: Boolean(meta.enabled),
        status: meta.status || "ready",
        status_reason: meta.status_reason ?? null,
        shared_pools: Array.isArray(meta.shared_pools) ? meta.shared_pools : [],
        updated_at: meta.updated_at ?? null,
        specs,
        quota,
        has_settings: this.schemaRegistry.get(pid) !== null,
      });
    }

    const clusterRt = runtimeDomains.cluster || { status: "offline", active: false };
    let clusterMeta = {};
    let runners = [];
    let allocations = [];
    if (clusterRt.active) {
      const [clusterMetaRows, rawRunners, rawAllocations] = await Promise.all([
        this.safeQuery({ domain: "cluster", record_id: "state" }),
        this.safeQuery({ domain: "cluster", category: "runner" }),
        this.safeQuery({ domain: "cluster", category: "allocation" }),
      ]);
      clusterMeta = clusterMetaRows[0] || {};
      allocations = rawAllocations;
      runners = projectRunners(rawRunners, allocations, providers);
    }

    runners.sort((a, b) => {
      const ka = `${a.provider_id || ""}|${a.spec_id || ""}|${a.runner_id || ""}`;
      const kb = `${b.provider_id || ""}|${b.spec_id || ""}|${b.runner_id || ""}`;
      return ka.localeCompare(kb);
    });

    const activeRank = (st) => (st === "creating" || st === "ready" || st === "uncertain" ? 0 : 1);
    allResources.sort((a, b) => {
      const ra = activeRank(String(a.state || "").toLowerCase());
      const rb = activeRank(String(b.state || "").toLowerCase());
      if (ra !== rb) return ra - rb;
      return String(b.updated_at || b.created_at || "").localeCompare(
        String(a.updated_at || a.created_at || "")
      );
    });
    const visibleResources = allResources.slice(0, 50);

    let logs = [];
    try {
      const logRes = await this.domain.queryLogs({ limit: 200 });
      if (logRes && Array.isArray(logRes.logs)) {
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
        logs = (opLogs.length ? opLogs : activeLogs).slice(0, 40);
      }
    } catch {
      logs = [];
    }

    return {
      observed_at: new Date().toISOString(),
      kernel_connected: Object.keys(runtimeDomains).length > 0,
      cluster: {
        domain_id: "cluster",
        runtime_status: clusterRt.status,
        online: clusterRt.active,
        cluster_status: clusterRt.active ? clusterMeta.cluster_status || "ready" : "offline",
        gitea_url: clusterRt.active ? clusterMeta.gitea_url ?? null : null,
        updated_at: clusterRt.active ? clusterMeta.updated_at ?? null : null,
        runners,
        allocations,
      },
      providers,
      resources: visibleResources,
      logs,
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
        values = data.values && typeof data.values === "object" ? data.values : data;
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
