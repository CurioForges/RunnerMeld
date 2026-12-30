
export class OwnerViews {
  constructor(domain, broadcast) {
    this.domain = domain;
    this.broadcast = broadcast;
    this.views = new Map();
    this.active = new Set();
    this.connected = false;
    this.flight = null;
    this.pending = false;
    this.force = false;
  }

  static allowed(id) { return id === "cluster" || /^provider_[a-z0-9_]+$/.test(id); }

  accept(owner, envelope) {
    const { version, revision, view } = envelope ?? {};
    if (!OwnerViews.allowed(owner) || version !== 1 || !Number.isSafeInteger(revision)
      || !view || (owner === "cluster" ? view.domain_id !== owner : view.provider_id !== owner)) return false;
    if (this.connected && !this.active.has(owner)) return false;
    if ((this.views.get(owner)?.revision ?? 0) >= revision) return true;
    this.views.set(owner, { revision, view });
    this.broadcast("dashboard", this.snapshot());
    return true;
  }

  acceptHistory(owner, payload) {
    if (owner !== "cluster" || payload?.version !== 1) return false;
    if (payload.reload === true) {
      this.broadcast("history_reload", {});
      return true;
    }
    if (typeof payload.job?.allocation_id !== "string") return false;
    this.broadcast("history_task", payload.job);
    return true;
  }

  snapshot() {
    const providers = [...this.views].filter(([id]) => id !== "cluster").sort(([a], [b]) => a.localeCompare(b))
      .map(([, view]) => view.view);
    const ownedCluster = this.views.get("cluster");
    const cluster = ownedCluster?.view ?? { online: false, runners: [], matrix_slots: [], active_tasks: [] };
    return { kernel_connected: this.connected, cluster, cluster_revision: ownedCluster?.revision ?? null,
      providers, observed_at: cluster.observed_at ?? null,
      view_status: !this.connected || !cluster.online || [...this.active].some(id => !this.views.has(id))
        || cluster.unavailable_supply?.length ? "incomplete" : "complete" };
  }

  // Only start/reconnect, explicit refresh and Kernel lifecycle changes call this.
  // A normal addressed snapshot never causes an RPC back to its owner.
  sync(discover, { force = false } = {}) {
    this.pending = true;
    this.force ||= force;
    return this.flight ??= (async () => {
      try {
        do {
          this.pending = false;
          const refresh = this.force;
          this.force = false;
          const runtime = await discover();
          if (!runtime) {
            this.connected = false;
            this.broadcast("dashboard", this.snapshot());
            continue;
          }
          const reconnected = !this.connected;
          this.connected = true;
          const previous = this.active;
          this.active = new Set(Object.entries(runtime).filter(([id, row]) => OwnerViews.allowed(id) && row.active)
            .map(([id]) => id));
          const changed = previous.size !== this.active.size || [...previous].some(id => !this.active.has(id));
          for (const id of this.views.keys()) if (!this.active.has(id)) this.views.delete(id);
          this.broadcast("dashboard", this.snapshot());
          await Promise.allSettled([...this.active].filter(id => refresh || !this.views.has(id)
            || ((changed || reconnected) && id === "cluster")).map(async id => {
            const receipt = await this.domain.request(id + ".get_web_view", "GetDashboardView", {}, {}, { timeout: 12000 });
            if (this.active.has(id)) this.accept(id, receipt.data);
          }));
        } while (this.pending);
      } finally {
        this.flight = null;
      }
    })();
  }
}
