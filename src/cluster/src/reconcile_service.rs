//! Live provider supply reader and target-state runner convergence orchestrator.
//!
//! Consumes the Provider-owned supply contract and Cluster allocation ledger
//! without shadowing Provider execution or Gitea task facts.

use crate::allocation::{AllocationRecord, ReleaseCause};
use crate::authority::{external_occupancy, OccupiedResource};
use crate::capacity_solver::{
    quota_priority, solve_capacity, QueuedJobDemand, QuotaSupplyInfo, SharedPoolCapacityInput, SpecCapacityInput,
};
use crate::gitea_client::{
    list_gitea_actions_jobs, list_gitea_runners,
    GiteaActionJob, GiteaRunner,
};
use crate::reconciler::{
    derive_runner_labels, SharedPoolSnapshot, SpecSupply,
};
use crate::service::{extract_rows_strict, fail, now_iso, ClusterService};
use atelier_sdk::DomainExecutionFailed;
use chrono::Utc;
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::num::NonZeroUsize;
use std::sync::Arc;

#[derive(Default)]
pub struct LiveSupplySnapshot {
    pub active_providers: HashSet<String>,
    pub supply_map: HashMap<(String, String), SpecSupply>,
    pub shared_pools: HashMap<(String, String), SharedPoolSnapshot>,
    start_budgets: HashMap<String, StartBudget>,
    budget_blocked_specs: HashSet<(String, String)>,
    pub spec_quotas: HashMap<(String, String), QuotaSupplyInfo>,
    occupied_resources: HashMap<String, Vec<OccupiedResource>>,
    pub(crate) unavailable_providers: Vec<String>,
}

// Timestamps are not state changes. The notification is sent only after the new view is readable.
fn runner_observations_changed(previous: &Value, current: &Value) -> bool {
    previous["gitea_url"] != current["gitea_url"] || previous["runners"] != current["runners"]
}

/// Strictly parses active `provider_*` domain IDs from a `query_runtime` response.
pub(crate) fn parse_active_providers_from_runtime(rt: &Value) -> Result<Vec<String>, String> {
    let mut active_providers = Vec::new();
    if let Some(arr) = rt.get("domains").and_then(Value::as_array) {
        for item in arr {
            let did = item
                .get("domain_id")
                .or_else(|| item.get("domain"))
                .and_then(Value::as_str)
                .unwrap_or("");
            let status = item
                .get("status")
                .or_else(|| item.get("state"))
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_lowercase();
            if did.starts_with("provider_") && status == "active" {
                active_providers.push(did.to_string());
            }
        }
        Ok(active_providers)
    } else if let Some(obj) = rt.get("domains").and_then(Value::as_object) {
        for (did, item) in obj {
            let status = item
                .get("status")
                .or_else(|| item.get("state"))
                .and_then(Value::as_str)
                .or_else(|| item.as_str())
                .unwrap_or("")
                .to_lowercase();
            if did.starts_with("provider_") && status == "active" {
                active_providers.push(did.clone());
            }
        }
        Ok(active_providers)
    } else {
        Err("query_runtime 响应缺少合法的 domains 字段".to_string())
    }
}

#[derive(Deserialize)]
struct ProviderSupply {
    version: u32,
    provider_id: String,
    display_name: String,
    enabled: bool,
    pools: Vec<SharedPoolSnapshot>,
    specs: Vec<ProviderSpec>,
    occupied: Vec<Value>,
    quota: Value,
}

#[derive(Deserialize)]
struct ProviderSpec {
    spec_id: String,
    os: String,
    arch: String,
    managed_runner: bool,
    gpu: Option<String>,
    enabled: bool,
    allocatable: bool,
    supply_stage: String,
    allocatable_reason: Option<String>,
    capacity: usize,
    active_count: usize,
    pool_id: Option<String>,
}

impl ProviderSpec {
    fn blocked_only_by_start_budget(&self) -> bool {
        !self.allocatable && self.supply_stage == "blocked"
            && self.allocatable_reason.as_deref() == Some("circleci_free_budget_insufficient")
    }
}

#[derive(Deserialize)]
struct StartBudget {
    remaining: usize,
    #[serde(rename = "admission_costs")]
    costs: HashMap<String, NonZeroUsize>,
}

impl StartBudget {
    fn count_claim(&mut self, spec_id: &str) {
        if let Some(cost) = self.costs.get(spec_id) {
            self.remaining = self.remaining.saturating_sub(cost.get());
        }
    }

    fn admit(&mut self, spec_id: &str, requested: usize, free_slots: &mut usize) -> usize {
        let Some(cost) = self.costs.get(spec_id).copied().map(NonZeroUsize::get) else {
            return 0;
        };
        let count = requested.min(*free_slots).min(self.remaining / cost);
        self.remaining -= count * cost;
        *free_slots -= count;
        count
    }
}

impl ProviderSupply {
    fn decode(owner: &str, data: Value) -> Result<Self, DomainExecutionFailed> {
        let snapshot: Self = serde_json::from_value(data)
            .map_err(|_| fail("invalid_supply_snapshot", format!("{owner}: invalid contract shape"), true))?;
        if snapshot.version != 1 || snapshot.provider_id != owner {
            return Err(fail("invalid_supply_snapshot", format!("{owner}: incompatible source or version"), true));
        }
        Ok(snapshot)
    }
}

fn pool_solver_input(
    provider_id: &str, pool: &SharedPoolSnapshot, unmatched: impl Fn(&str) -> usize,
) -> SharedPoolCapacityInput {
    SharedPoolCapacityInput {
        provider_id: provider_id.into(), pool_id: pool.pool_id.clone(), limit: pool.limit,
        external_occupied: pool.spec_ids.iter()
            .map(|sid| unmatched(sid))
            .fold(pool.externally_active, usize::saturating_add),
    }
}

/// Reject malformed lists separately from incomplete assignment evidence.
pub(crate) fn validate_gitea_capacity_snapshot(
    queued: &[GiteaActionJob],
    running: &[GiteaActionJob],
    runners: &[GiteaRunner],
) -> Result<(), String> {
    let mut ids = HashSet::new();
    if runners.iter().any(|r| r.id == 0 || !ids.insert(r.id)) {
        return Err("empty or duplicate runner ID".into());
    }
    ids.clear();
    if queued.iter().any(|j| j.id == 0 || j.status != "queued" || !ids.insert(j.id)) {
        return Err("queued jobs snapshot is inconsistent".into());
    }
    if running.iter().any(|j| j.id == 0 || j.status != "in_progress" || !ids.insert(j.id)) {
        return Err("in_progress jobs snapshot is inconsistent".into());
    }
    Ok(())
}

type GiteaCapacitySnapshot = (Vec<GiteaActionJob>, Vec<GiteaActionJob>, Vec<GiteaRunner>);

async fn read_consistent_gitea_capacity<F, Fut>(mut read: F) -> Result<GiteaCapacitySnapshot, String>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<GiteaCapacitySnapshot, String>>,
{
    let first = read().await?;
    let Some(error) = validate_gitea_capacity_snapshot(&first.0, &first.1, &first.2).err() else {
        return Ok(first);
    };
    let running: HashSet<_> = first.1.iter().map(|job| job.id).collect();
    if !first.0.iter().any(|job| running.contains(&job.id)) {
        return Err(error);
    }
    // A claim can land between the two list reads. Read every source again
    // exactly once, never drop or rewrite conflicting rows to make it pass.
    let refreshed = tokio::time::timeout(std::time::Duration::from_secs(3), read())
        .await.map_err(|_| "Gitea capacity reread timed out".to_owned())??;
    validate_gitea_capacity_snapshot(&refreshed.0, &refreshed.1, &refreshed.2)?;
    Ok(refreshed)
}

pub(crate) async fn read_gitea_capacity(
    url: &str, token: &str,
) -> Result<GiteaCapacitySnapshot, String> {
    read_consistent_gitea_capacity(|| async {
        let queued = list_gitea_actions_jobs(url, token, Some("queued")).await?;
        let running = list_gitea_actions_jobs(url, token, Some("in_progress")).await?;
        let runners = list_gitea_runners(url, token).await?;
        Ok((queued, running, runners))
    }).await
}

/// Names are hints for protecting possible assignments, never proof of ownership or
/// execution. A valid explicit ID does not depend on a globally unique name.
pub(crate) struct GiteaAssignments<'a> {
    by_id: HashMap<u64, &'a GiteaRunner>,
    runner_names: HashSet<&'a str>,
    busy_ids: HashSet<u64>,
    unresolved: Vec<(&'a GiteaActionJob, HashSet<u64>)>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum AllocationCapacity {
    Executing,
    Idle,
    Starting,
    Releasing,
    Uncertain,
}

impl<'a> GiteaAssignments<'a> {
    pub(crate) fn new(running: &'a [GiteaActionJob], runners: &'a [GiteaRunner]) -> Self {
        let by_id: HashMap<_, _> = runners.iter().map(|r| (r.id, r)).collect();
        let runner_names = runners.iter().map(|r| r.name.as_str()).collect();
        let mut busy_ids = HashSet::new();
        let mut unresolved = Vec::new();
        for job in running {
            let name = job.runner_name.as_deref().filter(|name| !name.trim().is_empty());
            if let Some(id) = job.runner_id.filter(|id|
                by_id.get(id).is_some_and(|r| name.is_none_or(|name| r.name == name)))
            {
                busy_ids.insert(id);
                continue;
            }
            let candidates = runners.iter()
                .filter(|r| Some(r.id) == job.runner_id || name == Some(r.name.as_str()))
                .map(|r| r.id).collect();
            unresolved.push((job, candidates));
        }
        Self { by_id, runner_names, busy_ids, unresolved }
    }

    fn observed(&self, a: &AllocationRecord, instance: &str) -> Option<&'a GiteaRunner> {
        if a.gitea_url.as_deref() != Some(instance) {
            return None;
        }
        self.by_id.get(&a.gitea_runner_id?).copied()
            .filter(|r| a.gitea_runner_name.as_deref() == Some(r.name.as_str()))
    }

    pub(crate) fn capacity(&self, a: &AllocationRecord, instance: &str) -> AllocationCapacity {
        use AllocationCapacity::*;

        match a.session_phase.as_str() {
            "requesting" => return Starting,
            "releasing" => return Releasing,
            "executing" if a.start_authorized && a.resource_id.is_some() => {}
            _ => return Uncertain,
        }

        let observed = self.observed(a, instance);
        if observed.is_some_and(|runner| self.busy(runner)) {
            return Executing;
        }
        if self.protects(a.gitea_runner_id, &a.labels) {
            return Uncertain;
        }

        match observed {
            Some(runner) if runner.ephemeral && !runner.disabled => match runner.status.as_str() {
                "online" => Idle,
                "offline" => Starting,
                _ => Uncertain,
            },
            // Without a native ID, an observed name or claim may be a lost
            // registration receipt. It cannot supply another queued job.
            None if a.gitea_runner_id.is_none()
                && a.gitea_url.as_deref() == Some(instance)
                && a.gitea_runner_name.as_deref().is_some_and(|name| {
                    !name.is_empty()
                        && !self.runner_names.contains(name)
                        && !self.unresolved.iter().any(|(job, _)| job.runner_name.as_deref() == Some(name))
                }) => Starting,
            _ => Uncertain,
        }
    }

    fn missing_owned_runner(&self, a: &AllocationRecord, instance: &str) -> bool {
        a.session_phase == "executing"
            && a.start_authorized
            && a.resource_id.is_some()
            && a.gitea_url.as_deref() == Some(instance)
            && a.gitea_runner_id.is_some_and(|id| id > 0 && !self.by_id.contains_key(&id))
            && a.gitea_runner_name.as_deref().is_some_and(|name|
                !name.is_empty() && !self.runner_names.contains(name))
            && !self.unresolved.iter().any(|(j, _)|
                j.runner_id == a.gitea_runner_id
                || j.runner_name.as_deref().is_some_and(|n| Some(n) == a.gitea_runner_name.as_deref()))
            && !self.protects(a.gitea_runner_id, &a.labels)
    }

    fn busy(&self, runner: &GiteaRunner) -> bool {
        runner.busy || self.busy_ids.contains(&runner.id)
    }

    fn protects(&self, runner_id: Option<u64>, labels: &[String]) -> bool {
        self.unresolved.iter().any(|(job, candidates)| {
            if candidates.is_empty() {
                job.labels.is_empty() || crate::capacity_solver::matches_labels(labels, &job.labels)
            } else {
                runner_id.is_some_and(|id| candidates.contains(&id))
            }
        })
    }
}

impl ClusterService {
    /// The Provider combines its facts in one response. Cluster only applies
    /// scheduling policy for the current supply.
    pub async fn read_live_supply(&self, for_matrix: bool) -> Result<LiveSupplySnapshot, DomainExecutionFailed> {
        let runtime = self.sdk.query_runtime(json!({})).await
            .map_err(|_| fail("runtime_unavailable", "Kernel runtime unavailable", true))?;
        let providers = parse_active_providers_from_runtime(&runtime)
            .map_err(|err| fail("runtime_unavailable", err, true))?;
        let mut view = LiveSupplySnapshot::default();
        let now = Utc::now();
        for provider in providers {
            let response = self.sdk.request(
                &format!("{provider}.get_cluster_supply"), "GetClusterSupply", json!({}),
                json!({}), Some(std::time::Duration::from_secs(4)),
            ).await
                .map_err(|err| {
                    let code = err.data["error"]["code"].as_str()
                        .filter(|code| matches!(*code, "storage_error" | "invalid_supply_snapshot" | "invalid_request" | "unauthorized"))
                        .unwrap_or(&err.status);
                    let mut error = fail("provider_supply_unavailable", format!("{provider}: {code}"), true);
                    error.0["error"]["details"] = json!({"provider_id":provider,
                        "cause":code,"request_id":err.message_id});
                    error
                })
                .and_then(|reply| ProviderSupply::decode(&provider, reply.data))
                .and_then(|snapshot| {
                    OccupiedResource::from_snapshot(&snapshot.occupied)
                        .map(|occupied| (snapshot, occupied))
                        .map_err(|err| fail("invalid_supply_snapshot", format!("{provider}: {err}"), true))
                });
            let (snapshot, occupied) = match response {
                Ok(snapshot) => {
                    self.supply_errors.lock().await.remove(&provider);
                    snapshot
                }
                Err(error) => {
                    let cause = error.0["error"]["message"].as_str().unwrap_or("Supply unavailable").to_owned();
                    let changed = self.supply_errors.lock().await.insert(provider.clone(), cause.clone())
                        .as_deref() != Some(cause.as_str());
                    if changed {
                        let _ = self.sdk.log("WARN", &cause, error.0["error"]["details"].clone()).await;
                    }
                    if !for_matrix { return Err(error); }
                    view.unavailable_providers.push(provider);
                    continue;
                }
            };
            view.active_providers.insert(provider.clone());
            let ids: Vec<String> = snapshot.specs.iter().map(|s| s.spec_id.clone()).collect();
            for spec in snapshot.specs {
                if !for_matrix && spec.blocked_only_by_start_budget() {
                    view.budget_blocked_specs.insert((provider.clone(), spec.spec_id.clone()));
                }
                let managed_runner = spec.managed_runner && matches!(spec.os.as_str(), "linux" | "windows" | "macos")
                    && matches!(spec.arch.as_str(), "x64" | "arm64");
                view.supply_map.insert((provider.clone(), spec.spec_id.clone()), SpecSupply {
                    provider_id: provider.clone(), provider_display_name: snapshot.display_name.clone(),
                    spec_id: spec.spec_id, os: spec.os, arch: spec.arch, gpu: spec.gpu, managed_runner,
                    provider_enabled: snapshot.enabled, spec_enabled: spec.enabled, allocatable: spec.allocatable,
                    supply_stage: spec.supply_stage, capacity: spec.capacity,
                    active_count: spec.active_count, pool_id: spec.pool_id,
                });
            }
            for pool in snapshot.pools {
                view.shared_pools.insert((provider.clone(), pool.pool_id.clone()), pool);
            }
            view.occupied_resources.insert(provider.clone(), occupied);
            if !for_matrix {
                let authoritative = snapshot.quota["status"] == "authoritative";
                for dim in snapshot.quota["dimensions"].as_array().into_iter().flatten() {
                    if dim.get("admission_costs").is_some() {
                        let budget = serde_json::from_value(dim.clone())
                            .map_err(|_| fail("invalid_supply_snapshot", "Invalid shared admission budget", true))?;
                        view.start_budgets.insert(provider.clone(), budget);
                    }
                    let info = QuotaSupplyInfo {
                        authoritative,
                        limit: dim["limit"].as_f64().unwrap_or(0.0),
                        remaining: dim["remaining"].as_f64().unwrap_or(0.0),
                        hard_limit_remaining: dim["hard_limit_remaining"].as_f64().unwrap_or(0.0),
                        days_until_reset: dim["reset_at"].as_str()
                            .and_then(|ts| chrono::DateTime::parse_from_rfc3339(ts).ok())
                            .map(|ts| ((ts.with_timezone(&Utc) - now).num_seconds() as f64 / 86400.0).max(1.0)),
                    };
                    let scoped: Vec<&str> = dim["spec_ids"].as_array().into_iter().flatten().filter_map(Value::as_str).collect();
                    let targets = if scoped.is_empty() { ids.iter().map(String::as_str).collect() } else { scoped };
                    for sid in targets {
                        let stored = view.spec_quotas.entry((provider.clone(), sid.into())).or_insert_with(|| info.clone());
                        if quota_priority(&provider, Some(&info)) < quota_priority(&provider, Some(stored)) {
                            *stored = info.clone();
                        }
                    }
                }
            }
        }
        Ok(view)
    }

    async fn publish_runner_observations(&self, gitea_url: &str, observed_at: &str, runners: serde_json::Map<String, Value>) {
        const KEY: &str = "runner_observations";
        let current = json!({ "gitea_url": gitea_url, "observed_at": observed_at, "runners": runners });
        let previous = match self.sdk.storage_query(json!({"record_id": KEY, "limit": 1})).await {
            Ok(response) => extract_rows_strict(&response, KEY, false).ok().and_then(|rows| rows.into_iter().next()),
            Err(_) => None,
        };
        if previous.as_ref().is_some_and(|row| !runner_observations_changed(row, &current)) {
            return;
        }
        match self.sdk.storage_insert(KEY, KEY, current, true).await {
            Ok(_) => self.notify_changed(KEY, Some(KEY)).await,
            Err(err) => {
                let _ = self.sdk.log("WARN", &format!("Runner observation publication failed: {err}"), json!({})).await;
            }
        }
    }

    pub async fn run_reconcile(self: &Arc<Self>) -> Result<Value, DomainExecutionFailed> {
        let (
            hard_stop_allocations,
            to_start,
            planned_config,
            deferred_drain,
            capacity_plan_json,
            total,
            online,
            now,
            incomplete_actions,
        ) = {
            let _reconcile_guard = self.reconcile_lock.lock().await;
            let now = now_iso();

            let cfg_phase1 = self.load_config().await?;
            let gitea_url = crate::gitea_client::normalize_gitea_url(&cfg_phase1.gitea_url);
            let mut incomplete_actions = Vec::new();

            // Phase 3a (A01): Read authoritative Gitea snapshot & reconcile existing cloud allocations
            // BEFORE mutating capacity targets. Any Gitea API failure fails closed (no destructive
            // scale-down and no blind scale-up) and keeps `reconciled: false`.
            let gitea_authority = if !cfg_phase1.admin_api_token.trim().is_empty()
                && !gitea_url.trim().is_empty()
            {
                match read_gitea_capacity(&gitea_url, &cfg_phase1.admin_api_token).await {
                    Ok(snapshot) => Some(snapshot),
                    Err(error) => {
                        incomplete_actions.push("gitea_authority_snapshot_failed".to_string());
                        let _ = self.sdk.log("WARN", &format!("Gitea authority snapshot failed: {error}"), json!({})).await;
                        None
                    }
                }
            } else {
                incomplete_actions.push("gitea_configuration_missing".to_string());
                None
            };

            if let Some((_, jobs, _)) = &gitea_authority {
                if let Err(error) = self.recover_completed_jobs(&gitea_url, &cfg_phase1.admin_api_token, jobs).await {
                    incomplete_actions.push("gitea_job_recovery_failed".into());
                    let _ = self.sdk.log("WARN", "Could not recover completed jobs",
                        json!({"code":error.0["error"]["code"]})).await;
                }
            }

            // The provider snapshot is advisory. CreateResource rechecks the
            // live ledger under the Provider's admission lock.
            let snapshot = self.read_live_supply(false).await?;
            let active_providers = snapshot.active_providers;
            let supply = snapshot.supply_map;
            let shared_pools = snapshot.shared_pools;
            let mut start_budgets = snapshot.start_budgets;
            let budget_blocked_specs = snapshot.budget_blocked_specs;
            let spec_quotas = snapshot.spec_quotas;
            let occupied_resources = snapshot.occupied_resources;

            let mut free_budget_slots: HashMap<_, _> = shared_pools.iter()
                .filter(|((pid, _), _)| start_budgets.contains_key(pid))
                .map(|(key, pool)| (key.clone(), pool.limit.saturating_sub(pool.active.saturating_add(pool.reserved))))
                .collect();

            // One allocation snapshot, one capacity solve, then plan side effects.
            let (
                hard_stop_allocations,
                    to_start,
                    deferred_drain,
                capacity_plan_json,
                total,
                online,
            ) = {
                let _guard = self.state_lock.lock().await;
                let cfg_snap = self.load_config().await?;
                if cfg_snap != cfg_phase1 {
                    return Err(fail("stale_reconcile_config", "配置已变更；放弃旧的容量计划", true));
                }
                let mut open_allocs = self.load_open_allocations().await?;
                let gitea = gitea_authority.as_ref().map(|(queued, running, runners)|
                    (queued, running, GiteaAssignments::new(running, runners)));
                if let Some((_, _, assignments)) = &gitea {
                    for a in &mut open_allocs {
                        if !assignments.missing_owned_runner(a, &gitea_url) { continue; }
                        match self.plan_terminal_host_stop(a).await {
                            Ok(_) => {}
                            Err(_) => incomplete_actions.push(format!("terminal_host_release_unverified:{}", a.allocation_id)),
                        }
                    }
                }
                // Retain observations before exposing them to readers. A later
                // snapshot that omits the job leaves its durable evidence intact.
                let mut observed_runners = serde_json::Map::new();
                if let Some((_, jobs, assignments)) = &gitea {
                    for a in &open_allocs {
                        if let Some(r) = assignments.observed(a, &gitea_url) {
                            let state = if assignments.busy(r) { "busy" }
                                else if assignments.protects(a.gitea_runner_id, &a.labels) { "unknown" }
                                else if r.disabled || r.status == "offline" { "offline" }
                                else if r.status == "online" { "idle" } else { "unknown" };
                            let job = crate::resource_jobs::project_job(a, &gitea_url, jobs);
                            if let Some(job) = &job {
                                if self.retain_observed_job(a, &gitea_url, job).await.is_err() {
                                    incomplete_actions.push(format!("gitea_job_observation_unretained:{}", a.allocation_id));
                                }
                            }
                            observed_runners.insert(a.allocation_id.clone(), json!({
                                "runner_id": r.id, "runner_name": r.name, "state": state,
                                "job": job,
                            }));
                        }
                    }
                }
                self.publish_runner_observations(&gitea_url, &now, observed_runners).await;
                let mut external_by_spec = HashMap::new();
                for (pid, resources) in &occupied_resources {
                    let (external, matched) = external_occupancy(pid, resources, &open_allocs)
                        .map_err(|e| fail("resource_snapshot_unavailable", e, true))?;
                    if let Some(budget) = start_budgets.get_mut(pid) {
                        // Provider balance already excludes matched resources.
                        // A Cluster intent without a provider debit still has
                        // a claim on the balance while it can become a create.
                        for a in open_allocs.iter().filter(|a| a.provider_id == *pid
                            && a.resource_id.is_none() && !matched.contains(a.allocation_id.as_str()))
                        {
                            budget.count_claim(&a.spec_id);
                            if let Some(pool_id) = supply.get(&(pid.clone(), a.spec_id.clone()))
                                .and_then(|spec| spec.pool_id.as_ref())
                            {
                                if let Some(slots) = free_budget_slots.get_mut(&(pid.clone(), pool_id.clone())) {
                                    *slots = slots.saturating_sub(1);
                                }
                            }
                        }
                    }
                    for (spec, count) in external {
                        external_by_spec.insert((pid.clone(), spec), count);
                    }
                }
                for a in &open_allocs {
                    if a.session_phase == "releasing" {
                        let reason = "allocation_release_pending";
                        incomplete_actions.push(format!("{reason}:{}", a.allocation_id));
                    } else if matches!(a.session_phase.as_str(), "uncertain" | "unresolved_uncertain") {
                        incomplete_actions.push(format!("allocation_ownership_unknown:{}", a.allocation_id));
                    }
                }
                let mut hard_stop_allocations: Vec<_> = open_allocs.iter().filter(|a| {
                    a.session_phase != "releasing" && supply.get(&(a.provider_id.clone(), a.spec_id.clone()))
                        .is_some_and(|s| s.supply_stage == "hard_limit")
                }).map(|a| (a.runner_id.clone(), a.allocation_id.clone())).collect();
                hard_stop_allocations.sort();
                hard_stop_allocations.dedup();
                let mut to_start = Vec::new();
                let mut deferred_drain = Vec::new();
                let mut capacity_plan_json: Value = Value::Null;
                let mut online = 0;


                // A01: Solve global capacity targets when authoritative Gitea snapshot is available.
                if let Some((queued_jobs, _, assignments)) = &gitea {
                    if !assignments.unresolved.is_empty() {
                        incomplete_actions.push("gitea_job_assignment_unknown".into());
                    }
                    online = open_allocs.iter()
                        .filter_map(|a| assignments.observed(a, &gitea_url))
                        .filter(|r| r.status == "online")
                        .map(|r| r.id).collect::<HashSet<_>>().len();

                    let demand_jobs: Vec<QueuedJobDemand> = queued_jobs
                        .iter()
                        .map(|j| QueuedJobDemand {
                            job_id: j.id,
                            labels: j.labels.clone(),
                        })
                        .collect();

                    let now_inst = tokio::time::Instant::now();
                    let cooled_specs: HashSet<_> = {
                        let mut rt = self.runtime.lock().await;
                        rt.spec_failure_cooldowns.retain(|_, exp| *exp > now_inst);
                        rt.spec_failure_cooldowns.keys().cloned().collect()
                    };
                    // Build spec-level lifecycle counts & solver inputs
                    let mut spec_inputs: Vec<SpecCapacityInput> = Vec::with_capacity(supply.len());
                    for (key, sup) in &supply {
                        let (pid, sid) = key;
                        let labels = derive_runner_labels(pid, &sup.os, &sup.arch, sup.gpu.as_deref());

                        let mut executing = 0usize;
                        let mut idle = 0usize;
                        let mut starting = 0usize;
                        let mut releasing = 0usize;
                        let mut uncertain = 0usize;

                        for a in open_allocs.iter().filter(|a| a.provider_id == *pid && a.spec_id == *sid) {
                            match assignments.capacity(a, &gitea_url) {
                                AllocationCapacity::Executing => executing += 1,
                                AllocationCapacity::Idle => idle += 1,
                                AllocationCapacity::Starting => starting += 1,
                                AllocationCapacity::Releasing => releasing += 1,
                                AllocationCapacity::Uncertain => uncertain += 1,
                            }
                        }
                        if starting > 0 {
                            incomplete_actions.push(format!("runner_start_pending:{pid}/{sid}"));
                        }
                        let eligible = sup.provider_enabled && sup.spec_enabled && sup.managed_runner
                            && !cooled_specs.contains(key) && active_providers.contains(pid);
                        let can_start = eligible && sup.allocatable;
                        let retain_only = eligible && budget_blocked_specs.contains(key);
                        let mut capacity = sup.capacity.saturating_sub(
                            external_by_spec.get(key).copied().unwrap_or(0));
                        if retain_only {
                            // A budget block can retain occupied capacity but
                            // contributes no scale-up edges to the solver.
                            capacity = capacity.min(executing + idle + starting + releasing + uncertain);
                        }

                        spec_inputs.push(SpecCapacityInput {
                            provider_id: pid.clone(),
                            spec_id: sid.clone(),
                            labels,
                            enabled: sup.provider_enabled && sup.spec_enabled,
                            allocatable: can_start || retain_only,
                            capacity,
                            executing,
                            idle,
                            starting,
                            releasing,
                            uncertain,
                            pool_id: sup.pool_id.clone(),
                            quota: spec_quotas.get(&(pid.clone(), sid.clone())).cloned(),
                        });
                    }

                    let pool_inputs: Vec<SharedPoolCapacityInput> = shared_pools
                        .iter()
                        .map(|((pid, _), p)| pool_solver_input(pid, p, |sid|
                            external_by_spec.get(&(pid.clone(), sid.to_string())).copied().unwrap_or(0)))
                        .collect();

                    let solve_out = solve_capacity(&demand_jobs, &spec_inputs, &pool_inputs)
                        .map_err(|reason| fail("invalid_capacity_snapshot", reason, false))?;
                    let mut skipped_starts = 0;
                    let mut targets = Vec::with_capacity(spec_inputs.len());
                    spec_inputs.sort_unstable_by(|a, b| (&a.provider_id, &a.spec_id).cmp(&(&b.provider_id, &b.spec_id)));

                    // Spend one provisional balance and one pool headroom in
                    // spec order. The planner does not rematch skipped jobs.
                    for sp in &spec_inputs {
                        let key = (sp.provider_id.clone(), sp.spec_id.clone());
                        let spec = &supply[&key];
                        let mut desired = solve_out.target_map[&key];
                        let current = sp.executing + sp.idle + sp.starting;
                        if desired > current && spec.allocatable {
                            let requested = desired - current;
                            let admitted = if let Some(budget) = start_budgets.get_mut(&key.0) {
                                spec.pool_id.as_ref()
                                    .and_then(|id| free_budget_slots.get_mut(&(key.0.clone(), id.clone())))
                                    .map_or(0, |slots| budget.admit(&key.1, requested, slots))
                            } else {
                                requested
                            };
                            let skipped = requested - admitted;
                            skipped_starts += skipped;
                            desired -= skipped;
                            if admitted > 0 {
                                if cfg_snap.default_registration_token.trim().is_empty() {
                                    incomplete_actions.push(format!("missing_registration_token:{}/{}", key.0, key.1));
                                } else {
                                    to_start.extend(std::iter::repeat_n(spec.clone(), admitted));
                                }
                            }
                        }
                        targets.push(json!({"provider_id": key.0, "spec_id": key.1, "desired": desired}));
                        let mut excess = Vec::new();
                        for a in open_allocs.iter().filter(|a| {
                            a.provider_id == sp.provider_id && a.spec_id == sp.spec_id
                        }) {
                            let observed = assignments.observed(a, &gitea_url);
                            if observed.is_some_and(|r| assignments.busy(r))
                                || (!a.before_start() && assignments.protects(a.gitea_runner_id, &a.labels)) {
                                continue;
                            }
                            if queued_jobs.is_empty() && a.before_start()
                                && matches!(a.session_phase.as_str(), "uncertain" | "unresolved_uncertain")
                            {
                                deferred_drain.push(a.allocation_id.clone());
                            } else if desired < current {
                                let pending = occupied_resources.get(&a.provider_id)
                                    .is_some_and(|rows| rows.iter().any(|r| r.matches_waiting(a)));
                                let priority = if a.before_start() { 0 }
                                    else if pending { 1 }
                                    else if a.session_phase == "executing" && observed.is_some_and(|r|
                                        r.ephemeral && a.gitea_runner_id == Some(r.id)
                                        && r.status == "online" && !r.disabled) { 2 }
                                    else { continue; };
                                excess.push((priority, &a.allocation_id));
                            }
                        }
                        excess.sort_unstable();
                        deferred_drain.extend(excess.into_iter().take(current.saturating_sub(desired))
                            .map(|(_, id)| id.clone()));

                    }

                    let unfulfilled = solve_out.unfulfilled_demand + skipped_starts;
                    if unfulfilled > 0 {
                        for ((pid, sid), spec) in &supply {
                            if spec.provider_enabled && spec.spec_enabled && !spec.managed_runner {
                                incomplete_actions.push(format!("runner_capability_unsupported:{pid}/{sid}"));
                            }
                        }
                        if !cooled_specs.is_empty() {
                            incomplete_actions.push("capacity_cooldown_pending".into());
                        }
                    }
                    capacity_plan_json = json!({
                        "matched_jobs": solve_out.matched_jobs - skipped_starts,
                        "unfulfilled_demand": unfulfilled,
                        "target_capacity": targets,
                    });
                }

                // Persist the whole admitted batch while planning is exclusive. A
                // newer pass must see the slots even before provider I/O starts.
                let mut reservations = Vec::new();
                if !to_start.is_empty() {
                    if !cfg_snap.allow_instance_token_lookup {
                        incomplete_actions.push("instance_token_lookup_not_authorized".into());
                    } else if let Err(reason) = crate::gitea_client::verify_instance_registration_token(
                        &cfg_snap.gitea_url, &cfg_snap.admin_api_token, &cfg_snap.default_registration_token,
                    ).await {
                        incomplete_actions.push(reason.into());
                    } else {
                        for spec in &to_start {
                            match self.reserve_one_shot_capacity(spec, &cfg_snap).await {
                                Ok(a) => reservations.push(a),
                                Err(reason) => {
                                    incomplete_actions.push(format!("{reason}:{}/{}", spec.provider_id, spec.spec_id));
                                    break;
                                }
                            }
                        }
                    }
                }

                (
                    hard_stop_allocations, reservations,
                    deferred_drain, capacity_plan_json, open_allocs.len(), online,
                )
            };
            (
                hard_stop_allocations, to_start,
                cfg_phase1, deferred_drain, capacity_plan_json, total, online, now, incomplete_actions,
            )
        };

        let mut incomplete_actions = incomplete_actions;
        for (rid, alloc_id) in &hard_stop_allocations {
            // Provider hard limit is an explicit authorization, not queue shrink.
            if self.release_owned_capacity(rid, alloc_id, ReleaseCause::ProviderHardLimit).await {
                incomplete_actions.push(format!("hard_limit_release_pending:{alloc_id}"));
            } else {
                incomplete_actions.push(format!("hard_limit_release_unknown:{alloc_id}"));
            }
        }

        let mut deferred_specs = HashSet::new();
        let planned_withdrawals = deferred_drain.iter().map(String::as_str).collect();
        for a in to_start {
            let key = (a.provider_id.clone(), a.spec_id.clone());
            if deferred_specs.contains(&key) {
                // No cloud effect is possible for this unpublished reservation.
                if !self.release_owned_capacity(&a.runner_id, &a.allocation_id, ReleaseCause::NeverStarted).await {
                    incomplete_actions.push(format!("withdraw_release_unknown:{}", a.allocation_id));
                }
                continue;
            }
            let result = self.start_reserved_capacity(
                &a.allocation_id, &planned_config, &planned_withdrawals,
            ).await;
            match result {
                Ok(()) => incomplete_actions.push(format!("runner_start_pending:{}/{}", key.0, key.1)),
                Err(reason) => {
                    incomplete_actions.push(format!("{reason}:{}/{}", key.0, key.1));
                    deferred_specs.insert(key);
                }
            }
        }
        for allocation_id in deferred_drain {
            match self.withdraw_excess(&allocation_id, &planned_config).await {
                Ok("withdraw_already_accounted") => {}
                Ok(reason) | Err(reason) => incomplete_actions.push(format!("{reason}:{allocation_id}")),
            }
        }
        incomplete_actions.sort();
        incomplete_actions.dedup();

        let fully_converged = incomplete_actions.is_empty();
        let status = if fully_converged {
            "converged"
        } else if incomplete_actions.iter().any(|reason| reason.contains("unknown")
            || reason.contains("snapshot_failed") || reason.contains("unverified")) {
            "unknown"
        } else if incomplete_actions.iter().all(|reason| reason.starts_with("runner_start_pending:") || reason.starts_with("hard_limit_release_pending:") || reason.starts_with("runner_graceful_exit_pending:") || reason.starts_with("allocation_release_pending:") || reason.starts_with("withdraw_release_pending:")) {
            "progressing"
        } else {
            "blocked"
        };
        Ok(json!({
            "status": status,
            "reconciled": fully_converged,
            "partial_convergence": !fully_converged,
            "incomplete_actions": incomplete_actions,
            "capacity_plan": capacity_plan_json,
            "total_runners": total,
            "online_runners": online,
            "changed_runners": Vec::<String>::new(),
            "observed_at": now,
        }))
    }

}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn proposed_mixed_starts_spend_one_balance_and_shared_headroom() {
        let mut budget: StartBudget = serde_json::from_value(json!({
            "remaining": 782, "admission_costs": {"linux": 100, "windows": 400, "mac": 2000}
        })).unwrap();
        let mut slots = 5;
        assert_eq!(budget.admit("linux", 3, &mut slots), 3);
        assert_eq!(budget.admit("windows", 2, &mut slots), 1);
        assert_eq!(budget.admit("mac", 1, &mut slots), 0);
        assert_eq!((budget.remaining, slots), (82, 1));

        budget.remaining = 500;
        budget.count_claim("linux");
        assert_eq!(budget.admit("windows", 2, &mut slots), 1);
        assert_eq!((budget.remaining, slots), (0, 0));
        budget.remaining = 782;
        assert_eq!(budget.admit("linux", 3, &mut slots), 0);
        assert_eq!(budget.remaining, 782);
    }

    #[test]
    fn only_a_budget_block_allows_reusing_existing_capacity() {
        let mut spec: ProviderSpec = serde_json::from_value(json!({
            "spec_id": "windows", "os": "windows", "arch": "x64", "managed_runner": true,
            "enabled": true, "allocatable": false, "supply_stage": "blocked",
            "allocatable_reason": "circleci_free_budget_insufficient", "capacity": 3, "active_count": 1
        })).unwrap();
        assert!(spec.blocked_only_by_start_budget());
        spec.allocatable_reason = Some("circleci_host_not_configured".into());
        assert!(!spec.blocked_only_by_start_budget());
        spec.allocatable_reason = Some("circleci_free_budget_insufficient".into());
        spec.supply_stage = "hard_limit".into();
        assert!(!spec.blocked_only_by_start_budget());
    }

    #[test]
    fn runner_observation_events_track_busy_idle_and_disappearance_not_time() {
        let busy = json!({"gitea_url":"https://gitea.example","observed_at":"t1","runners":{
            "a":{"runner_id":7,"runner_name":"r","state":"busy"}
        }});
        let mut next = busy.clone();
        next["observed_at"] = json!("t2");
        assert!(!runner_observations_changed(&busy, &next));
        next["runners"]["a"]["state"] = json!("idle");
        assert!(runner_observations_changed(&busy, &next));
        assert!(runner_observations_changed(&next, &busy));
        assert!(runner_observations_changed(&busy, &json!({"gitea_url":"https://gitea.example","runners":{}})));
    }

    #[test]
    fn rejects_missing_runtime_and_incompatible_provider_contract() {
        assert!(parse_active_providers_from_runtime(&json!({})).is_err());
        assert!(parse_active_providers_from_runtime(&json!({"domains":"bad"})).is_err());
        assert!(parse_active_providers_from_runtime(&json!({"domains":[]})).unwrap().is_empty());
        let mut data = json!({"version":1,"provider_id":"provider_local","display_name":"Local",
            "enabled":true,"pools":[],"specs":[],"occupied":[],"linked":{},"quota":{}});
        assert!(ProviderSupply::decode("provider_local", data.clone()).is_ok());
        assert!(ProviderSupply::decode("provider_cnb", data.clone()).is_err());
        data["version"] = json!(2);
        assert!(ProviderSupply::decode("provider_local", data).is_err());
        assert!(ProviderSupply::decode("provider_local", json!({})).is_err());
    }

    #[tokio::test]
    async fn claim_between_gitea_reads_retries_once_without_sanitizing_conflicts() {
        let job = |status: &str| GiteaActionJob {
            id: 7, status: status.into(), labels: vec!["linux".into()], runner_id: Some(3),
            runner_name: None, display: None, name: String::new(),
        };
        let mixed = || (vec![job("queued")], vec![job("in_progress")], vec![]);
        let mut reads = 0;
        let snapshot = read_consistent_gitea_capacity(|| {
            reads += 1;
            std::future::ready(Ok(if reads == 1 { mixed() } else {
                (vec![], vec![job("in_progress")], vec![])
            }))
        }).await.unwrap();
        assert_eq!(reads, 2);
        assert!(snapshot.0.is_empty());
        assert_eq!(snapshot.1[0].id, 7);

        reads = 0;
        assert!(read_consistent_gitea_capacity(|| {
            reads += 1;
            std::future::ready(Ok(mixed()))
        }).await.is_err());
        assert_eq!(reads, 2);
    }

    #[test]
    fn inconsistent_gitea_views_do_not_feed_the_capacity_solver() {
        let queued = GiteaActionJob {
            display: None, id: 1, status: "queued".into(), runner_name: None, runner_id: None, name: String::new(),
            labels: vec!["linux".into()],
        };
        let mut running = GiteaActionJob {
            display: None, id: 2, status: "in_progress".into(),
            runner_name: Some("runner-a".into()), ..queued.clone()
        };
        let runner = GiteaRunner {
            id: 3, busy: true, name: "runner-a".into(), status: "online".into(), disabled: false, ephemeral: false,
        };
        let q = std::slice::from_ref(&queued);
        let r = std::slice::from_ref(&runner);
        assert!(validate_gitea_capacity_snapshot(q, std::slice::from_ref(&running), r).is_ok());
        assert!(validate_gitea_capacity_snapshot(q, std::slice::from_ref(&running), &[]).is_ok());
        assert!(validate_gitea_capacity_snapshot(q, &[], &[runner.clone(), runner.clone()]).is_err());
        running.id = queued.id;
        assert!(validate_gitea_capacity_snapshot(q, std::slice::from_ref(&running), r).is_err());
        running.id = 2;
        running.runner_name = None;
        assert!(validate_gitea_capacity_snapshot(q, &[running], r).is_ok());
    }

    #[test]
    fn unregistered_terminal_candidate_never_overrides_a_live_or_conflicting_identity() {
        let allocation = serde_json::from_value::<crate::allocation::AllocationRecord>(json!({
            "allocation_id":"a", "runner_id":"a", "provider_id":"provider_circleci", "spec_id":"linux-x64",
            "resource_id":"resource-a", "gitea_url":"https://gitea.example", "gitea_runner_id":589,
            "gitea_runner_name":"rm-a", "create_op_id":"op-cr-a", "create_authorized":true,
            "start_authorized":true, "labels":["linux-x64"], "cleanup_pending":false,
            "session_phase":"executing", "started_at":"2026-12-10T21:16:08Z"
        })).unwrap();
        let url = "https://gitea.example";
        assert!(GiteaAssignments::new(&[], &[]).missing_owned_runner(&allocation, url));
        assert!(!GiteaAssignments::new(&[], &[]).missing_owned_runner(&allocation, "https://other.example"));
        let collision = GiteaRunner {
            id: 999, name:"rm-a".into(), status:"offline".into(), busy:false, disabled:false, ephemeral:true,
        };
        assert!(!GiteaAssignments::new(&[], &[collision]).missing_owned_runner(&allocation, url));
        let running = GiteaActionJob {
            display:None, id:786, name:"publish".into(), status:"in_progress".into(),
            labels:vec!["unrelated-label".into()], runner_id:Some(589), runner_name:None,
        };
        assert!(!GiteaAssignments::new(&[running], &[]).missing_owned_runner(&allocation, url));
    }

    #[test]
    fn duplicate_names_do_not_override_explicit_ids_or_own_unrelated_runners() {
        let runners = [3, 4, 5].map(|id| GiteaRunner {
            id, busy: false, name: if id == 5 { "other" } else { "debian" }.into(),
            status: "offline".into(), disabled: false, ephemeral: false,
        });
        let job = GiteaActionJob {
            display: None, id: 1, status: "in_progress".into(), runner_name: Some("debian".into()),
            runner_id: Some(4), name: String::new(), labels: vec!["linux".into()],
        };
        assert!(validate_gitea_capacity_snapshot(&[], &[], &runners).is_ok());
        assert!(validate_gitea_capacity_snapshot(&[], std::slice::from_ref(&job), &runners).is_ok());
        let observed = GiteaAssignments::new(std::slice::from_ref(&job), &runners);
        assert!(observed.busy(&runners[1]));
        assert!(!observed.busy(&runners[0]));
        assert!(observed.unresolved.is_empty());

        let unknown = [GiteaActionJob { runner_id: None, ..job.clone() }];
        let observed = GiteaAssignments::new(&unknown, &runners);
        assert_ne!(observed.unresolved.len(), 0);
        assert!(observed.protects(Some(3), &[]));
        assert!(observed.protects(Some(4), &[]));
        assert!(!observed.protects(Some(5), &[]));

        let conflict = [GiteaActionJob { runner_id: Some(5), ..job }];
        let observed = GiteaAssignments::new(&conflict, &runners);
        assert!(observed.busy_ids.is_empty());
        assert!(observed.protects(Some(5), &[]));
    }

    #[test]
    fn submitted_capacity_uses_the_native_id_and_excludes_unverified_claims() {
        use AllocationCapacity::*;

        let url = "https://gitea.example";
        let mut allocation: AllocationRecord = serde_json::from_value(json!({
            "allocation_id":"a", "runner_id":"a", "provider_id":"provider_circleci",
            "spec_id":"linux-x64", "labels":["linux-x64"], "resource_id":"resource-a",
            "gitea_url":url, "gitea_runner_id":7, "gitea_runner_name":"rm-a",
            "create_op_id":"op-cr-a", "create_authorized":true, "start_authorized":true,
            "cleanup_pending":false, "session_phase":"executing", "started_at":"2026-12-10T21:16:08Z"
        })).unwrap();
        let mut runners = [8, 7].map(|id| GiteaRunner {
            id, name: "rm-a".into(), status: "offline".into(), busy: false,
            disabled: false, ephemeral: true,
        });
        let mut job = GiteaActionJob {
            id: 1, runner_id: Some(8), runner_name: Some("rm-a".into()), status: "in_progress".into(),
            labels: vec!["unrelated".into()], display: None, name: String::new(),
        };
        let with_claim = |job: &GiteaActionJob, runners: &[GiteaRunner], allocation: &AllocationRecord| {
            GiteaAssignments::new(std::slice::from_ref(job), runners).capacity(allocation, url)
        };
        assert_eq!(with_claim(&job, &runners, &allocation), Starting);
        runners[1].status = "online".into();
        assert_eq!(with_claim(&job, &runners, &allocation), Idle);
        job.runner_id = Some(7);
        job.runner_name = None;
        assert_eq!(with_claim(&job, &runners, &allocation), Executing);
        assert_eq!(GiteaAssignments::new(&[], &runners[..1]).capacity(&allocation, url), Uncertain);

        allocation.gitea_runner_id = None;
        job.runner_name = Some("rm-a".into());
        assert_eq!(with_claim(&job, &runners, &allocation), Uncertain);
        assert_eq!(with_claim(&job, &[], &allocation), Uncertain);
        assert_eq!(GiteaAssignments::new(&[], &[]).capacity(&allocation, url), Starting);
        allocation.session_phase = "releasing".into();
        assert_eq!(GiteaAssignments::new(&[], &[]).capacity(&allocation, url), Releasing);
        allocation.session_phase = "closed".into();
        assert_eq!(GiteaAssignments::new(&[], &[]).capacity(&allocation, url), Uncertain);
    }

}

#[cfg(test)]
mod external_pool_contract {
    use super::*;
    use crate::capacity_solver::QueuedJobDemand;

    #[test]
    fn explicit_external_occupation_validates_and_reaches_the_solver_once() {
        let pid = "provider_fixture";
        let jobs = vec![QueuedJobDemand { job_id: 1, labels: vec!["test".into()] },
                        QueuedJobDemand { job_id: 2, labels: vec!["test".into()] }];
        for (outside, unmatched_count, want) in [(0, 0, 2), (1, 0, 1), (2, 0, 0), (1, 1, 0)] {
            let pool = SharedPoolSnapshot {
                pool_id:"pool".into(), name:"Pool".into(), limit:2, active:outside + unmatched_count,
                reserved:0, externally_active:outside, spec_ids:vec!["a".into()],
            };
            let rows = if unmatched_count == 0 { vec![] } else {
                vec![json!({"resource_id":"unmatched","client_ref":"other","spec_id":"a","state":"ready"})]
            };
            let ledger = OccupiedResource::from_snapshot(&rows).unwrap();
            let unmatched = external_occupancy(pid, &ledger, &[]).unwrap().0;
            let candidate = SpecCapacityInput {
                provider_id: pid.into(), spec_id: "a".into(), labels: vec!["test".into()], enabled: true,
                allocatable: true, capacity: 2 - unmatched_count, executing: 0, idle: 0, starting: 0,
                releasing: 0, uncertain: 0, pool_id: Some("pool".into()), quota: None,
            };
            let input = pool_solver_input(pid, &pool, |sid| unmatched.get(sid).copied().unwrap_or(0));
            assert_eq!(solve_capacity(&jobs, &[candidate], &[input]).unwrap().matched_jobs, want);
        }

    }
}
