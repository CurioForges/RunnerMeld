//! Provider-owned supply and observations for native Runner allocations.
use crate::allocation::{AllocationRecord, StopMode};
use crate::gitea_client::{list_gitea_actions_jobs, list_gitea_runners, normalize_gitea_url, GiteaActionJob, GiteaRunner};
use crate::reconciler::{ClusterConfig, SharedPoolSnapshot, SpecSupply};
use crate::service::{extract_rows_strict, fail, now_iso, ClusterService};
use crate::supply_tasks::{matches_labels, quota_priority, QuotaSupplyInfo};
use atelier_sdk::DomainExecutionFailed;
use chrono::Utc;
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};

#[derive(Default)]
pub struct LiveSupplySnapshot {
    pub supply_map: HashMap<(String, String), SpecSupply>,
    pub shared_pools: HashMap<(String, String), SharedPoolSnapshot>,
    pub spec_quotas: HashMap<(String, String), QuotaSupplyInfo>,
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
    capacity: usize,
    active_count: usize,
    pool_id: Option<String>,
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

/// Names are hints for protecting possible assignments, never proof of ownership or
/// execution. A valid explicit ID does not depend on a globally unique name.
pub(crate) struct GiteaAssignments<'a> {
    by_id: HashMap<u64, &'a GiteaRunner>,
    runner_names: HashSet<&'a str>,
    busy_ids: HashSet<u64>,
    unresolved: Vec<(&'a GiteaActionJob, HashSet<u64>)>,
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
                job.labels.is_empty() || matches_labels(labels, &job.labels)
            } else {
                runner_id.is_some_and(|id| candidates.contains(&id))
            }
        })
    }
}

impl ClusterService {
    /// The Provider combines its facts in one response. Cluster only applies
    /// scheduling policy for the current supply.
    pub async fn read_live_supply(&self, include_quota: bool) -> Result<LiveSupplySnapshot, DomainExecutionFailed> {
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
                .and_then(|reply| ProviderSupply::decode(&provider, reply.data));
            let snapshot = match response {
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
                    view.unavailable_providers.push(provider);
                    continue;
                }
            };
            let ids: Vec<String> = snapshot.specs.iter().map(|s| s.spec_id.clone()).collect();
            for spec in snapshot.specs {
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
            if include_quota {
                let authoritative = snapshot.quota["status"] == "authoritative";
                for dim in snapshot.quota["dimensions"].as_array().into_iter().flatten() {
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

    pub(crate) async fn observe_native_runners(&self, cfg: &ClusterConfig, open: &mut [AllocationRecord]) -> Result<usize, DomainExecutionFailed> {
        let instance = normalize_gitea_url(&cfg.gitea_url);
        let now = now_iso();
        let mut observed = serde_json::Map::new();
        if !open.iter().any(|a| a.start_authorized && a.resource_id.is_some()) {
            self.publish_runner_observations(&instance, &now, observed).await;
            return Ok(0);
        }
        let (jobs, runners) = tokio::try_join!(
            list_gitea_actions_jobs(&instance, &cfg.admin_api_token, Some("in_progress")),
            list_gitea_runners(&instance, &cfg.admin_api_token),
        ).map_err(|err| fail("gitea_observation_unavailable", err, true))?;
        let assignments = GiteaAssignments::new(&jobs, &runners);
        self.recover_completed_jobs(&instance, &cfg.admin_api_token, &jobs).await?;
        for a in open {
            if assignments.missing_owned_runner(a, &instance) {
                self.plan_terminal_host_stop(a).await
                    .map_err(|_| fail("terminal_host_release_unverified", &a.allocation_id, true))?;
            }
            if let Some(runner) = assignments.observed(a, &instance) {
                let state = if assignments.busy(runner) { "busy" }
                    else if assignments.protects(a.gitea_runner_id, &a.labels) { "unknown" }
                    else if runner.disabled || runner.status == "offline" { "offline" }
                    else if runner.status == "online" { "idle" } else { "unknown" };
                let job = crate::resource_jobs::project_job(a, &instance, &jobs);
                if let Some(job) = &job { self.retain_observed_job(a, &instance, job).await?; }
                observed.insert(a.allocation_id.clone(), json!({
                    "runner_id":runner.id, "runner_name":runner.name, "state":state, "job":job,
                }));
            }
        }
        let online = observed.values().filter(|row| row["state"] == "idle" || row["state"] == "busy").count();
        self.publish_runner_observations(&instance, &now, observed).await;
        Ok(online)
    }

    pub(crate) async fn run_reconcile(&self, backfill: bool, select_waiting: bool, observe: bool) -> Result<Value, DomainExecutionFailed> {
        let cfg = self.load_config().await?;
        let configured = !cfg.gitea_url.trim().is_empty() && !cfg.admin_api_token.trim().is_empty();
        let mut problems = Vec::new();
        if backfill && !configured { problems.push("gitea_configuration_missing".into()); }
        if backfill && configured {
            if let Err(err) = self.backfill_supply_requests(&cfg).await {
                let code = err.0["error"]["code"].as_str().unwrap_or("gitea_backfill_failed");
                problems.push(code.to_owned());
                let _ = self.sdk.log("WARN", "Queued supply backfill incomplete", json!({"code":code})).await;
            }
        }
        let mut open = self.load_open_allocations().await?;
        let mut supply = LiveSupplySnapshot::default();
        if select_waiting {
            match self.read_live_supply(true).await {
                Ok(snapshot) => supply = snapshot,
                Err(err) => {
                    let code = err.0["error"]["code"].as_str().unwrap_or("runtime_unavailable");
                    problems.push(code.to_owned());
                    let _ = self.sdk.log("WARN", "Provider supply unavailable", json!({"code":code})).await;
                }
            }
        }
        let online = if observe && configured {
            match self.observe_native_runners(&cfg, &mut open).await {
                Ok(online) => online,
                Err(err) => {
                    problems.push(err.0["error"]["code"].as_str().unwrap_or("gitea_observation_unavailable").to_owned());
                    0
                }
            }
        } else { 0 };
        for a in &mut open {
            if a.start_authorized && a.session_phase != "releasing"
                && supply.supply_map.get(&(a.provider_id.clone(), a.spec_id.clone()))
                    .is_some_and(|spec| spec.supply_stage == "hard_limit")
            {
                a.plan_release(Some(StopMode::HardLimit));
                if !self.persist_allocation(a).await {
                    return Err(fail("storage_error", "Could not persist Provider hard-limit release", true));
                }
            }
        }
        let total = open.len();
        self.advance_allocation_lifecycle(&cfg, open).await;
        if configured {
            problems.extend(self.advance_supply_requests(&cfg, &mut supply, select_waiting).await?);
        }
        let status = if problems.is_empty() { "converged" }
            else if problems.iter().any(|reason| reason.contains("unknown") || reason.contains("unverified")
                || reason.contains("unavailable") || reason.contains("failed")) { "unknown" }
            else if problems.iter().any(|reason| reason.starts_with("waiting_for_supply") || reason.starts_with("instance_registration")) { "blocked" }
            else { "progressing" };
        Ok(json!({
            "status":status,"reconciled":problems.is_empty(),"partial_convergence":!problems.is_empty(),
            "incomplete_actions":problems,"capacity_plan":null,"total_runners":total,"online_runners":online,
            "changed_runners":[],"observed_at":now_iso(),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
            id: 999, name:"rm-a".into(), status:"offline".into(), busy:false, disabled:false,
        };
        assert!(!GiteaAssignments::new(&[], &[collision]).missing_owned_runner(&allocation, url));
        let running = GiteaActionJob {
            run_attempt: None, api_url: None,
            display:None, id:786, name:"publish".into(), status:"in_progress".into(),
            labels:vec!["unrelated-label".into()], runner_id:Some(589), runner_name:None,
        };
        assert!(!GiteaAssignments::new(&[running], &[]).missing_owned_runner(&allocation, url));
    }

    #[test]
    fn duplicate_names_do_not_override_explicit_ids_or_own_unrelated_runners() {
        let runners = [3, 4, 5].map(|id| GiteaRunner {
            id, busy: false, name: if id == 5 { "other" } else { "debian" }.into(),
            status: "offline".into(), disabled: false,
        });
        let job = GiteaActionJob {
            run_attempt: None, api_url: None,
            display: None, id: 1, status: "in_progress".into(), runner_name: Some("debian".into()),
            runner_id: Some(4), name: String::new(), labels: vec!["linux".into()],
        };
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

}
