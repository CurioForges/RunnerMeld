//! Live provider supply reader and target-state runner convergence orchestrator.
//!
//! Reads authoritative `store_provider_*` and `store_cluster` records directly per pass
//! without shadowing Provider execution or Gitea task facts.

use crate::allocation::{AllocationRecord, ReleaseCause, RUNNER_CONTRACT};
use crate::authority::{SupplyError, external_occupancy, OccupiedResource};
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
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

#[derive(Default)]
pub struct LiveSupplySnapshot {
    pub active_providers: HashSet<String>,
    pub supply_map: HashMap<(String, String), SpecSupply>,
    pub shared_pools: HashMap<(String, String), SharedPoolSnapshot>,
    pub spec_quotas: HashMap<(String, String), QuotaSupplyInfo>,
    occupied_resources: HashMap<String, Vec<OccupiedResource>>,
    // Only the requested, owned rows from this read. Never persisted or
    // separately fetched after the capacity checks.
    pub(crate) matrix_resources: HashMap<String, Value>,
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

fn parse_shared_pools(
    meta: &Value,
) -> Result<(Vec<SharedPoolSnapshot>, HashMap<String, String>), String> {
    let Some(raw) = meta.get("shared_pools") else {
        return Ok((Vec::new(), HashMap::new()));
    };
    let pools: Vec<SharedPoolSnapshot> = serde_json::from_value(raw.clone())
        .map_err(|err| format!("invalid shared_pools: {err}"))?;
    let mut ids = HashSet::new();
    let mut membership = HashMap::new();
    for pool in &pools {
        if pool.pool_id.trim().is_empty() || pool.pool_id.trim() != pool.pool_id || !ids.insert(&pool.pool_id) {
            return Err("empty or duplicate shared pool ID".into());
        }
        if pool.limit == 0 || pool.spec_ids.is_empty() || pool.externally_active > pool.active
            || pool.active.checked_add(pool.reserved).is_none() {
            return Err(format!("invalid shared-pool facts: {}", pool.pool_id));
        }
        for spec in &pool.spec_ids {
            if spec.trim().is_empty() || spec.trim() != spec || membership.insert(spec.clone(), pool.pool_id.clone()).is_some() {
                return Err(format!("empty or ambiguous shared pool membership: {spec}"));
            }
        }
    }
    Ok((pools, membership))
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
struct GiteaAssignments<'a> {
    by_id: HashMap<u64, &'a GiteaRunner>,
    busy_ids: HashSet<u64>,
    unresolved: Vec<(&'a GiteaActionJob, HashSet<u64>)>,
}

impl<'a> GiteaAssignments<'a> {
    fn new(running: &'a [GiteaActionJob], runners: &'a [GiteaRunner]) -> Self {
        let by_id: HashMap<_, _> = runners.iter().map(|r| (r.id, r)).collect();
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
        Self { by_id, busy_ids, unresolved }
    }

    fn observed(&self, a: &crate::allocation::AllocationRecord, instance: &str) -> Option<&'a GiteaRunner> {
        if a.gitea_url.as_deref() != Some(instance) {
            return None;
        }
        self.by_id.get(&a.gitea_runner_id?).copied()
            .filter(|r| a.gitea_runner_name.as_deref() == Some(r.name.as_str()))
    }

    fn missing_owned_runner(&self, a: &crate::allocation::AllocationRecord, instance: &str) -> bool {
        a.session_phase == "executing"
            && a.start_authorized
            && a.resource_id.is_some()
            && a.gitea_url.as_deref() == Some(instance)
            && a.gitea_runner_id.is_some_and(|id| id > 0 && !self.by_id.contains_key(&id))
            && a.gitea_runner_name.as_deref().is_some_and(|name|
                !name.is_empty() && !self.by_id.values().any(|r| r.name == name))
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

/// Strictly parses a provider's spec query response; rejects malformed/truncated payloads
/// so a read/parse error can never be mistaken for "all specs deleted" (R01).
pub(crate) fn parse_provider_specs(
    pid: &str,
    display_name: &str,
    meta_ok: bool,
    spec_to_pool: &HashMap<String, String>,
    raw_res: &Value,
) -> Result<Vec<((String, String), SpecSupply)>, String> {
    if let Some(total) = raw_res.get("total").and_then(Value::as_u64) {
        extract_rows_strict(raw_res, &format!("read_live_supply specs({pid}; total={total})"), true)?;
    }
    let raw_arr = raw_res
        .get("records")
        .or_else(|| raw_res.get("rows"))
        .or_else(|| raw_res.get("items"))
        .and_then(Value::as_array)
        .ok_or_else(|| format!("厂商 {pid} 的 spec 查询响应缺少列表字段"))?;
    if raw_res.get("has_more").and_then(Value::as_bool) == Some(true)
        || raw_res.get("truncated").and_then(Value::as_bool) == Some(true)
    {
        return Err(format!("厂商 {pid} 的 spec 查询结果被截断，拒绝基于不完整快照对账"));
    }
    let mut out = Vec::with_capacity(raw_arr.len());
    let mut seen = HashSet::new();
    for item in raw_arr {
        let spec = item.get("data").filter(|d| d.is_object()).unwrap_or(item);
        let sid = spec
            .get("spec_id")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| format!("厂商 {pid} 存在缺少有效 spec_id 的规格记录"))?;
        let os = spec.get("os").and_then(Value::as_str).unwrap_or("");
        let arch = spec.get("arch").and_then(Value::as_str).unwrap_or("");
        let gpu = spec
            .get("hardware")
            .and_then(|h| h.get("gpu"))
            .and_then(Value::as_str)
            .map(ToString::to_string);
        if !seen.insert(sid) {
            return Err(format!("厂商 {pid} 有重复规格 {sid}"));
        }
        let pool_id = spec_to_pool.get(sid);
        if let Some(declared_pool) = spec.get("pool_id").filter(|v| !v.is_null()) {
            if pool_id.map(String::as_str) != declared_pool.as_str() || !declared_pool.is_string() {
                return Err(format!("厂商 {pid} 的规格 {sid} 与共享池成员列表不一致"));
            }
        }
        out.push((
            (pid.to_string(), sid.to_string()),
            SpecSupply {
                provider_id: pid.to_string(),
                provider_display_name: display_name.to_string(),
                spec_id: sid.to_string(),
                os: os.to_owned(),
                arch: arch.to_owned(),
                managed_runner: matches!(os, "linux" | "windows" | "macos")
                    && matches!(arch, "x64" | "arm64")
                    && spec["capabilities"]["runner_lifecycle_version"].as_u64() == Some(RUNNER_CONTRACT),
                gpu,
                provider_enabled: meta_ok,
                spec_enabled: spec.get("enabled").and_then(Value::as_bool).unwrap_or(false),
                allocatable: spec.get("allocatable").and_then(Value::as_bool).unwrap_or(false),
                supply_stage: spec
                    .get("supply_stage")
                    .and_then(Value::as_str)
                    .unwrap_or("blocked")
                    .to_string(),
                capacity: spec.get("capacity").and_then(Value::as_u64).unwrap_or(0) as usize,
                active_count: spec.get("active_count").and_then(Value::as_u64)
                    .and_then(|value| usize::try_from(value).ok())
                    .ok_or_else(|| format!("厂商 {pid} 的规格 {sid} 缺少有效 active_count"))?,
                pool_id: pool_id.cloned(),
            },
        ));
    }
    if spec_to_pool.keys().any(|sid| !seen.contains(sid.as_str())) {
        return Err(format!("厂商 {pid} 的共享池包含未知规格"));
    }
    Ok(out)
}

const OCCUPIED_STATES: [&str; 6] = ["creating", "starting", "ready", "stopping", "releasing", "uncertain"];

fn resource_record_ids(response: &Value) -> impl Iterator<Item = &str> {
    response.get("records").or_else(|| response.get("rows")).or_else(|| response.get("items"))
        .and_then(Value::as_array).into_iter().flatten()
        .map(|item| item["record_id"].as_str().unwrap_or_default())
}

fn admit_resource_row(seen: &mut HashSet<String>, record_id: &str, row: &Value, occupied: bool) -> Result<(), String> {
    let Some(id) = row["resource_id"].as_str().filter(|id| !id.is_empty() && *id == id.trim()) else {
        return Err("matrix resource identity missing".into());
    };
    let actual = row["state"].as_str();
    let valid = if occupied {
        row["resource_occupied"] == true && actual.is_some_and(|phase| OCCUPIED_STATES.contains(&phase))
    } else {
        row["resource_occupied"] != true && matches!(actual, Some("released" | "stopped" | "failed"))
    };
    if record_id != format!("res:{id}") || !valid || !seen.insert(id.to_owned()) {
        return Err("matrix resource identity or phase inconsistent".into());
    }
    Ok(())
}

impl ClusterService {
    async fn indexed_resource_facts<'a>(
        &self, pid: &str, linked: impl Iterator<Item = &'a str>,
    ) -> Result<Vec<(String, Value)>, DomainExecutionFailed> {
        let query = |p| fail("resource_snapshot_unavailable", format!("{pid}: {p}"), true);
        let mut seen = HashSet::new();
        let mut facts = Vec::new();
        let answer = self.sdk.storage_query(json!({
            "domain": pid, "category": "resource", "filter": {"resource_occupied": true}, "limit": u32::MAX,
        })).await.map_err(|e| query(e.to_string()))?;
        let rows = extract_rows_strict(&answer, "occupied resources", true).map_err(&query)?;
        for (key, row) in resource_record_ids(&answer).zip(rows) {
            admit_resource_row(&mut seen, key, &row, true).map_err(&query)?;
            facts.push((key.to_owned(), row));
        }
        for id in linked {
            if seen.contains(id) { continue; }
            let key = format!("res:{id}");
            let answer = self.sdk.storage_query(json!({
                "domain": pid, "category": "resource", "record_id": key, "limit": 2,
            })).await.map_err(|e| query(e.to_string()))?;
            let mut rows = extract_rows_strict(&answer, "matrix linked resource", true).map_err(&query)?;
            // Absence is not a terminal fact. Likewise, finding an active row
            // here proves the indexed snapshot and point read crossed a transition.
            if rows.len() != 1 || resource_record_ids(&answer).next() != Some(key.as_str()) {
                return Err(query("matrix linked resource unavailable".into()));
            }
            let row = rows.pop().unwrap();
            admit_resource_row(&mut seen, &key, &row, false).map_err(&query)?;
            facts.push((key, row));
        }
        Ok(facts)
    }

    /// Read authoritative supply status & shared concurrency pools directly from each active `store_provider_*` table.
    pub async fn read_live_supply(&self, matrix_allocations: Option<&[AllocationRecord]>) -> Result<LiveSupplySnapshot, DomainExecutionFailed> {
        let rt = self
            .sdk
            .query_runtime(json!({}))
            .await
            .map_err(|e| fail("runtime_unavailable", format!("查询内核运行态失败，中止本轮对账: {e}"), true))?;
        let active_providers = parse_active_providers_from_runtime(&rt)
            .map_err(|e| fail("runtime_unavailable", e, true))?;

        let mut active_set = HashSet::new();
        let mut supply_map = HashMap::new();
        let mut shared_pools = HashMap::new();
        let mut spec_quotas = HashMap::new();
        let mut occupied_resources = HashMap::new();
        let mut matrix_resources = HashMap::new();
        let mut refs = HashMap::<_, Vec<_>>::new();
        for a in matrix_allocations.unwrap_or_default() {
            if let Some(id) = a.resource_id.as_deref() {
                refs.entry((a.provider_id.as_str(), id)).or_default().push(a);
            }
        }
        let now_utc = Utc::now();
        let mut unavailable_providers = Vec::new();

        for pid in active_providers {
            let provider_result: Result<(), DomainExecutionFailed> = async {
                let mut meta_ok = false;
                let mut resource_state_contract = false;
                let mut display_name = pid.clone();
                let mut spec_to_pool: HashMap<String, String> = HashMap::new();

                let meta_res = self
                    .sdk
                    .storage_query(json!({ "domain": pid, "record_id": "state", "limit": 1 }))
                    .await
                    .map_err(|e| fail("storage_error", format!("读取厂商 {pid} 元数据失败，中止本轮对账: {e}"), true))?;
                let meta_rows = extract_rows_strict(&meta_res, &format!("read_live_supply state({pid})"), false)
                    .map_err(|e| fail("storage_error", format!("解析厂商 {pid} 元数据失败，中止本轮对账: {e}"), true))?;
                if let Some(m) = meta_rows.first() {
                    resource_state_contract = m["resource_state_contract"].as_u64() == Some(2);
                    meta_ok = m.get("enabled").and_then(Value::as_bool).unwrap_or(false)
                        && m.get("status").and_then(Value::as_str).unwrap_or("") != "disabled";
                    if let Some(dn) = m.get("display_name").and_then(Value::as_str) {
                        if !dn.trim().is_empty() {
                            display_name = dn.trim().to_string();
                        }
                    }
                    let (pools, membership) = parse_shared_pools(m)
                        .map_err(|e| fail("invalid_supply_snapshot", format!("{pid}: {e}"), true))?;
                    spec_to_pool = membership;
                    for pool in pools {
                        shared_pools.insert((pid.clone(), pool.pool_id.clone()), pool);
                    }
                }

                let spec_res = self
                    .sdk
                    .storage_query(json!({ "domain": pid, "category": "spec", "limit": u32::MAX }))
                    .await
                    .map_err(|e| fail("storage_error", format!("读取厂商 {pid} 规格列表失败，中止本轮对账: {e}"), true))?;
                let parsed_specs = parse_provider_specs(&pid, &display_name, meta_ok, &spec_to_pool, &spec_res)
                    .map_err(|e| fail("invalid_supply_snapshot", e, true))?;
                let mut provider_spec_ids = Vec::with_capacity(parsed_specs.len());
                for (k, v) in parsed_specs {
                    provider_spec_ids.push(k.1.clone());
                    supply_map.insert(k, v);
                }

                // The owner attests that every occupied resource has the
                // selector, written atomically with its phase. Keep the strict
                // category read for legacy Providers. A single filtered read
                // cannot skip a row as it moves between occupied phases.
                let (keys, resource_rows): (Vec<_>, Vec<_>) = if resource_state_contract {
                    self.indexed_resource_facts(&pid, refs.keys()
                        .filter_map(|(owner, id)| (*owner == pid.as_str()).then_some(*id))).await?
                        .into_iter().unzip()
                } else {
                    let response = self.sdk
                        .storage_query(json!({ "domain": pid, "category": "resource", "limit": u32::MAX }))
                        .await.map_err(|e| fail("resource_snapshot_unavailable", format!("{pid}: {e}"), true))?;
                    let rows = extract_rows_strict(&response, &format!("provider resources({pid})"), true)
                        .map_err(|e| fail("resource_snapshot_unavailable", e, true))?;
                    let keys = if refs.is_empty() { Vec::new() }
                        else { resource_record_ids(&response).map(str::to_owned).collect() };
                    (keys, rows)
                };
                let occupied = OccupiedResource::read(&pid, &resource_rows, &supply_map, &shared_pools);
                if !matches!(occupied, Err(SupplyError::Invalid(_))) {
                    for (key, row) in keys.iter().zip(&resource_rows) {
                        let Some(id) = row["resource_id"].as_str() else { continue };
                        let Some(candidates) = refs.get(&(pid.as_str(), id)) else { continue };
                        if key != &format!("res:{id}") { continue; }
                        let mut owners = candidates.iter().filter(|a| a.owns(row));
                        if let Some(a) = owners.next().filter(|_| owners.next().is_none()) {
                            matrix_resources.insert(a.allocation_id.clone(), row.clone());
                        }
                    }
                }

                let occupied = occupied.map_err(|e| fail("resource_snapshot_unavailable", e.message(), true))?;
                occupied_resources.insert(pid.clone(), occupied);

                // Only the allocator ranks options by quota. Web already
                // reads the owner directly, and matrix slots never use it.
                if matrix_allocations.is_none() {
                    // A01: Read authoritative provider quota dimensions for capacity solver prioritization.
                    if let Ok(q_res) = self
                        .sdk
                        .storage_query(json!({ "domain": pid, "category": "quota", "record_id": "current", "limit": 1 }))
                        .await
                    {
                        if let Ok(q_rows) = extract_rows_strict(&q_res, &format!("read_live_supply quota({pid})"), false) {
                            if let Some(q_obj) = q_rows.first() {
                                let authoritative = q_obj
                                    .get("status")
                                    .and_then(Value::as_str)
                                    .is_some_and(|s| s.eq_ignore_ascii_case("authoritative"));
                                if let Some(dims) = q_obj.get("dimensions").and_then(Value::as_array) {
                                    for dim in dims {
                                        let limit = dim.get("limit").and_then(Value::as_f64).unwrap_or(0.0);
                                        let remaining = dim.get("remaining").and_then(Value::as_f64).unwrap_or(0.0);
                                        let hard_limit_remaining = dim
                                            .get("hard_limit_remaining")
                                            .and_then(Value::as_f64)
                                            .unwrap_or(0.0);
                                        let days_until_reset = dim
                                            .get("reset_at")
                                            .and_then(Value::as_str)
                                            .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
                                            .map(|dt| {
                                                let secs = (dt.with_timezone(&Utc) - now_utc).num_seconds();
                                                (secs as f64 / 86400.0).max(1.0)
                                            });
                                        let info = QuotaSupplyInfo {
                                            authoritative,
                                            limit,
                                            remaining,
                                            hard_limit_remaining,
                                            days_until_reset,
                                        };
                                        let target_sids: Vec<String> = dim
                                            .get("spec_ids")
                                            .and_then(Value::as_array)
                                            .map(|arr| {
                                                arr.iter()
                                                    .filter_map(Value::as_str)
                                                    .map(ToString::to_string)
                                                    .collect()
                                            })
                                            .filter(|v: &Vec<String>| !v.is_empty())
                                            .unwrap_or_else(|| provider_spec_ids.clone());
                                        for sid in target_sids {
                                            let stored = spec_quotas.entry((pid.clone(), sid)).or_insert_with(|| info.clone());
                                            if quota_priority(&pid, Some(&info)) < quota_priority(&pid, Some(stored)) {
                                                *stored = info.clone();
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                Ok(())
            }.await;
            match provider_result {
                Ok(()) => { active_set.insert(pid); }
                Err(error) if matrix_allocations.is_none() => return Err(error),
                Err(_) => {
                    // Display may keep independently verified facts. Reject
                    // all partial supply for this provider, never its peers or independently owned resource rows.
                    supply_map.retain(|(owner, _), _| owner != &pid);
                    shared_pools.retain(|(owner, _), _| owner != &pid);
                    spec_quotas.retain(|(owner, _), _| owner != &pid);
                    occupied_resources.remove(&pid);
                    unavailable_providers.push(pid);
                }
            }
        }

        Ok(LiveSupplySnapshot {
            active_providers: active_set,
            supply_map,
            shared_pools,
            spec_quotas,
            occupied_resources,
            matrix_resources,
            unavailable_providers,
        })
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

            let snapshot = self.read_live_supply(None).await?;
            let active_providers = snapshot.active_providers;
            let supply = snapshot.supply_map;
            let shared_pools = snapshot.shared_pools;
            let spec_quotas = snapshot.spec_quotas;
            let occupied_resources = snapshot.occupied_resources;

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
                if let Some((_, jobs, runners)) = &gitea_authority {
                    let assignments = GiteaAssignments::new(jobs, runners);
                    for a in &mut open_allocs {
                        if !assignments.missing_owned_runner(a, &gitea_url) {
                            continue;
                        }
                        match self.plan_terminal_host_stop(a).await {
                            Ok(_) => {}
                            Err(_) => incomplete_actions.push(format!("terminal_host_release_unverified:{}", a.allocation_id)),
                        }
                    }
                }
                // Publish the already-observed Gitea facts for the console; never plan from this view.
                let mut observed_runners = serde_json::Map::new();
                if let Some((_, jobs, runners)) = &gitea_authority {
                    let assignments = GiteaAssignments::new(jobs, runners);
                    for a in &open_allocs {
                        if let Some(r) = assignments.observed(a, &gitea_url) {
                            let state = if assignments.busy(r) { "busy" }
                                else if assignments.protects(a.gitea_runner_id, &a.labels) { "unknown" }
                                else if r.disabled || r.status == "offline" { "offline" }
                                else if r.status == "online" { "idle" } else { "unknown" };
                            observed_runners.insert(a.allocation_id.clone(), json!({
                                "runner_id": r.id, "runner_name": r.name, "state": state,
                                "job": crate::resource_jobs::project_job(a, &gitea_url, jobs),
                            }));
                        }
                    }
                }
                self.publish_runner_observations(&gitea_url, &now, observed_runners).await;
                let mut external_by_spec = HashMap::new();
                for (pid, resources) in &occupied_resources {
                    let external = external_occupancy(pid, resources, &open_allocs)
                        .map_err(|e| fail("resource_snapshot_unavailable", e, true))?;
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
                if let Some((queued_jobs, in_progress_jobs, gitea_runners)) = &gitea_authority {
                    let assignments = GiteaAssignments::new(in_progress_jobs, gitea_runners);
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
                    for ((pid, sid), sup) in &supply {
                        let labels = derive_runner_labels(&sup.os, &sup.arch, sup.gpu.as_deref());

                        let mut executing = 0usize;
                        let mut idle = 0usize;
                        let mut starting = 0usize;
                        let mut releasing = 0usize;
                        let mut uncertain = 0usize;

                        for a in open_allocs.iter().filter(|a| a.provider_id == *pid && a.spec_id == *sid) {
                            let observed = assignments.observed(a, &gitea_url);
                            match a.session_phase.as_str() {
                                "executing" if observed.is_some_and(|r| assignments.busy(r)) => executing += 1,
                                "executing" if assignments.protects(a.gitea_runner_id, &labels) => uncertain += 1,
                                "requesting" => starting += 1,
                                "executing" if observed.is_some_and(|r| r.ephemeral && r.status == "online" && !r.disabled) => idle += 1,
                                "executing" => starting += 1,
                                "releasing" => releasing += 1,
                                _ => uncertain += 1,
                            }
                        }
                        if starting > 0 {
                            incomplete_actions.push(format!("runner_start_pending:{pid}/{sid}"));
                        }
                        let in_cooldown = cooled_specs.contains(&(pid.clone(), sid.clone()));
                        let can_alloc = sup.provider_enabled
                            && sup.spec_enabled
                            && sup.allocatable && sup.managed_runner
                            && !in_cooldown
                            && active_providers.contains(pid);

                        spec_inputs.push(SpecCapacityInput {
                            provider_id: pid.clone(),
                            spec_id: sid.clone(),
                            labels,
                            enabled: sup.provider_enabled && sup.spec_enabled,
                            allocatable: can_alloc,
                            capacity: sup.capacity.saturating_sub(
                                external_by_spec.get(&(pid.clone(), sid.clone())).copied().unwrap_or(0)),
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
                    if solve_out.unfulfilled_demand > 0 {
                        for ((pid, sid), spec) in &supply {
                            if spec.provider_enabled && spec.spec_enabled && !spec.managed_runner {
                                incomplete_actions.push(format!("runner_capability_unsupported:{pid}/{sid}"));
                            }
                        }
                    }
                    if solve_out.unfulfilled_demand > 0 && !cooled_specs.is_empty() {
                        incomplete_actions.push("capacity_cooldown_pending".into());
                    }
                    capacity_plan_json = json!({
                        "matched_jobs": solve_out.matched_jobs,
                        "unfulfilled_demand": solve_out.unfulfilled_demand,
                        "target_capacity": solve_out.target_capacity.iter().map(|t| json!({
                            "provider_id": t.provider_id,
                            "spec_id": t.spec_id,
                            "desired": t.desired,
                        })).collect::<Vec<_>>(),
                    });

                    // The same capacity delta covers pre-start allocations, verified
                    // pending registration, and exact observed idle runners.
                    for sp in &spec_inputs {
                        let key = (sp.provider_id.clone(), sp.spec_id.clone());
                        let desired = solve_out.target_map.get(&key).copied().unwrap_or(0);
                        let current = sp.executing + sp.idle + sp.starting;
                        if desired > current && sp.allocatable {
                            if cfg_snap.default_registration_token.trim().is_empty() {
                                incomplete_actions.push(format!("missing_registration_token:{}/{}", key.0, key.1));
                            } else if let Some(spec) = supply.get(&key) {
                                to_start.extend(std::iter::repeat_n(spec.clone(), desired - current));
                            }
                        }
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
    fn filtered_resources_reject_duplicates_unowned_keys_and_transitions() {
        let mut seen = HashSet::new();
        let row = json!({"resource_id":"r", "state":"ready", "resource_occupied":true});
        assert!(admit_resource_row(&mut seen, "res:wrong", &row, true).is_err());
        assert!(admit_resource_row(&mut seen, "res:r", &row, false).is_err());
        assert!(admit_resource_row(&mut seen, "res:r",
            &json!({"resource_id":"r", "state":"ready"}), true).is_err());
        assert!(admit_resource_row(&mut seen, "res:r", &row, true).is_ok());
        assert!(admit_resource_row(&mut seen, "res:r",
            &json!({"resource_id":"r", "state":"releasing", "resource_occupied":true}), true).is_err());
        assert!(admit_resource_row(&mut seen, "res:return",
            &json!({"resource_id":"return", "state":"released"}), false).is_ok());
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
    fn fi01_fi02_rejects_malformed_runtime_and_truncated_or_invalid_spec_snapshots() {
        assert!(parse_active_providers_from_runtime(&json!({})).is_err());
        assert!(parse_active_providers_from_runtime(&json!({"domains": "bad"})).is_err());
        assert_eq!(
            parse_active_providers_from_runtime(&json!({"domains": []})).unwrap(),
            Vec::<String>::new()
        );

        let empty_pools = HashMap::new();
        assert!(parse_provider_specs("provider_cnb", "CNB", true, &empty_pools, &json!({})).is_err());
        assert!(parse_provider_specs(
            "provider_cnb",
            "CNB",
            true,
            &empty_pools,
            &json!({"records": [], "has_more": true})
        )
        .is_err());
        assert!(parse_provider_specs(
            "provider_cnb",
            "CNB",
            true,
            &empty_pools,
            &json!({"records": [{"data": {"enabled": true}}]})
        )
        .is_err());
        assert!(parse_provider_specs(
            "provider_cnb",
            "CNB",
            true,
            &empty_pools,
            &json!({"records": []})
        )
        .unwrap()
        .is_empty());
    }

    #[test]
    fn shared_pool_membership_is_not_last_writer_wins() {
        let pool = json!({"pool_id":"a", "limit":1, "active":0, "reserved":0, "spec_ids":["x"]});
        let mut other = pool.clone();
        other["pool_id"] = json!("b");
        assert!(parse_shared_pools(&json!({"shared_pools":[pool.clone(), other]})).is_err());
        assert!(parse_shared_pools(&json!({"shared_pools":[pool.clone(), {}]})).is_err());
        assert!(parse_shared_pools(&json!({"shared_pools":null})).is_err());
        let (_, membership) = parse_shared_pools(&json!({"shared_pools":[pool]})).unwrap();
        for rows in [
            json!({"records":[]}),
            json!({"records":[{"spec_id":"x","pool_id":"b"}]}),
            json!({"records":[{"spec_id":"x"},{"spec_id":"x"}]}),
        ] {
            assert!(parse_provider_specs("p", "P", true, &membership, &rows).is_err());
        }
        let rows = json!({"records":[{"spec_id":"x","pool_id":"a","active_count":0}]});
        let specs = parse_provider_specs("p", "P", true, &membership, &rows).unwrap();
        assert_eq!(specs[0].1.pool_id.as_deref(), Some("a"));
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

}

#[cfg(test)]
mod external_pool_contract {
    use super::*;
    use crate::capacity_solver::QueuedJobDemand;

    #[test]
    fn explicit_external_occupation_validates_and_reaches_the_solver_once() {
        let pid = "provider_fixture";
        let spec_key = (pid.to_string(), "a".to_string());
        let spec = |count| SpecSupply {
            provider_id: pid.into(), spec_id: "a".into(), provider_display_name: pid.into(),
            os: "linux".into(), arch: "x64".into(), managed_runner: true, gpu: None,
            provider_enabled: true, spec_enabled: true, allocatable: true, supply_stage: "healthy".into(),
            capacity: 2, active_count: count, pool_id: Some("pool".into()),
        };
        let jobs = vec![QueuedJobDemand { job_id: 1, labels: vec!["test".into()] },
                        QueuedJobDemand { job_id: 2, labels: vec!["test".into()] }];
        for (outside, unmatched_count, want) in [(0, 0, 2), (1, 0, 1), (2, 0, 0), (1, 1, 0)] {
            let meta = json!({"shared_pools":[{"pool_id":"pool", "limit":2, "active":outside + unmatched_count,
                "reserved":0, "externally_active":outside, "spec_ids":["a"]}]});
            let (mut pools, _) = parse_shared_pools(&meta).unwrap();
            let pool = pools.remove(0);
            let specs = HashMap::from([(spec_key.clone(), spec(unmatched_count))]);
            let rows = if unmatched_count == 0 { vec![] } else {
                vec![json!({"resource_id":"unmatched","client_ref":"other","spec_id":"a","state":"ready"})]
            };
            let ledger = OccupiedResource::read(pid, &rows, &specs,
                &HashMap::from([((pid.into(), "pool".into()), pool.clone())])).unwrap();
            let unmatched = external_occupancy(pid, &ledger, &[]).unwrap();
            let candidate = SpecCapacityInput {
                provider_id: pid.into(), spec_id: "a".into(), labels: vec!["test".into()], enabled: true,
                allocatable: true, capacity: 2 - unmatched_count, executing: 0, idle: 0, starting: 0,
                releasing: 0, uncertain: 0, pool_id: Some("pool".into()), quota: None,
            };
            let input = pool_solver_input(pid, &pool, |sid| unmatched.get(sid).copied().unwrap_or(0));
            assert_eq!(solve_capacity(&jobs, &[candidate], &[input]).unwrap().matched_jobs, want);
        }
        let legacy = json!({"shared_pools":[{"pool_id":"pool","limit":2,"active":1,"reserved":0,"spec_ids":["a"]}]});
        let (pools, _) = parse_shared_pools(&legacy).unwrap();
        assert_eq!(pools[0].externally_active, 0);
        assert!(OccupiedResource::read(pid, &[], &HashMap::from([(spec_key, spec(0))]),
            &HashMap::from([((pid.into(), "pool".into()), pools[0].clone())])).is_err());
    }
}
