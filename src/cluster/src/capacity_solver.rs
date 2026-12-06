//! Stateless global capacity solver for RunnerMeld (A01).
//!
//! Pure computation module — NEVER calls Gitea API, Kernel SDK, or provider handlers,
//! NEVER mutates storage, and NEVER outputs job-to-runner bindings.
//!
//! Uses stratified 4-tier lexicographic Min-Cost Max-Flow backed by `ac_library::MinCostFlowGraph`
//! (AtCoder Library Primal-Dual with Johnson potentials + binary-heap Dijkstra):
//!   1. Maximize fulfilled queued jobs under all hard constraints (spec & shared pool limits).
//!   2. Maximize standardized quota utilization value (expiring free cloud quotas prioritized).
//!   3. Minimize unnecessary start/stop churn (prefer keeping idle/starting capacity).
//!   4. Deterministic tie-breaking by `(provider_id, spec_id)`.

use ac_library::MinCostFlowGraph;
use std::collections::{BTreeMap, HashMap};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QueuedJobDemand {
    pub job_id: u64,
    pub labels: Vec<String>,
    pub owner: String,
    pub repo_full_name: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct QuotaSupplyInfo {
    pub authoritative: bool,
    pub limit: f64,
    pub remaining: f64,
    pub hard_limit_remaining: f64,
    /// Days remaining until quota resets (`None` for non-expiring local slots).
    pub days_until_reset: Option<f64>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct SpecCapacityInput {
    pub provider_id: String,
    pub spec_id: String,
    pub labels: Vec<String>,
    /// `"global"`, `"org:<owner>"`, or `"repo:<owner>/<repo>"`.
    pub scope: String,
    pub enabled: bool,
    pub allocatable: bool,
    /// Total spec concurrency ceiling (NOT pre-deducted).
    pub capacity: usize,
    /// Fixed executing/busy capacity (always preserved in `desired`).
    pub executing: usize,
    /// Currently online idle capacity.
    pub idle: usize,
    /// In-flight starting capacity (counts as expected available supply).
    pub starting: usize,
    /// Releasing capacity (NOT available supply; conservatively occupies spec/pool).
    pub releasing: usize,
    /// Uncertain capacity (NOT available supply; conservatively occupies spec/pool).
    pub uncertain: usize,
    pub pool_id: Option<String>,
    pub quota: Option<QuotaSupplyInfo>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SharedPoolCapacityInput {
    pub provider_id: String,
    pub pool_id: String,
    /// Total shared concurrency pool limit (NOT pre-deducted).
    pub limit: usize,
    /// Any additional external/non-cluster occupancy reported by the provider.
    pub external_occupied: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SpecTargetCapacity {
    pub provider_id: String,
    pub spec_id: String,
    /// Total running capacity target (includes fixed `executing` capacity).
    pub desired: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CapacitySolveResult {
    pub target_capacity: Vec<SpecTargetCapacity>,
    pub target_map: BTreeMap<(String, String), usize>,
    pub unfulfilled_demand: usize,
    pub matched_jobs: usize,
}

pub fn matches_scope(spec_scope: &str, job: &QueuedJobDemand) -> bool {
    let sc = spec_scope.trim();
    if sc.is_empty() || sc.eq_ignore_ascii_case("global") {
        return true;
    }
    if let Some(org) = sc.strip_prefix("org:") {
        return !job.owner.is_empty() && org.trim().eq_ignore_ascii_case(job.owner.trim());
    }
    if let Some(repo) = sc.strip_prefix("repo:") {
        return !job.repo_full_name.is_empty()
            && repo.trim().eq_ignore_ascii_case(job.repo_full_name.trim());
    }
    false
}

pub fn matches_labels(spec_labels: &[String], job_labels: &[String]) -> bool {
    if job_labels.is_empty() {
        return false;
    }
    job_labels
        .iter()
        .all(|req| spec_labels.iter().any(|cand| cand.eq_ignore_ascii_case(req)))
}

/// Deterministic standardized quota priority score in `[0, 4000]` (higher = more desirable).
///
/// - Cloud provider with authoritative periodic quota (`days_until_reset.is_some()`):
///   `[1000, 4000]` proportional to `usable_remaining_ratio * urgency`.
/// - Cloud provider missing quota metadata (deterministic degraded fallback): `500`.
/// - Local provider (`provider_local`, non-expiring slots): `200`.
pub fn compute_quota_priority_score(spec: &SpecCapacityInput) -> i64 {
    if spec.provider_id == "provider_local" {
        return 200;
    }
    let Some(ref q) = spec.quota else {
        return 500;
    };
    let Some(days_raw) = q.days_until_reset else {
        return 500;
    };
    if !q.authoritative || q.limit <= 0.0 {
        return 500;
    }
    let hard = q.hard_limit_remaining.max(0.0);
    let usable_denom = (q.limit - hard).max(1e-6);
    let usable_rem = (q.remaining - hard).max(0.0);
    let ratio = (usable_rem / usable_denom).clamp(0.0, 1.0);
    let days = days_raw.max(1.0);
    let urgency = (30.0 / days).clamp(0.25, 4.0);
    1000 + ((ratio * urgency / 4.0) * 3000.0).round() as i64
}

/// Solve global spec-level capacity targets from authoritative queued jobs, provider supply,
/// shared concurrency pools, and current runner/allocation lifecycle states.
pub fn solve_capacity(
    jobs: &[QueuedJobDemand],
    specs: &[SpecCapacityInput],
    pools: &[SharedPoolCapacityInput],
) -> CapacitySolveResult {
    let mut sorted_specs: Vec<&SpecCapacityInput> = specs.iter().collect();
    sorted_specs.sort_by(|a, b| {
        a.provider_id
            .cmp(&b.provider_id)
            .then_with(|| a.spec_id.cmp(&b.spec_id))
    });

    let mut sorted_jobs: Vec<&QueuedJobDemand> = jobs.iter().collect();
    sorted_jobs.sort_by_key(|j| j.job_id);

    let mut pool_map: BTreeMap<(String, String), &SharedPoolCapacityInput> = BTreeMap::new();
    for p in pools {
        pool_map.insert((p.provider_id.clone(), p.pool_id.clone()), p);
    }

    let mut pool_fixed_occ: HashMap<(String, String), usize> = pool_map
        .iter()
        .map(|(k, p)| (k.clone(), p.external_occupied))
        .collect();
    for sp in &sorted_specs {
        if let Some(ref pid) = sp.pool_id {
            let pk = (sp.provider_id.clone(), pid.clone());
            if let Some(occ) = pool_fixed_occ.get_mut(&pk) {
                *occ = occ.saturating_add(sp.executing + sp.releasing + sp.uncertain);
            }
        }
    }

    let n_jobs = sorted_jobs.len();
    let n_specs = sorted_specs.len();
    let pool_keys: Vec<(String, String)> = pool_map.keys().cloned().collect();
    let pool_idx_map: HashMap<(String, String), usize> = pool_keys
        .iter()
        .enumerate()
        .map(|(i, k)| (k.clone(), i))
        .collect();

    // Exact 4-tier lexicographic integer weights (strictly non-negative for Johnson-potential Dijkstra):
    // Tier 1: Max flow (1 per matched job)
    // Tier 2: Quota utilization priority `(4000 - score) * quota_weight`
    // Tier 3: Minimize new starts (`churn_weight`)
    // Tier 4: Deterministic spec index tie-break (`si * tie_weight`)
    let tie_weight: i64 = 1;
    let churn_weight: i64 = ((n_specs as i64 + 1) * (n_jobs as i64 + 1) * tie_weight).max(1) + 1;
    let quota_weight: i64 = ((n_jobs as i64 + 1) * churn_weight).max(1) + 1;

    let src = 0usize;
    let job_base = 1usize;
    let spec_base = job_base + n_jobs;
    let pool_base = spec_base + n_specs;
    let sink = pool_base + pool_keys.len();

    let mut mcmf = MinCostFlowGraph::<i64>::new(sink + 1);

    for (ji, job) in sorted_jobs.iter().enumerate() {
        mcmf.add_edge(src, job_base + ji, 1, 0);
        for (si, sp) in sorted_specs.iter().enumerate() {
            if matches_scope(&sp.scope, job) && matches_labels(&sp.labels, &job.labels) {
                mcmf.add_edge(job_base + ji, spec_base + si, 1, 0);
            }
        }
    }

    let mut tracked_edges: Vec<(usize, usize)> = Vec::new();

    for (si, sp) in sorted_specs.iter().enumerate() {
        let fixed_occ = sp.executing + sp.releasing + sp.uncertain;
        let avail_total = if sp.enabled && sp.allocatable {
            sp.capacity.saturating_sub(fixed_occ)
        } else {
            0
        };
        let keep_cap = avail_total.min(sp.idle + sp.starting);
        let scale_cap = avail_total.saturating_sub(keep_cap);

        let score = compute_quota_priority_score(sp).clamp(0, 4000);
        let base_cost = (4000 - score) * quota_weight + (si as i64) * tie_weight;
        let target_node = sp
            .pool_id
            .as_ref()
            .and_then(|pid| pool_idx_map.get(&(sp.provider_id.clone(), pid.clone())))
            .map(|&pi| pool_base + pi)
            .unwrap_or(sink);

        if keep_cap > 0 {
            let eid = mcmf.add_edge(spec_base + si, target_node, keep_cap as i64, base_cost);
            tracked_edges.push((si, eid));
        }
        if scale_cap > 0 {
            let eid = mcmf.add_edge(
                spec_base + si,
                target_node,
                scale_cap as i64,
                base_cost + churn_weight,
            );
            tracked_edges.push((si, eid));
        }
    }

    for (pi, pk) in pool_keys.iter().enumerate() {
        let limit = pool_map[pk].limit;
        let occ = pool_fixed_occ.get(pk).copied().unwrap_or(0);
        let rem_pool = limit.saturating_sub(occ);
        if rem_pool > 0 {
            mcmf.add_edge(pool_base + pi, sink, rem_pool as i64, 0);
        }
    }

    let (matched_i64, _) = mcmf.flow(src, sink, n_jobs as i64);
    let matched_jobs = matched_i64.max(0) as usize;

    let mut spec_matched = vec![0usize; n_specs];
    for (si, eid) in tracked_edges {
        let used = mcmf.get_edge(eid).flow.max(0) as usize;
        spec_matched[si] += used;
    }

    let mut target_capacity = Vec::with_capacity(n_specs);
    let mut target_map = BTreeMap::new();
    for (si, sp) in sorted_specs.iter().enumerate() {
        let desired = sp.executing + spec_matched[si];
        target_map.insert((sp.provider_id.clone(), sp.spec_id.clone()), desired);
        target_capacity.push(SpecTargetCapacity {
            provider_id: sp.provider_id.clone(),
            spec_id: sp.spec_id.clone(),
            desired,
        });
    }

    CapacitySolveResult {
        target_capacity,
        target_map,
        unfulfilled_demand: n_jobs.saturating_sub(matched_jobs),
        matched_jobs,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_spec(
        pid: &str,
        sid: &str,
        labels: &[&str],
        cap: usize,
        quota: Option<QuotaSupplyInfo>,
    ) -> SpecCapacityInput {
        SpecCapacityInput {
            provider_id: pid.into(),
            spec_id: sid.into(),
            labels: labels.iter().map(|s| (*s).into()).collect(),
            scope: "global".into(),
            enabled: true,
            allocatable: true,
            capacity: cap,
            executing: 0,
            idle: 0,
            starting: 0,
            releasing: 0,
            uncertain: 0,
            pool_id: None,
            quota,
        }
    }

    fn mk_job(id: u64, labels: &[&str], owner: &str, repo: &str) -> QueuedJobDemand {
        QueuedJobDemand {
            job_id: id,
            labels: labels.iter().map(|s| (*s).into()).collect(),
            owner: owner.into(),
            repo_full_name: format!("{owner}/{repo}"),
        }
    }

    #[test]
    fn a01_solver_handles_heterogeneous_labels_quota_priority_shared_pools_and_scopes() {
        let q_high = Some(QuotaSupplyInfo {
            authoritative: true,
            limit: 1600.0,
            remaining: 1500.0,
            hard_limit_remaining: 10.0,
            days_until_reset: Some(5.0),
        });
        let q_low = Some(QuotaSupplyInfo {
            authoritative: true,
            limit: 1800.0,
            remaining: 200.0,
            hard_limit_remaining: 30.0,
            days_until_reset: Some(28.0),
        });

        // 1. Generic + specialized label intersection -> global matching fulfills both
        let specs = vec![
            mk_spec("provider_cnb", "linux-gpu", &["linux", "gpu"], 1, q_high.clone()),
            mk_spec("provider_cnb", "linux-x64", &["linux"], 1, q_low.clone()),
        ];
        let jobs = vec![
            mk_job(1, &["linux"], "Atelier", "RunnerMeld"),
            mk_job(2, &["linux", "gpu"], "Atelier", "RunnerMeld"),
        ];
        let res = solve_capacity(&jobs, &specs, &[]);
        assert_eq!(res.matched_jobs, 2);
        assert_eq!(res.unfulfilled_demand, 0);

        // 2. Expiring cloud quota prioritized over lower cloud quota & local slots
        let specs2 = vec![
            mk_spec("provider_cnb", "linux-x64", &["linux-x64"], 2, q_high.clone()),
            mk_spec("provider_circleci", "linux-x64", &["linux-x64"], 2, q_low.clone()),
            mk_spec("provider_local", "linux-x64", &["linux-x64"], 2, None),
        ];
        let jobs2 = vec![mk_job(1, &["linux-x64"], "Atelier", "RunnerMeld")];
        let res2 = solve_capacity(&jobs2, &specs2, &[]);
        assert_eq!(res2.target_map[&("provider_cnb".into(), "linux-x64".into())], 1);
        assert_eq!(res2.target_map[&("provider_circleci".into(), "linux-x64".into())], 0);
        assert_eq!(res2.target_map[&("provider_local".into(), "linux-x64".into())], 0);

        // 3. Shared concurrency pool caps combined capacity across specs
        let mut az_lin = mk_spec("provider_azure", "linux-x64", &["linux"], 1, q_high.clone());
        az_lin.pool_id = Some("azure-free".into());
        let mut az_win = mk_spec("provider_azure", "windows-x64", &["windows"], 1, q_high.clone());
        az_win.pool_id = Some("azure-free".into());
        let pools = vec![SharedPoolCapacityInput {
            provider_id: "provider_azure".into(),
            pool_id: "azure-free".into(),
            limit: 1,
            external_occupied: 0,
        }];
        let jobs3 = vec![
            mk_job(1, &["linux"], "Atelier", "RunnerMeld"),
            mk_job(2, &["windows"], "Atelier", "RunnerMeld"),
        ];
        let res3 = solve_capacity(&jobs3, &[az_lin, az_win], &pools);
        assert_eq!(res3.matched_jobs, 1);
        assert_eq!(res3.unfulfilled_demand, 1);

        // 4. Lifecycle states: executing preserved, releasing & uncertain conservatively occupy cap,
        //    zero demand drops desired to executing only (no hot standby).
        let mut s_life = mk_spec("provider_cnb", "linux-x64", &["linux"], 4, q_high.clone());
        s_life.executing = 1;
        s_life.starting = 1;
        s_life.releasing = 1;
        s_life.uncertain = 1;
        let res_life = solve_capacity(&jobs3[..1], &[s_life.clone()], &[]);
        assert_eq!(res_life.matched_jobs, 1);
        assert_eq!(res_life.target_map[&("provider_cnb".into(), "linux-x64".into())], 2);
        let res_zero = solve_capacity(&[], &[s_life], &[]);
        assert_eq!(res_zero.target_map[&("provider_cnb".into(), "linux-x64".into())], 1);

        // 5. Repo & Org scope enforcement
        let mut s_repo = mk_spec("provider_cnb", "repo-a", &["linux"], 1, q_high);
        s_repo.scope = "repo:Atelier/RepoA".into();
        let res_scope = solve_capacity(
            &[
                mk_job(1, &["linux"], "Atelier", "RepoA"),
                mk_job(2, &["linux"], "Atelier", "RepoB"),
            ],
            &[s_repo],
            &[],
        );
        assert_eq!(res_scope.matched_jobs, 1);
        assert_eq!(res_scope.unfulfilled_demand, 1);
    }
}
