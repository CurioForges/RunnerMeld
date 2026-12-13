//! Stateless global capacity solver for RunnerMeld (A01).
//!
//! Pure computation module — NEVER calls Gitea API, Kernel SDK, or provider handlers,
//! NEVER mutates storage, and NEVER outputs job-to-runner bindings.
//!
//! Uses stratified 5-tier lexicographic Min-Cost Max-Flow backed by `ac_library::MinCostFlowGraph`
//! (AtCoder Library Primal-Dual with Johnson potentials + binary-heap Dijkstra):
//!   1. Maximize fulfilled queued jobs under all hard constraints (spec & shared pool limits).
//!   2. Retain already-admitted in-flight capacity when it can serve the queued jobs.
//!   3. Maximize standardized quota utilization value (expiring free cloud quotas prioritized).
//!   4. Minimize unnecessary start/stop churn (prefer keeping idle/starting capacity).
//!   5. Deterministic tie-breaking by `(provider_id, spec_id)`.

use ac_library::MinCostFlowGraph;
use std::collections::{BTreeMap, HashMap, HashSet};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QueuedJobDemand {
    pub job_id: u64,
    pub labels: Vec<String>,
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

/// One uncommitted balance for all priced specifications of a provider.
#[derive(Clone, Debug, serde::Deserialize)]
pub struct StartBudget {
    pub remaining: usize,
    #[serde(rename = "admission_costs")]
    pub costs: HashMap<String, usize>,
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

pub fn matches_labels(spec_labels: &[String], job_labels: &[String]) -> bool {
    if job_labels.is_empty() {
        return false;
    }
    job_labels.iter().all(|req| {
        spec_labels
            .iter()
            .any(|cand| cand.eq_ignore_ascii_case(req))
    })
}

/// Deterministic standardized quota priority score in `[0, 4000]` (higher = more desirable).
///
/// - Cloud provider with authoritative periodic quota (`days_until_reset.is_some()`):
///   `[1000, 4000]` proportional to `usable_remaining_ratio * urgency`.
/// - Cloud provider missing quota metadata (deterministic degraded fallback): `500`.
/// - Local provider (`provider_local`, non-expiring slots): `200`.
pub fn compute_quota_priority_score(spec: &SpecCapacityInput) -> i64 {
    quota_priority(&spec.provider_id, spec.quota.as_ref())
}

pub(crate) fn quota_priority(provider_id: &str, quota: Option<&QuotaSupplyInfo>) -> i64 {
    if provider_id == "provider_local" {
        return 200;
    }
    let Some(q) = quota else {
        return 500;
    };
    let Some(days_raw) = q.days_until_reset else {
        return 500;
    };
    if !q.authoritative
        || q.limit <= 0.0
        || [q.limit, q.remaining, q.hard_limit_remaining, days_raw]
            .iter()
            .any(|v| !v.is_finite())
    {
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
    budgets: &HashMap<String, StartBudget>,
) -> Result<CapacitySolveResult, &'static str> {
    let mut sorted_specs: Vec<&SpecCapacityInput> = specs.iter().collect();
    sorted_specs.sort_by(|a, b| {
        a.provider_id
            .cmp(&b.provider_id)
            .then_with(|| a.spec_id.cmp(&b.spec_id))
    });

    let mut sorted_jobs: Vec<&QueuedJobDemand> = jobs.iter().collect();
    sorted_jobs.sort_by_key(|j| j.job_id);

    let mut caps = vec![sorted_jobs.len(); sorted_specs.len()];
    let mut priced = BTreeMap::new();
    for (index, spec) in sorted_specs.iter().enumerate() {
        if let Some(budget) = budgets.get(&spec.provider_id) {
            if let Some(&cost) = budget.costs.get(&spec.spec_id) {
                if cost == 0 {
                    return Err("invalid admission cost");
                }
                caps[index] = caps[index].min(budget.remaining / cost);
                priced.entry(&spec.provider_id).or_insert_with(Vec::new).push((index, cost));
            }
        }
    }

    if priced.is_empty() {
        return solve_with_start_caps(&sorted_jobs, &sorted_specs, pools, &caps, &priced).map(|(result, _, _)| result);
    }

    // The flow solves the existing objective under per-spec ceilings. When
    // its plan exceeds a shared balance, at least one of the contributing
    // lanes must reduce spend by its share of the excess. Branch only on
    // those ceilings, using each relaxed solution as an objective bound.
    let mut pending = vec![caps];
    let mut seen = HashSet::new();
    let mut best: Option<(CapacitySolveResult, i128)> = None;
    while let Some(caps) = pending.pop() {
        if !seen.insert(caps.clone()) {
            continue;
        }
        let (result, cost, starts) = solve_with_start_caps(&sorted_jobs, &sorted_specs, pools, &caps, &priced)?;
        if best.as_ref().is_some_and(|(prior, prior_cost)|
            result.matched_jobs < prior.matched_jobs
                || (result.matched_jobs == prior.matched_jobs && cost >= *prior_cost))
        {
            continue;
        }
        let violation = priced.iter().find_map(|(provider, lanes)| {
            let spent = lanes.iter().map(|&(i, price)| (starts[i] as u128) * (price as u128)).sum::<u128>();
            let remaining = budgets[*provider].remaining as u128;
            (spent > remaining).then(|| (lanes, spent - remaining))
        });
        if let Some((lanes, excess)) = violation {
            let contributors = lanes.iter().filter(|&&(i, _)| starts[i] > 0).count();
            let share = excess.div_ceil(contributors as u128);
            for &(i, price) in lanes {
                let reduction = share.div_ceil(price as u128);
                if reduction <= starts[i] as u128 {
                    let mut branch = caps.clone();
                    branch[i] = starts[i] - reduction as usize;
                    pending.push(branch);
                }
            }
        } else {
            best = Some((result, cost));
        }
    }
    best.map(|(result, _)| result).ok_or("no feasible capacity plan")
}

fn solve_with_start_caps(
    sorted_jobs: &[&QueuedJobDemand],
    sorted_specs: &[&SpecCapacityInput],
    pools: &[SharedPoolCapacityInput],
    start_caps: &[usize],
    priced: &BTreeMap<&String, Vec<(usize, usize)>>,
) -> Result<(CapacitySolveResult, i128, Vec<usize>), &'static str> {
    let mut pool_map: BTreeMap<(String, String), &SharedPoolCapacityInput> = BTreeMap::new();
    for p in pools {
        if pool_map
            .insert((p.provider_id.clone(), p.pool_id.clone()), p)
            .is_some()
        {
            return Err("duplicate shared pool");
        }
    }

    let mut pool_fixed_occ: HashMap<(String, String), usize> = pool_map
        .iter()
        .map(|(k, p)| (k.clone(), p.external_occupied))
        .collect();
    for sp in sorted_specs {
        if let Some(ref pid) = sp.pool_id {
            let pk = (sp.provider_id.clone(), pid.clone());
            let occ = pool_fixed_occ.get_mut(&pk).ok_or("unknown shared pool")?;
            *occ = occ
                .saturating_add(sp.executing)
                .saturating_add(sp.releasing)
                .saturating_add(sp.uncertain);
        }
    }

    let mut budgeted_pool_occ = HashMap::new();
    for sp in sorted_specs {
        if let Some(pool) = &sp.pool_id {
            if priced.contains_key(&sp.provider_id) {
                let key = (sp.provider_id.clone(), pool.clone());
                let occupied = budgeted_pool_occ.entry(key.clone()).or_insert(pool_fixed_occ[&key]);
                *occupied = occupied.saturating_add(sp.starting).saturating_add(sp.idle);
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

    // Maximize matches, then reuse in-flight starts before spending new capacity.
    // Within equally retaining plans the existing quota, churn, and tie priorities remain.
    let jobs_cost = i128::try_from(n_jobs).map_err(|_| "job count overflow")?;
    let specs_cost = i128::try_from(n_specs).map_err(|_| "spec count overflow")?;
    let churn_weight = jobs_cost
        .checked_mul(specs_cost)
        .and_then(|v| v.checked_add(1))
        .ok_or("churn weight overflow")?;
    let quota_weight = jobs_cost
        .checked_mul(churn_weight)
        .and_then(|v| {
            jobs_cost
                .checked_mul(specs_cost)
                .and_then(|tie| v.checked_add(tie))
        })
        .and_then(|v| v.checked_add(1))
        .ok_or("quota weight overflow")?;

    let retain_weight = quota_weight
        .checked_mul(4000)
        .and_then(|v| v.checked_add(churn_weight))
        .and_then(|v| v.checked_add(specs_cost))
        .and_then(|v| v.checked_mul(jobs_cost))
        .and_then(|v| v.checked_add(1))
        .ok_or("retention weight overflow")?;

    let src = 0usize;
    let job_base = 1usize;
    let spec_base = job_base.checked_add(n_jobs).ok_or("job index overflow")?;
    let pool_base = spec_base
        .checked_add(n_specs)
        .ok_or("spec index overflow")?;
    let start_pool_base = pool_base.checked_add(pool_keys.len()).ok_or("pool index overflow")?;
    let start_pool_nodes: HashMap<_, _> = pool_keys.iter()
        .filter(|key| budgeted_pool_occ.contains_key(*key))
        .enumerate().map(|(i, key)| (key, start_pool_base + i)).collect();
    let sink = start_pool_base.checked_add(start_pool_nodes.len()).ok_or("pool index overflow")?;
    let node_count = sink.checked_add(1).ok_or("node count overflow")?;
    let max_unit_cost = quota_weight
        .checked_mul(4000)
        .and_then(|v| v.checked_add(churn_weight))
        .and_then(|v| v.checked_add(specs_cost))
        .and_then(|v| v.checked_add(retain_weight))
        .ok_or("unit cost overflow")?;
    // Bound total cost and residual-path arithmetic inside the library, not just edge costs.
    let nodes_cost = i128::try_from(node_count).map_err(|_| "node count overflow")?;
    max_unit_cost
        .checked_mul(nodes_cost)
        .and_then(|v| v.checked_mul(jobs_cost.max(1)))
        .and_then(|v| v.checked_mul(4))
        .ok_or("graph cost overflow")?;

    let mut mcmf = MinCostFlowGraph::<i128>::new(node_count);

    for (ji, job) in sorted_jobs.iter().enumerate() {
        mcmf.add_edge(src, job_base + ji, 1, 0);
        for (si, sp) in sorted_specs.iter().enumerate() {
            if matches_labels(&sp.labels, &job.labels) {
                mcmf.add_edge(job_base + ji, spec_base + si, 1, 0);
            }
        }
    }

    let mut tracked_edges = Vec::new();

    for (si, sp) in sorted_specs.iter().enumerate() {
        let fixed_occ = sp
            .executing
            .saturating_add(sp.releasing)
            .saturating_add(sp.uncertain);
        let avail_total = if sp.enabled && sp.allocatable {
            sp.capacity.saturating_sub(fixed_occ).min(n_jobs)
        } else {
            0
        };
        let starting_cap = avail_total.min(sp.starting);
        let idle_cap = (avail_total - starting_cap).min(sp.idle);
        let scale_cap = (avail_total - starting_cap - idle_cap).min(start_caps[si]);

        let score = compute_quota_priority_score(sp).clamp(0, 4000);
        let base_cost = i128::from(4000 - score) * quota_weight + si as i128;
        let target_node = sp
            .pool_id
            .as_ref()
            .and_then(|pid| pool_idx_map.get(&(sp.provider_id.clone(), pid.clone())))
            .map(|&pi| pool_base + pi)
            .unwrap_or(sink);

        if starting_cap > 0 {
            let eid = mcmf.add_edge(spec_base + si, target_node, starting_cap as i128, base_cost);
            tracked_edges.push((si, eid, false));
        }
        if idle_cap > 0 {
            let eid = mcmf.add_edge(spec_base + si, target_node, idle_cap as i128, base_cost + retain_weight);
            tracked_edges.push((si, eid, false));
        }
        if scale_cap > 0 {
            let start_node = sp.pool_id.as_ref()
                .and_then(|pool| start_pool_nodes.get(&(sp.provider_id.clone(), pool.clone())))
                .copied().unwrap_or(target_node);
            let eid = mcmf.add_edge(
                spec_base + si,
                start_node,
                scale_cap as i128,
                base_cost + retain_weight + churn_weight,
            );
            tracked_edges.push((si, eid, true));
        }
    }

    for (pi, pk) in pool_keys.iter().enumerate() {
        let limit = pool_map[pk].limit;
        let occ = pool_fixed_occ.get(pk).copied().unwrap_or(0);
        let rem_pool = limit.saturating_sub(occ).min(n_jobs);
        if rem_pool > 0 {
            mcmf.add_edge(pool_base + pi, sink, rem_pool as i128, 0);
        }
        if let Some(&node) = start_pool_nodes.get(pk) {
            // Starting a replacement cannot use a slot that will be freed
            // only after another lease is withdrawn and released.
            let free = limit.saturating_sub(budgeted_pool_occ[pk]).min(n_jobs);
            mcmf.add_edge(node, pool_base + pi, free as i128, 0);
        }
    }

    let (matched_flow, cost) = mcmf.flow(src, sink, jobs_cost);
    let matched_jobs = matched_flow.max(0) as usize;

    let mut spec_matched = vec![0usize; n_specs];
    let mut starts = vec![0; n_specs];
    for (si, eid, new_start) in tracked_edges {
        let used = mcmf.get_edge(eid).flow.max(0) as usize;
        spec_matched[si] += used;
        if new_start {
            starts[si] = used;
        }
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

    Ok((CapacitySolveResult {
        target_capacity,
        target_map,
        unfulfilled_demand: n_jobs.saturating_sub(matched_jobs),
        matched_jobs,
    }, cost, starts))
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

    fn mk_job(id: u64, labels: &[&str]) -> QueuedJobDemand {
        QueuedJobDemand {
            job_id: id,
            labels: labels.iter().map(|s| (*s).into()).collect(),
        }
    }

    #[test]
    fn a01_solver_handles_heterogeneous_labels_quota_priority_and_shared_pools() {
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
            mk_spec(
                "provider_cnb",
                "linux-gpu",
                &["linux", "gpu"],
                1,
                q_high.clone(),
            ),
            mk_spec("provider_cnb", "linux-x64", &["linux"], 1, q_low.clone()),
        ];
        let jobs = vec![
            mk_job(1, &["linux"]),
            mk_job(2, &["linux", "gpu"]),
        ];
        let res = solve_capacity(&jobs, &specs, &[], &HashMap::new()).unwrap();
        assert_eq!(res.matched_jobs, 2);
        assert_eq!(res.unfulfilled_demand, 0);

        // 2. Expiring cloud quota prioritized over lower cloud quota & local slots
        let specs2 = vec![
            mk_spec(
                "provider_cnb",
                "linux-x64",
                &["linux-x64"],
                2,
                q_high.clone(),
            ),
            mk_spec(
                "provider_circleci",
                "linux-x64",
                &["linux-x64"],
                2,
                q_low.clone(),
            ),
            mk_spec("provider_local", "linux-x64", &["linux-x64"], 2, None),
        ];
        let jobs2 = vec![mk_job(1, &["linux-x64"])];
        let res2 = solve_capacity(&jobs2, &specs2, &[], &HashMap::new()).unwrap();
        assert_eq!(
            res2.target_map[&("provider_cnb".into(), "linux-x64".into())],
            1
        );
        assert_eq!(
            res2.target_map[&("provider_circleci".into(), "linux-x64".into())],
            0
        );
        assert_eq!(
            res2.target_map[&("provider_local".into(), "linux-x64".into())],
            0
        );

        // 3. Shared concurrency pool caps combined capacity across specs
        let mut az_lin = mk_spec("provider_azure", "linux-x64", &["linux"], 1, q_high.clone());
        az_lin.pool_id = Some("azure-free".into());
        let mut az_win = mk_spec(
            "provider_azure",
            "windows-x64",
            &["windows"],
            1,
            q_high.clone(),
        );
        az_win.pool_id = Some("azure-free".into());
        let pools = vec![SharedPoolCapacityInput {
            provider_id: "provider_azure".into(),
            pool_id: "azure-free".into(),
            limit: 1,
            external_occupied: 0,
        }];
        let jobs3 = vec![
            mk_job(1, &["linux"]),
            mk_job(2, &["windows"]),
        ];
        let res3 = solve_capacity(&jobs3, &[az_lin, az_win], &pools, &HashMap::new()).unwrap();
        assert_eq!(res3.matched_jobs, 1);
        assert_eq!(res3.unfulfilled_demand, 1);

        // 4. Lifecycle states: executing preserved, releasing & uncertain conservatively occupy cap,
        //    zero demand drops desired to executing only (no hot standby).
        let mut s_life = mk_spec("provider_cnb", "linux-x64", &["linux"], 4, q_high.clone());
        s_life.executing = 1;
        s_life.starting = 1;
        s_life.releasing = 1;
        s_life.uncertain = 1;
        let res_life = solve_capacity(&jobs3[..1], &[s_life.clone()], &[], &HashMap::new()).unwrap();
        assert_eq!(res_life.matched_jobs, 1);
        assert_eq!(
            res_life.target_map[&("provider_cnb".into(), "linux-x64".into())],
            2
        );
        let res_zero = solve_capacity(&[], &[s_life], &[], &HashMap::new()).unwrap();
        assert_eq!(
            res_zero.target_map[&("provider_cnb".into(), "linux-x64".into())],
            1
        );

    }

    #[test]
    fn taking_first_job_does_not_replace_a_compatible_in_flight_runner() {
        let jobs = [mk_job(2, &["linux-x64"])];
        let mut original = mk_spec("original", "linux", &["linux-x64"], 3, None);
        original.executing = 1;
        original.starting = 1;
        let preferred = mk_spec("preferred", "linux", &["linux-x64"], 3, Some(QuotaSupplyInfo {
            authoritative: true,
            limit: 1600.0,
            remaining: 1500.0,
            hard_limit_remaining: 10.0,
            days_until_reset: Some(5.0),
        }));
        let result = solve_capacity(&jobs, &[original.clone(), preferred.clone()], &[], &HashMap::new()).unwrap();
        assert_eq!(result.target_map[&("original".into(), "linux".into())], 2);
        assert_eq!(result.target_map[&("preferred".into(), "linux".into())], 0);

        // Once already online, normal quota ranking still applies.
        let mut online = original.clone();
        online.starting = 0;
        online.idle = 1;
        let result = solve_capacity(&jobs, &[online, preferred.clone()], &[], &HashMap::new()).unwrap();
        assert_eq!(result.target_map[&("original".into(), "linux".into())], 1);
        assert_eq!(result.target_map[&("preferred".into(), "linux".into())], 1);

        // Quota still selects a provider for uncovered demand.
        let jobs = [jobs[0].clone(), mk_job(3, &["linux-x64"])];
        let result = solve_capacity(&jobs, &[original, preferred], &[], &HashMap::new()).unwrap();
        assert_eq!(result.target_map[&("original".into(), "linux".into())], 2);
        assert_eq!(result.target_map[&("preferred".into(), "linux".into())], 1);
    }

    #[test]
    fn rust_solver_matches_exhaustive_objective_and_is_order_independent() {
        use std::cmp::Reverse;
        let mut rng = 5u64;
        let mut next = |n: usize| {
            rng = rng.wrapping_mul(6364136223846793005).wrapping_add(1);
            ((rng >> 32) as usize) % n
        };
        for _ in 0..256 {
            let mut specs = Vec::new();
            for i in 0..3 {
                let tags = ["linux", "gpu"];
                let mut sp = mk_spec(
                    if i == 2 {
                        "provider_local"
                    } else {
                        "provider_cloud"
                    },
                    &i.to_string(),
                    &tags[..1 + next(2)],
                    next(4),
                    None,
                );
                sp.idle = next(3);
                sp.starting = next(2);
                sp.executing = next(2);
                sp.releasing = next(2);
                if i < 2 {
                    sp.pool_id = Some("shared".into());
                }
                specs.push(sp);
            }
            let jobs: Vec<_> = (0..4)
                .map(|i| {
                    let tags = ["linux", "gpu"];
                    mk_job(i, &tags[..1 + next(2)])
                })
                .collect();
            let pool = SharedPoolCapacityInput {
                provider_id: "provider_cloud".into(),
                pool_id: "shared".into(),
                limit: next(6),
                external_occupied: next(2),
            };
            let objective = |counts: [usize; 3]| {
                let fulfilled: usize = counts.iter().sum();
                let score: i64 = counts
                    .iter()
                    .zip(&specs)
                    .map(|(&c, s)| c as i64 * compute_quota_priority_score(s))
                    .sum();
                let retained: usize = counts.iter().zip(&specs)
                    .map(|(&c, s)| c.min(s.starting)).sum();
                let starts: usize = counts
                    .iter()
                    .zip(&specs)
                    .map(|(&c, s)| c.saturating_sub(s.idle + s.starting))
                    .sum();
                let tie: usize = counts.iter().enumerate().map(|(i, &c)| i * c).sum();
                (fulfilled, retained, score, Reverse(starts), Reverse(tie))
            };
            let mut best = objective([0; 3]);
            for mut encoding in 0usize..4usize.pow(jobs.len() as u32) {
                let mut counts = [0; 3];
                let mut valid = true;
                for job in &jobs {
                    let i = encoding % 4;
                    encoding /= 4;
                    if i == 3 {
                        continue;
                    }
                    if !matches_labels(&specs[i].labels, &job.labels) {
                        valid = false;
                        break;
                    }
                    counts[i] += 1;
                }
                if !valid
                    || specs
                        .iter()
                        .zip(counts)
                        .any(|(s, c)| c > s.capacity.saturating_sub(s.executing + s.releasing))
                {
                    continue;
                }
                let fixed: usize = specs[..2].iter().map(|s| s.executing + s.releasing).sum();
                if counts[0] + counts[1] > pool.limit.saturating_sub(pool.external_occupied + fixed)
                {
                    continue;
                }
                best = best.max(objective(counts));
            }
            let result = solve_capacity(&jobs, &specs, std::slice::from_ref(&pool), &HashMap::new()).unwrap();
            let counts =
                std::array::from_fn(|i| result.target_capacity[i].desired - specs[i].executing);
            assert_eq!(objective(counts), best);
            let reversed_jobs: Vec<_> = jobs.iter().cloned().rev().collect();
            let reversed_specs: Vec<_> = specs.iter().cloned().rev().collect();
            assert_eq!(
                result,
                solve_capacity(&reversed_jobs, &reversed_specs, &[pool], &HashMap::new()).unwrap()
            );
        }
    }

    #[test]
    fn shared_credits_constrain_the_mixed_batch_and_reuse_reserved_capacity() {
        let provider = "circle";
        let mut linux = mk_spec(provider, "linux", &["linux"], 10, None);
        let mut win = mk_spec(provider, "win", &["win"], 10, None);
        let mut mac = mk_spec(provider, "mac", &["mac"], 1, None);
        for spec in [&mut linux, &mut win, &mut mac] {
            spec.pool_id = Some("free".into());
        }
        win.starting = 1;
        let pool = SharedPoolCapacityInput {
            provider_id: provider.into(), pool_id: "free".into(), limit: 10, external_occupied: 0,
        };
        let cloud_specs = [linux, win, mac];
        let mut jobs = (0..4).map(|id| mk_job(id, &["linux"])).collect::<Vec<_>>();
        jobs.extend((4..6).map(|id| mk_job(id, &["win"])));
        jobs.push(mk_job(6, &["mac"]));
        let mut budgets = HashMap::from([(provider.into(), StartBudget {
            remaining: 782, costs: HashMap::from([("linux".into(), 100), ("win".into(), 400), ("mac".into(), 2000)]),
        })]);
        let solve = |specs: &[SpecCapacityInput], pools: &[SharedPoolCapacityInput], budgets: &HashMap<String, StartBudget>| {
            solve_capacity(&jobs, specs, pools, budgets).unwrap()
        };
        let result = solve(&cloud_specs, std::slice::from_ref(&pool), &budgets);
        assert_eq!(result.matched_jobs, 5);
        assert_eq!(result.target_map[&(provider.into(), "mac".into())], 0);

        let mut specs = cloud_specs.to_vec();
        specs.push(mk_spec("provider_local", "linux", &["linux"], 1, None));
        let mixed = solve(&specs, std::slice::from_ref(&pool), &budgets);
        assert_eq!(mixed.matched_jobs, 6);
        assert_eq!(mixed.target_map[&(provider.into(), "win".into())], 2);
        assert_eq!(mixed.target_map[&(provider.into(), "linux".into())], 3);

        for (remaining, matches) in [(699, 5), (700, 6), (0, 2)] {
            budgets.get_mut(provider).unwrap().remaining = remaining;
            assert_eq!(solve(&specs, std::slice::from_ref(&pool), &budgets).matched_jobs, matches);
        }
        budgets.get_mut(provider).unwrap().remaining = 782;
        let small_pool = SharedPoolCapacityInput { limit: 3, external_occupied: 1, ..pool };
        let result = solve(&specs, &[small_pool], &budgets);
        assert_eq!(result.matched_jobs, 3);
    }

    #[test]
    fn priced_pool_only_offers_slots_free_before_withdrawal() {
        let mut old = mk_spec("cloud", "old", &["old"], 4, None);
        let mut new = mk_spec("cloud", "new", &["new"], 4, None);
        old.idle = 1;
        old.pool_id = Some("free".into());
        new.pool_id = Some("free".into());
        let pools = [SharedPoolCapacityInput {
            provider_id: "cloud".into(), pool_id: "free".into(), limit: 1, external_occupied: 0,
        }];
        let budgets = HashMap::from([("cloud".into(), StartBudget {
            remaining: 782, costs: HashMap::from([("old".into(), 100), ("new".into(), 100)]),
        })]);
        let result = solve_capacity(&[mk_job(1, &["new"])], &[old, new], &pools, &budgets).unwrap();
        assert_eq!(result.matched_jobs, 0);
    }

    #[test]
    fn capacity_larger_than_signed_flow_is_clipped_before_cast() {
        let spec = mk_spec("provider_local", "local", &["linux"], usize::MAX, None);
        let job = mk_job(1, &["linux"]);
        assert_eq!(
            solve_capacity(&[job.clone()], &[spec.clone()], &[], &HashMap::new())
                .unwrap()
                .matched_jobs,
            1
        );
    }
}
