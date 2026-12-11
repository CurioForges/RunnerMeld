//! Read-only capacity evidence. The Provider's aggregates attest completeness;
//! matching resource identities, not aggregate arithmetic, proves the overlap.
use crate::allocation::AllocationRecord;
use crate::reconciler::{SharedPoolSnapshot, SpecSupply};
use serde_json::Value;
use std::collections::{HashMap, HashSet};

pub(crate) struct OccupiedResource {
    id: String,
    spec: String,
    client_ref: Option<String>,
    waiting_create_op: Option<String>,
}

#[derive(Debug)]
pub(crate) enum SupplyError {
    Invalid(String),
    Mixed(String),
}

impl From<String> for SupplyError {
    fn from(message: String) -> Self { Self::Invalid(message) }
}

impl SupplyError {
    pub(crate) fn message(self) -> String {
        match self { Self::Invalid(message) | Self::Mixed(message) => message }
    }
}

impl OccupiedResource {
    pub(crate) fn matches_waiting(&self, a: &AllocationRecord) -> bool {
        a.session_phase == "executing" && a.start_authorized && a.gitea_runner_id.is_none()
            && self.waiting_create_op.as_deref() == Some(&a.create_op_id)
            && self.client_ref.as_deref() == Some(&a.allocation_id) && self.spec == a.spec_id
            && a.resource_id.as_deref() == Some(&self.id)
    }

    pub(crate) fn read(
        provider: &str,
        rows: &[Value],
        specs: &HashMap<(String, String), SpecSupply>,
        pools: &HashMap<(String, String), SharedPoolSnapshot>,
    ) -> Result<Vec<Self>, SupplyError> {
        let mut seen = HashSet::new();
        let mut active_count = HashMap::<&str, usize>::new();
        let mut pool_count = HashMap::<&str, (usize, usize)>::new();
        let mut occupied = Vec::new();
        for row in rows {
            let id = required_string(row, "resource_id")?;
            if !seen.insert(id) {
                return Err(format!("{provider} returned a duplicate resource ID").into());
            }
            let phase = required_string(row, "state")?;
            let reserved = matches!(phase, "creating" | "starting");
            let active = matches!(phase, "ready" | "stopping" | "releasing" | "uncertain");
            match phase {
                "released" | "stopped" | "failed" => continue,
                "creating" | "starting" | "ready" | "stopping" | "releasing" | "uncertain" => {}
                _ => {
                    return Err(format!(
                        "{provider} returned an unrecognized resource state"
                    ).into())
                }
            }
            let spec_id = required_string(row, "spec_id")?;
            let spec = specs
                .get(&(provider.to_owned(), spec_id.to_owned()))
                .ok_or_else(|| {
                    format!("{provider} has an occupied resource with an unknown spec")
                })?;
            // Specs and shared pools count the same resource identities.
            // Uncertain resources occupy capacity but aren't available supply.
            if reserved || active {
                *active_count.entry(spec_id).or_default() += 1;
            }
            if let Some(pool) = &spec.pool_id {
                let (active_count, reserved_count) = pool_count.entry(pool).or_default();
                if reserved {
                    *reserved_count += 1;
                } else {
                    *active_count += 1;
                }
            }
            let client_ref = match row.get("client_ref") {
                None | Some(Value::Null) => None,
                Some(Value::String(s)) if s.trim().is_empty() => None,
                Some(Value::String(s)) => Some(s.to_owned()),
                _ => return Err(format!("{provider} returned an invalid client_ref").into()),
            };
            let waiting_create_op = AllocationRecord::waiting_for_registration(row)
                .then(|| row["runner_runtime"]["operations"]["create"]["id"].as_str().map(str::to_owned))
                .flatten();
            occupied.push(Self {
                id: id.to_owned(),
                spec: spec_id.to_owned(),
                client_ref,
                waiting_create_op,
            });
        }
        for ((pid, sid), spec) in specs.iter().filter(|((pid, _), _)| pid == provider) {
            if active_count.get(sid.as_str()).copied().unwrap_or_default() != spec.active_count {
                return Err(SupplyError::Mixed(format!(
                    "{pid}/{sid}: resource list disagrees with active_count"
                )));
            }
        }
        for ((pid, pool_id), pool) in pools.iter().filter(|((pid, _), _)| pid == provider) {
            let (active, reserved) = pool_count.get(pool_id.as_str()).copied().unwrap_or_default();
            if active.checked_add(pool.externally_active) != Some(pool.active)
                || reserved != pool.reserved
            {
                return Err(SupplyError::Mixed(format!(
                    "{pid}/{pool_id}: resource list disagrees with shared-pool counts"
                )));
            }
        }
        Ok(occupied)
    }
}

fn required_string<'a>(row: &'a Value, key: &str) -> Result<&'a str, String> {
    row.get(key)
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| format!("provider resource missing {key}"))
}

/// Count only the provider resources not represented by an open Cluster
/// allocation. A late-created resource matched by client_ref counts once, even
/// before Cluster has committed its resource_id. Reject ambiguous ownership:
/// it is not safe to infer either free capacity or a replacement target.
pub(crate) fn external_occupancy(
    provider: &str,
    resources: &[OccupiedResource],
    allocations: &[AllocationRecord],
) -> Result<HashMap<String, usize>, String> {
    let mut refs = HashMap::new();
    let mut ids = HashMap::new();
    for a in allocations.iter().filter(|a| a.provider_id == provider) {
        if refs.insert(a.allocation_id.as_str(), a).is_some() {
            return Err(format!("{provider}: duplicate open allocation ID"));
        }
        if let Some(id) = a.resource_id.as_deref() {
            if ids.insert(id, a).is_some() {
                return Err(format!(
                    "{provider}: multiple allocations claim the same resource"
                ));
            }
        }
    }
    let mut occupied_by_spec = HashMap::new();
    let mut matched_allocations = HashSet::new();
    for resource in resources {
        let by_ref = resource
            .client_ref
            .as_deref()
            .and_then(|r| refs.get(r))
            .copied();
        let by_id = ids.get(resource.id.as_str()).copied();
        if let Some(owner) = by_ref.or(by_id) {
            if owner.spec_id != resource.spec
                || owner
                    .resource_id
                    .as_deref()
                    .is_some_and(|id| id != resource.id)
                || resource
                    .client_ref
                    .as_deref()
                    .is_some_and(|r| r != owner.allocation_id)
                || !matched_allocations.insert(owner.allocation_id.as_str())
            {
                return Err(format!(
                    "{provider}: ambiguous resource / allocation identity"
                ));
            }
        } else {
            *occupied_by_spec.entry(resource.spec.clone()).or_default() += 1;
        }
    }
    Ok(occupied_by_spec)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn allocation(id: &str, resource: Option<&str>) -> AllocationRecord {
        serde_json::from_value(json!({"allocation_id":id,"runner_id":"r",
            "provider_id":"provider_local","spec_id":"a","resource_id":resource,
            "create_op_id":"c","labels":[],"create_authorized":false,"start_authorized":false,"cleanup_pending":false,"session_phase":"requesting","started_at":"2026-01-01T00:00:00Z"}))
        .unwrap()
    }

    fn row(id: &str, spec: &str, state: &str, client_ref: Option<&str>) -> Value {
        json!({"resource_id":id,"spec_id":spec,"state":state,"client_ref":client_ref})
    }

    #[test]
    fn shared_pool_and_specs_have_the_same_identity_union() {
        let p = "provider_local";
        let pool = SharedPoolSnapshot {
            pool_id: "pool".into(),
            name: String::new(),
            limit: 3,
            active: 2,
            externally_active: 0,
            reserved: 1,
            spec_ids: vec!["a".into(), "b".into()],
        };
        let pools = HashMap::from([((p.into(), "pool".into()), pool)]);
        let supply = |sid: &str| SpecSupply {
            managed_runner: true,
            provider_id: p.into(),
            provider_display_name: p.into(),
            spec_id: sid.into(),
            os: "linux".into(),
            arch: "x64".into(),
            gpu: None,
            provider_enabled: true,
            spec_enabled: true,
            allocatable: true,
            supply_stage: "healthy".into(),
            capacity: 3,
            active_count: 1,
            pool_id: Some("pool".into()),
        };
        let mut a = supply("a");
        a.active_count = 2;
        let specs = HashMap::from([
            ((p.into(), "a".into()), a),
            ((p.into(), "b".into()), supply("b")),
        ]);
        let rows = vec![
            row("r1", "a", "creating", Some("intent")),
            row("r2", "b", "ready", None),
            row("r3", "a", "uncertain", None),
            row("r4", "a", "released", None),
        ];
        let resources = OccupiedResource::read(p, &rows, &specs, &pools).unwrap();
        assert_eq!(
            external_occupancy(p, &resources, &[allocation("intent", None)]).unwrap(),
            HashMap::from([("a".to_string(), 1), ("b".to_string(), 1)])
        );
        assert_eq!(
            external_occupancy(p, &resources, &[allocation("intent", Some("r1"))]).unwrap(),
            HashMap::from([("a".to_string(), 1), ("b".to_string(), 1)])
        );
        assert!(external_occupancy(p, &resources, &[allocation("intent", Some("r2"))]).is_err());
        assert!(matches!(OccupiedResource::read(p, &rows[..1], &specs, &pools), Err(SupplyError::Mixed(_))));
        let mut duplicate = rows;
        duplicate.push(row("r1", "b", "ready", None));
        assert!(matches!(OccupiedResource::read(p, &duplicate, &specs, &pools), Err(SupplyError::Invalid(_))));
    }
}
