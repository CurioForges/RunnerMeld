//! Read-only capacity evidence. The Provider's aggregates attest completeness;
//! matching resource identities, not aggregate arithmetic, proves the overlap.
use crate::allocation::AllocationRecord;
use serde_json::Value;
use std::collections::{HashMap, HashSet};

pub(crate) struct OccupiedResource {
    id: String,
    spec: String,
    client_ref: Option<String>,
    waiting_create_op: Option<String>,
}

impl OccupiedResource {
    pub(crate) fn matches_waiting(&self, a: &AllocationRecord) -> bool {
        a.session_phase == "executing" && a.start_authorized && a.gitea_runner_id.is_none()
            && self.waiting_create_op.as_deref() == Some(&a.create_op_id)
            && self.client_ref.as_deref() == Some(&a.allocation_id) && self.spec == a.spec_id
            && a.resource_id.as_deref() == Some(&self.id)
    }

    pub(crate) fn from_snapshot(rows: &[Value]) -> Result<Vec<Self>, String> {
        rows.iter().map(|row| Ok(Self {
            id: required_string(row, "resource_id")?.to_owned(),
            spec: required_string(row, "spec_id")?.to_owned(),
            client_ref: row["client_ref"].as_str().filter(|s| !s.is_empty()).map(str::to_owned),
            waiting_create_op: AllocationRecord::waiting_for_registration(row)
                .then(|| row["runner_runtime"]["operations"]["create"]["id"].as_str().map(str::to_owned))
                .flatten(),
        })).collect()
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
pub(crate) fn external_occupancy<'a>(
    provider: &str,
    resources: &[OccupiedResource],
    allocations: &'a [AllocationRecord],
) -> Result<(HashMap<String, usize>, HashSet<&'a str>), String> {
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
    Ok((occupied_by_spec, matched_allocations))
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
        let rows = vec![
            row("r1", "a", "creating", Some("intent")),
            row("r2", "b", "ready", None),
            row("r3", "a", "uncertain", None),
        ];
        let resources = OccupiedResource::from_snapshot(&rows).unwrap();
        let allocations = [allocation("intent", None), allocation("unsubmitted", None)];
        let (external, matched) = external_occupancy(p, &resources, &allocations).unwrap();
        assert_eq!(external, HashMap::from([("a".to_string(), 1), ("b".to_string(), 1)]));
        assert_eq!(matched, HashSet::from(["intent"]));

        let allocations = [allocation("intent", Some("r1"))];
        let (external_after_receipt, matched_after_receipt) =
            external_occupancy(p, &resources, &allocations).unwrap();
        assert_eq!(external_after_receipt, external);
        assert_eq!(matched_after_receipt, matched);
        assert!(external_occupancy(p, &resources, &[allocation("intent", Some("r2"))]).is_err());

    }
}
