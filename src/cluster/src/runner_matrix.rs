//! Read-only Runner matrix. Cluster owns the projection; Web only renders it.

use crate::allocation::AllocationRecord;
use crate::reconcile_service::LiveSupplySnapshot;
use crate::resource_jobs::{lifecycle_phase, ResourceRef};
use crate::service::{fail, ClusterService};
use atelier_sdk::DomainExecutionFailed;
use serde_json::{json, Value};
use std::collections::HashMap;

fn owned_job<'a>(a: &AllocationRecord, jobs: &'a [Value]) -> Option<&'a Value> {
    let resource_id = a.resource_id.as_deref()?;
    let runner_id = a.gitea_runner_id.filter(|id| *id > 0)?;
    let runner_name = a.gitea_runner_name.as_deref()?;
    jobs.iter().find(|job| {
        job["provider_id"].as_str() == Some(a.provider_id.as_str())
            && job["resource_id"].as_str() == Some(resource_id)
            && job["runner_id"].as_u64() == Some(runner_id)
            && job["runner_name"].as_str() == Some(runner_name)
            && job["job_id"].as_u64().is_some_and(|id| id > 0)
    })
}

fn project(
    allocations: &[AllocationRecord],
    supply: &LiveSupplySnapshot,
    resources: &HashMap<String, Value>,
    jobs: &[Value],
) -> Value {
    let mut runners = Vec::new();
    for a in allocations.iter().filter(|a| a.session_phase != "closed") {
        let key = (a.provider_id.clone(), a.spec_id.clone());
        let spec = supply.supply_map.get(&key);
        let resource = resources.get(&a.allocation_id).filter(|row| a.owns(row));
        if resource.is_some_and(|row| {
            row["state"] == "released" && row["runner_runtime"]["cleanup"] == "complete"
        }) {
            continue;
        }
        let job = owned_job(a, jobs).unwrap_or(&Value::Null);
        let host = resource.unwrap_or(&Value::Null);
        let state = lifecycle_phase(
            job["phase"] == "released" || host["state"] == "released",
            job["status"] == "completed" || a.session_phase == "releasing"
                || matches!(host["state"].as_str(), Some("stopping" | "releasing" | "stopped"))
                || matches!(host["runner_runtime"]["phase"].as_str(), Some("exited" | "never_started")),
            job["status"] == "in_progress",
        );
        runners.push(json!({
            "runner_id": a.runner_id,
            "provider_id": a.provider_id,
            "spec_id": a.spec_id,
            "display_name": a.gitea_runner_name.as_deref().unwrap_or(&a.allocation_id),
            "gitea_runner_name": a.gitea_runner_name,
            "active_allocation_id": a.allocation_id,
            "registration_state": if a.gitea_runner_id.is_some() { "registered" } else { "unknown" },
            "daemon_state": resource.and_then(|row| row["runner_runtime"]["phase"].as_str()).unwrap_or("unknown"),
            "matrix_state": state,
            "os": a.platform.as_ref().map(|p| &p.os).or_else(|| spec.map(|s| &s.os)),
            "arch": a.platform.as_ref().map(|p| &p.arch).or_else(|| spec.map(|s| &s.arch)),
            "pool_id": spec.and_then(|s| s.pool_id.as_ref()),
            "updated_at": a.finished_at.as_deref().unwrap_or(&a.started_at),
        }));
    }

    let order = |row: &Value| {
        ["provider_id", "spec_id", "runner_id"]
            .map(|key| row[key].as_str().unwrap_or("").to_owned())
    };
    runners.sort_by_cached_key(order);
    let mut represented = HashMap::new();
    for runner in &mut runners {
        let key = (
            runner["provider_id"].as_str().unwrap_or_default().to_owned(),
            runner["spec_id"].as_str().unwrap_or_default().to_owned(),
        );
        let index = represented.entry(key).or_insert(0usize);
        *index += 1;
        runner["index"] = json!(*index);
    }

    let mut matrix_slots = runners.clone();
    for (key, spec) in &supply.supply_map {
        let represented_count = represented.get(key).copied().unwrap_or(0);
        let pool = spec
            .pool_id
            .as_ref()
            .and_then(|pool_id| supply.shared_pools.get(&(key.0.clone(), pool_id.clone())));
        let pool_remaining = pool.map_or(usize::MAX, |pool| {
            pool.limit.saturating_sub(pool.active.saturating_add(pool.reserved))
        });
        let spec_remaining = spec.capacity.saturating_sub(spec.active_count.max(represented_count));
        // Alternatives in the same pool are visible by specification, but each
        // sees the same remaining shared headroom; tiles are not additive.
        let display_capacity = pool.map_or(spec.capacity, |pool| spec.capacity.min(pool.limit));
        for index in represented_count + 1..=display_capacity.max(1) {
            let offset = index - represented_count;
            let (state, reason) = if !spec.provider_enabled || !spec.spec_enabled {
                ("offline", None)
            } else if offset > pool_remaining {
                ("constrained", Some("共享并发已满"))
            } else if !spec.allocatable {
                ("offline", None)
            } else if offset > spec_remaining {
                ("constrained", Some("规格并发已满"))
            } else {
                ("idle", None)
            };
            matrix_slots.push(json!({
                "runner_id": format!("slot:{}", json!([key.0, key.1, index])),
                "slot_only": true,
                "index": index,
                "provider_id": key.0,
                "spec_id": key.1,
                "os": spec.os,
                "arch": spec.arch,
                "pool_id": spec.pool_id,
                "matrix_state": state,
                "constrained_reason": reason,
            }));
        }
    }
    matrix_slots.sort_by_cached_key(order);
    json!({"runners": runners, "matrix_slots": matrix_slots})
}

impl ClusterService {
    pub(crate) async fn get_runner_matrix(&self, input: Value) -> Result<Value, DomainExecutionFailed> {
        let allocations = self.load_open_allocations().await?;
        let supply = self.read_live_supply(Some(&allocations)).await.unwrap_or_else(|_| {
            let mut unknown = LiveSupplySnapshot::default();
            unknown.unavailable_providers.push("runtime".into());
            unknown
        });
        let evidence = self.read_runner_observations().await;
        let resources = &supply.matrix_resources;
        let visible = match input.get("resources") {
            Some(Value::Array(items)) if items.len() <= 50 => items.as_slice(),
            Some(_) => return Err(fail("invalid_request", "Expected no more than 50 resource references", false)),
            None => &[],
        };
        // Visible cards and the matrix share an authoritative job snapshot. Prefer
        // the visible refs, then include any additional exiting Runners.
        let mut refs = visible.to_vec();
        for a in &allocations {
            if a.resource_id.is_none() { continue; }
            let reference = json!({"provider_id": a.provider_id, "resource_id": a.resource_id,
                                   "allocation_id": a.allocation_id});
            if !refs.contains(&reference) {
                refs.push(reference);
            }
        }
        let jobs = if refs.is_empty() {
            json!({"jobs": []})
        } else {
            match serde_json::from_value::<Vec<ResourceRef>>(json!(refs)) {
                Ok(refs) => self.read_resource_jobs(refs, &evidence, &allocations, false).await
                    .unwrap_or_else(|_| json!({"jobs": [], "history_unavailable": true})),
                Err(_) => json!({"jobs": [], "history_unavailable": true}),
            }
        };
        let mut view = project(&allocations, &supply, resources,
            jobs["jobs"].as_array().map_or(&[], Vec::as_slice));
        view["unavailable_supply"] = json!(supply.unavailable_providers);
        view["resource_jobs"] = jobs["jobs"].clone();
        view["history_unavailable"] = json!(jobs["history_unavailable"] == true);
        if input["web_view"] == true {
            let active: Vec<Value> = view["runners"].as_array().into_iter().flatten().map(|r| {
                let id = &r["active_allocation_id"];
                let a = allocations.iter().find(|a| Some(a.allocation_id.as_str()) == id.as_str());
                let j = jobs["jobs"].as_array().into_iter().flatten().find(|j| j["allocation_id"] == *id);
                let mut card = j.cloned().unwrap_or_else(|| json!({}));
                card["allocation_id"] = id.clone();
                for key in ["provider_id", "spec_id", "os", "arch"] { card[key] = r[key].clone(); }
                card["runner_name"] = r["display_name"].clone();
                card["phase"] = r["matrix_state"].clone();
                card["allocation_started_at"] = json!(a.map(|a| &a.started_at));
                card
            }).collect();
            view["active_tasks"] = json!(active);
        }
        Ok(view)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::reconciler::{SharedPoolSnapshot, SpecSupply};

    #[test]
    fn allocated_lifecycle_follows_only_owned_facts_and_never_conflates_result() {
        let a: AllocationRecord = serde_json::from_value(json!({
            "allocation_id":"a","runner_id":"a","provider_id":"provider_local","spec_id":"debian-docker",
            "resource_id":"res","gitea_runner_id":7,"gitea_runner_name":"rm-a",
            "gitea_url":"https://gitea.example","labels":[],"create_op_id":"c",
            "create_authorized":true,"start_authorized":true,"cleanup_pending":false,
            "session_phase":"executing","started_at":"2026-12-08T03:00:00Z"
        })).unwrap();
        let host = json!({"resource_id":"res","spec_id":"debian-docker","client_ref":"a","runner_contract":1,
            "state":"ready","runner_runtime":{"phase":"running","operations":{"create":{"id":"c"}}}});
        let mut job = json!({"provider_id":"provider_local","resource_id":"res","runner_id":7,"runner_name":"rm-a",
            "job_id":19,"status":"in_progress"});
        let resolve = |host: Value, jobs: &[Value]| {
            project(std::slice::from_ref(&a), &LiveSupplySnapshot::default(),
                    &HashMap::from([("a".into(), host)]), jobs)["runners"][0]["matrix_state"].clone()
        };
        assert_eq!(resolve(host.clone(), &[]), "creating");
        assert_eq!(resolve(Value::Null, &[job.clone()]), "busy");
        let mut other = job.clone();
        other["runner_id"] = json!(99);
        assert_eq!(resolve(host.clone(), &[other]), "creating");
        job["status"] = json!("completed");
        job["conclusion"] = json!("failure");
        assert_eq!(resolve(host.clone(), &[job.clone()]), "releasing");
        let mut freed = host.clone();
        freed["state"] = json!("released");
        freed["runner_runtime"]["cleanup"] = json!("pending");
        assert_eq!(resolve(freed, &[job]), "released");
        let mut foreign = host;
        foreign["client_ref"] = json!("other");
        foreign["state"] = json!("released");
        assert_eq!(resolve(foreign, &[]), "creating");
    }

    #[test]
    fn allocation_platform_survives_missing_or_changed_live_supply() {
        let mut a: AllocationRecord = serde_json::from_value(json!({
            "allocation_id":"a", "runner_id":"a", "provider_id":"provider_local", "spec_id":"debian-docker",
            "platform":{"os":"linux","arch":"x64"}, "labels":[], "create_op_id":"c",
            "create_authorized":false, "start_authorized":false, "cleanup_pending":false,
            "session_phase":"requesting", "started_at":"2026-12-08T03:00:00Z"
        })).unwrap();
        let mut supply = LiveSupplySnapshot::default();
        let row = |a: &AllocationRecord, supply: &LiveSupplySnapshot| {
            project(std::slice::from_ref(a), supply, &HashMap::new(), &[])["runners"][0].clone()
        };
        assert_eq!(row(&a, &supply)["os"], "linux");
        a.session_phase = "releasing".into();
        assert_eq!(row(&a, &supply)["arch"], "x64");
        supply.supply_map.insert(("provider_local".into(), "debian-docker".into()),
            SpecSupply {
                provider_id:"provider_local".into(), provider_display_name:"Local".into(), spec_id:"debian-docker".into(),
                os:"linux".into(), arch:"arm64".into(), managed_runner:true, gpu:None,
                provider_enabled:true, spec_enabled:true, allocatable:false, supply_stage:"healthy".into(),
                capacity:4, active_count:0, pool_id:None,
            });
        assert_eq!(row(&a, &supply)["arch"], "x64");
        a.platform = None;
        assert_eq!(row(&a, &supply)["arch"], "arm64");
    }

    #[test]
    fn registered_and_provisioning_runners_and_unallocated_slots_share_one_projection() {
        let mut supply = LiveSupplySnapshot::default();
        for os in ["linux", "windows", "macos"] {
            let spec_id = format!("{os}-x64");
            supply.supply_map.insert(
                ("azure".into(), spec_id.clone()),
                SpecSupply {
                    provider_id: "azure".into(),
                    provider_display_name: "Azure".into(),
                    spec_id,
                    os: os.into(),
                    arch: "x64".into(),
                    managed_runner: true,
                    gpu: None,
                    provider_enabled: true,
                    spec_enabled: true,
                    allocatable: true,
                    supply_stage: "healthy".into(),
                    capacity: 1,
                    active_count: 0,
                    pool_id: Some("free".into()),
                },
            );
        }
        supply.shared_pools.insert(
            ("azure".into(), "free".into()),
            SharedPoolSnapshot {
                pool_id: "free".into(),
                name: "Free".into(),
                limit: 1,
                active: 0,
                externally_active: 0,
                reserved: 1,
                spec_ids: ["linux-x64", "macos-x64", "windows-x64"]
                    .map(str::to_owned)
                    .to_vec(),
            },
        );
        let mut a: AllocationRecord = serde_json::from_value(json!({
            "allocation_id":"a", "runner_id":"runner-a", "provider_id":"azure", "spec_id":"linux-x64",
            "resource_id":"res", "gitea_runner_name":"rm-a", "gitea_url":"https://gitea.example",
            "labels":[], "create_op_id":"create-a", "create_authorized":true,
            "start_authorized":true, "cleanup_pending":false, "session_phase":"executing",
            "started_at":"2026-12-08T03:00:00Z",
        })).unwrap();
        let mut resources = HashMap::from([(
            "a".into(),
            json!({
                "resource_id":"res","spec_id":"linux-x64","client_ref":"a","runner_contract":1,
                "state":"creating","runner_runtime":{"phase":"registering","operations":{"create":{"id":"create-a"}}},
            }),
        )]);
        let view = project(std::slice::from_ref(&a), &supply, &resources, &[]);
        assert_eq!(view["runners"].as_array().unwrap().len(), 1);
        assert_eq!(view["runners"][0]["matrix_state"], "creating");
        let slots = view["matrix_slots"].as_array().unwrap();
        assert_eq!(slots.len(), 3);
        assert!(slots
            .iter()
            .skip(1)
            .all(|r| r["slot_only"] == true && r["matrix_state"] == "constrained"));

        resources.get_mut("a").unwrap()["runner_runtime"]["operations"]["create"]["id"] =
            json!("other");
        assert_eq!(
            project(std::slice::from_ref(&a), &supply, &resources, &[])["runners"][0]
                ["matrix_state"],
            "creating"
        );
        a.gitea_runner_id = Some(7);
        let mut returning = resources.clone();
        let returned = returning.get_mut("a").unwrap();
        returned["runner_runtime"]["operations"]["create"]["id"] = json!("create-a");
        returned["state"] = json!("ready");
        returned["runner_runtime"]["phase"] = json!("exited");
        returned["runner_runtime"]["cleanup"] = json!("pending");
        assert_eq!(
            project(std::slice::from_ref(&a), &supply, &returning, &[])["runners"][0]
                ["matrix_state"],
            "releasing"
        );
        let returned = returning.get_mut("a").unwrap();
        returned["state"] = json!("released");
        returned["runner_runtime"]["cleanup"] = json!("complete");
        let returned_view = project(std::slice::from_ref(&a), &supply, &returning, &[]);
        assert!(returned_view["runners"].as_array().unwrap().is_empty());
        assert!(returned_view["matrix_slots"]
            .as_array()
            .unwrap()
            .iter()
            .all(|r| r["slot_only"] == true));
        supply
            .shared_pools
            .get_mut(&("azure".into(), "free".into()))
            .unwrap()
            .reserved = 0;
        a.session_phase = "closed".into();
        let view = project(&[a], &supply, &resources, &[]);
        assert!(view["runners"].as_array().unwrap().is_empty());
        assert!(view["matrix_slots"]
            .as_array()
            .unwrap()
            .iter()
            .all(|r| r["matrix_state"] == "idle"));
        // A live increase is reflected without inventing any new native Runners.
        for spec in supply.supply_map.values_mut().filter(|spec| spec.os != "macos") {
            spec.capacity = 3;
        }
        let pool = supply.shared_pools.get_mut(&("azure".into(), "free".into())).unwrap();
        pool.limit = 3;
        pool.reserved = 2;
        let view = project(&[], &supply, &resources, &[]);
        let slots = view["matrix_slots"].as_array().unwrap();
        assert_eq!(slots.len(), 7);
        assert_eq!(slots.iter().filter(|r| r["matrix_state"] == "idle").count(), 3);
        assert_eq!(slots.iter().filter(|r| r["matrix_state"] == "constrained").count(), 4);
        let linux: Vec<_> = slots.iter().filter(|r| r["os"] == "linux").collect();
        assert_eq!(linux.iter().map(|r| r["index"].as_u64().unwrap()).collect::<Vec<_>>(), [1, 2, 3]);
        let ids: std::collections::HashSet<_> = slots.iter().map(|r| r["runner_id"].as_str().unwrap()).collect();
        assert_eq!(ids.len(), 7);
        assert!(view["runners"].as_array().unwrap().is_empty());

    }
}
