//! Read-only Runner matrix. Cluster owns the projection; Web only renders it.

use crate::allocation::AllocationRecord;
use crate::reconcile_service::LiveSupplySnapshot;
use crate::reconciler::derive_runner_labels;
use crate::resource_jobs::{lifecycle_phase, ResourceRef};
use crate::service::{fail, ClusterService};
use atelier_sdk::DomainExecutionFailed;
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap, HashSet};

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
    jobs: &[Value],
) -> Value {
    let mut runners = Vec::new();
    for a in allocations.iter().filter(|a| a.session_phase != "closed") {
        let key = (a.provider_id.clone(), a.spec_id.clone());
        let spec = supply.supply_map.get(&key);
        let job = owned_job(a, jobs).unwrap_or(&Value::Null);
        let state = lifecycle_phase(
            job["phase"] == "released",
            job["status"] == "completed" || a.session_phase == "releasing",
            job["status"] == "in_progress",
        );
        runners.push(json!({
            "runner_id": a.runner_id,
            "provider_id": a.provider_id,
            "spec_id": a.spec_id,
            "display_name": a.gitea_runner_name.as_deref().unwrap_or(&a.allocation_id),
            "gitea_runner_name": a.gitea_runner_name,
            "active_allocation_id": a.allocation_id,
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

fn project_web_tasks(
    runners: &[Value],
    allocations: &[AllocationRecord],
    jobs: &[Value],
) -> (Vec<Value>, HashMap<&'static str, usize>) {
    let mut phases = HashMap::from([("creating", 0), ("busy", 0), ("releasing", 0)]);
    let mut resources = HashSet::new();
    let mut active = Vec::with_capacity(runners.len());
    for runner in runners {
        let id = &runner["active_allocation_id"];
        let allocation = allocations.iter().find(|a| Some(a.allocation_id.as_str()) == id.as_str());
        let job = jobs.iter().find(|job| job["allocation_id"] == *id);
        let mut card = job.cloned().unwrap_or_else(|| json!({}));
        card["allocation_id"] = id.clone();
        for key in ["provider_id", "spec_id", "os", "arch"] {
            card[key] = runner[key].clone();
        }
        card["runner_name"] = runner["display_name"].clone();
        card["phase"] = runner["matrix_state"].clone();
        card["allocation_started_at"] = json!(allocation.map(|a| &a.started_at));
        if let Some(count) = card["phase"].as_str().and_then(|phase| phases.get_mut(phase)) {
            // Before provisioning succeeds, the distinct allocation is the resource identity.
            let resource = allocation.and_then(|a| a.resource_id.as_deref().map(|id| (a.provider_id.as_str(), id)));
            if resource.is_none_or(|key| resources.insert(key)) {
                *count += 1;
            }
        }
        active.push(card);
    }
    (active, phases)
}

fn project_web_runner_labels(supply: &LiveSupplySnapshot, allocations: &[AllocationRecord]) -> Vec<Value> {
    let mut labels = BTreeMap::new();
    for (key, spec) in &supply.supply_map {
        if spec.managed_runner {
            labels.insert(key.clone(), Some(derive_runner_labels(
                &spec.provider_id, &spec.os, &spec.arch, spec.gpu.as_deref(),
            )));
        }
    }
    for allocation in allocations.iter().filter(|a| {
        a.session_phase != "closed" && a.resource_id.is_some() && !a.labels.is_empty()
    }) {
        let key = (allocation.provider_id.clone(), allocation.spec_id.clone());
        if supply.supply_map.contains_key(&key) { continue; }
        // Active resources are the fallback when the current spec is absent.
        // Conflicting allocations do not establish a single set of spec labels.
        labels.entry(key).and_modify(|existing| {
            if existing.as_ref().is_some_and(|old| old != &allocation.labels) {
                *existing = None;
            }
        }).or_insert_with(|| Some(allocation.labels.clone()));
    }
    labels.into_iter().filter_map(|((provider_id, spec_id), labels)| {
        labels.map(|labels| json!({"provider_id":provider_id,"spec_id":spec_id,"labels":labels}))
    }).collect()
}

impl ClusterService {
    pub(crate) async fn get_runner_matrix(&self, input: Value) -> Result<Value, DomainExecutionFailed> {
        let allocations = self.load_open_allocations().await?;
        let supply = self.read_live_supply(false).await.unwrap_or_else(|_| {
            let mut unknown = LiveSupplySnapshot::default();
            unknown.unavailable_providers.push("runtime".into());
            unknown
        });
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
                Ok(refs) => self.read_resource_jobs(refs, &Value::Null, &allocations, false).await
                    .unwrap_or_else(|_| json!({"jobs": [], "history_unavailable": true})),
                Err(_) => json!({"jobs": [], "history_unavailable": true}),
            }
        };
        let job_rows: &[Value] = jobs["jobs"].as_array().map_or(&[], Vec::as_slice);
        let mut view = project(&allocations, &supply, job_rows);
        view["unavailable_supply"] = json!(supply.unavailable_providers);
        view["resource_jobs"] = jobs["jobs"].clone();
        view["history_unavailable"] = json!(jobs["history_unavailable"] == true);
        if input["web_view"] == true {
            let runners: &[Value] = view["runners"].as_array().map_or(&[], Vec::as_slice);
            let (active, phases) = project_web_tasks(runners, &allocations, job_rows);
            view["active_tasks"] = json!(active);
            view["active_task_counts"] = json!(phases);
            view["runner_spec_labels"] = json!(project_web_runner_labels(&supply, &allocations));
        }
        Ok(view)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::reconciler::{SharedPoolSnapshot, SpecSupply};

    #[test]
    fn web_labels_prefer_current_registration_labels_and_use_only_known_resource_fallbacks() {
        let mut supply = LiveSupplySnapshot::default();
        for (provider, id, arch, gpu, managed_runner) in [
            ("provider_local", "standard", "arm64", Some("adapter"), true),
            ("provider_cloud", "standard", "x64", None, true),
            ("provider_cloud", "unmanaged", "x64", None, false),
        ] {
            supply.supply_map.insert((provider.into(), id.into()), SpecSupply {
                provider_id:provider.into(), provider_display_name:provider.into(), spec_id:id.into(),
                os:"linux".into(), arch:arch.into(), managed_runner, gpu:gpu.map(str::to_owned),
                provider_enabled:true, spec_enabled:true, allocatable:true, supply_stage:"healthy".into(),
                capacity:1, active_count:0, pool_id:None,
            });
        }
        let allocation = |id: &str, provider: &str, spec_id: &str, resource: Option<&str>, labels: &[&str], phase: &str| {
            serde_json::from_value::<AllocationRecord>(json!({
                "allocation_id":id,"runner_id":id,"provider_id":provider,"spec_id":spec_id,"resource_id":resource,
                "labels":labels,"create_op_id":"c","create_authorized":true,"start_authorized":true, "start_outcome":"pending",
                "cleanup_pending":false,"session_phase":phase,"started_at":"2026-12-08T03:00:00Z"
            })).unwrap()
        };
        let allocations = [
            allocation("a", "provider_local", "standard", Some("ra"), &["linux", "linux-x64", "local"], "executing"),
            allocation("b", "provider_cloud", "unmanaged", Some("rb"), &["obsolete"], "executing"),
            allocation("c", "provider_cloud", "retired", Some("rc"), &["macos", "macos-arm64"], "releasing"),
            allocation("d", "provider_cloud", "planned", None, &["windows"], "requesting"),
            allocation("e", "provider_cloud", "closed", Some("re"), &["linux"], "closed"),
            allocation("f", "provider_cloud", "mixed", Some("rf"), &["linux"], "executing"),
            allocation("g", "provider_cloud", "mixed", Some("rg"), &["windows"], "releasing"),
            allocation("h", "provider_cloud", "missing", Some("rh"), &[], "executing"),
        ];
        assert_eq!(project_web_runner_labels(&supply, &allocations), vec![
            json!({"provider_id":"provider_cloud","spec_id":"retired","labels":["macos","macos-arm64"]}),
            json!({"provider_id":"provider_cloud","spec_id":"standard","labels":["linux","linux-x64"]}),
            json!({"provider_id":"provider_local","spec_id":"standard","labels":["linux","linux-arm64","gpu","local"]}),
        ]);
    }

    #[test]
    fn web_metrics_count_live_resources_and_keep_unbound_creations() {
        let allocation = |id: &str, resource: Option<&str>, phase: &str| -> AllocationRecord {
            serde_json::from_value(json!({
                "allocation_id":id,"runner_id":id,"provider_id":"provider_local","spec_id":"debian-docker",
                "resource_id":resource,"gitea_runner_id":7,"gitea_runner_name":id,
                "labels":[],"create_op_id":"c","create_authorized":true,"start_authorized":true, "start_outcome":"pending",
                "cleanup_pending":false,"session_phase":phase,"started_at":"2026-12-08T03:00:00Z"
            })).unwrap()
        };
        let allocations = [allocation("a", None, "requesting"), allocation("b", Some("shared"), "requesting"),
            allocation("c", Some("shared"), "requesting"), allocation("d", Some("busy"), "executing"),
            allocation("e", Some("reclaim"), "releasing"), allocation("f", Some("closed"), "closed")];
        let jobs = [json!({"allocation_id":"d","provider_id":"provider_local","resource_id":"busy","runner_id":7,
            "runner_name":"d","job_id":19,"status":"in_progress"})];
        let matrix = project(&allocations, &LiveSupplySnapshot::default(), &jobs);
        let (tasks, counts) = project_web_tasks(matrix["runners"].as_array().unwrap(), &allocations, &jobs);
        assert_eq!(tasks.len(), 5);
        assert_eq!(counts, HashMap::from([("creating", 2), ("busy", 1), ("releasing", 1)]));
    }

    #[test]
    fn allocated_lifecycle_follows_only_owned_facts_and_never_conflates_result() {
        let mut a: AllocationRecord = serde_json::from_value(json!({
            "allocation_id":"a","runner_id":"a","provider_id":"provider_local","spec_id":"debian-docker",
            "resource_id":"res","gitea_runner_id":7,"gitea_runner_name":"rm-a",
            "gitea_url":"https://gitea.example","labels":[],"create_op_id":"c",
            "create_authorized":true,"start_authorized":true, "start_outcome":"pending","cleanup_pending":false,
            "session_phase":"executing","started_at":"2026-12-08T03:00:00Z"
        })).unwrap();
        let mut job = json!({"provider_id":"provider_local","resource_id":"res","runner_id":7,"runner_name":"rm-a",
            "job_id":19,"status":"in_progress"});
        let phase = |a: &AllocationRecord, jobs: &[Value]| {
            project(std::slice::from_ref(a), &LiveSupplySnapshot::default(), jobs)
                ["runners"][0]["matrix_state"].clone()
        };
        assert_eq!(phase(&a, &[]), "creating");
        assert_eq!(phase(&a, &[job.clone()]), "busy");
        let mut foreign = job.clone();
        foreign["runner_id"] = json!(99);
        assert_eq!(phase(&a, &[foreign]), "creating");

        a.session_phase = "releasing".into();
        assert_eq!(phase(&a, &[]), "releasing");
        assert_eq!(phase(&a, &[job.clone()]), "releasing");
        job["status"] = json!("completed");
        job["conclusion"] = json!("failure");
        assert_eq!(phase(&a, &[job.clone()]), "releasing");
        job["phase"] = json!("released");
        assert_eq!(phase(&a, &[job]), "released");
    }

    #[test]
    fn allocation_platform_survives_missing_or_changed_live_supply() {
        let mut a: AllocationRecord = serde_json::from_value(json!({
            "allocation_id":"a", "runner_id":"a", "provider_id":"provider_local", "spec_id":"debian-docker",
            "platform":{"os":"linux","arch":"x64"}, "labels":[], "create_op_id":"c",
            "create_authorized":false, "start_authorized":false, "start_outcome":"pending", "cleanup_pending":false,
            "session_phase":"requesting", "started_at":"2026-12-08T03:00:00Z"
        })).unwrap();
        let mut supply = LiveSupplySnapshot::default();
        let row = |a: &AllocationRecord, supply: &LiveSupplySnapshot| {
            project(std::slice::from_ref(a), supply, &[])["runners"][0].clone()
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
            "start_authorized":true, "start_outcome":"pending", "cleanup_pending":false, "session_phase":"executing",
            "started_at":"2026-12-08T03:00:00Z",
        })).unwrap();
        let view = project(std::slice::from_ref(&a), &supply, &[]);
        assert_eq!(view["runners"].as_array().unwrap().len(), 1);
        assert_eq!(view["runners"][0]["matrix_state"], "creating");
        let slots = view["matrix_slots"].as_array().unwrap();
        assert_eq!(slots.len(), 3);
        assert!(slots
            .iter()
            .skip(1)
            .all(|r| r["slot_only"] == true && r["matrix_state"] == "constrained"));

        supply
            .shared_pools
            .get_mut(&("azure".into(), "free".into()))
            .unwrap()
            .reserved = 0;
        a.session_phase = "closed".into();
        let view = project(&[a], &supply, &[]);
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
        let view = project(&[], &supply, &[]);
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
