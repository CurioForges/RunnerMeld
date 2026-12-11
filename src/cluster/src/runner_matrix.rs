//! Read-only Runner matrix. Cluster owns the projection; Web only renders it.

use crate::allocation::AllocationRecord;
use crate::reconcile_service::LiveSupplySnapshot;
use crate::resource_jobs::ResourceRef;
use crate::service::{fail, ClusterService};
use atelier_sdk::DomainExecutionFailed;
use serde_json::{json, Value};
use std::collections::HashMap;

fn runner_state(a: &AllocationRecord, resource: Option<&Value>, evidence: &Value) -> &'static str {
    let row = resource.unwrap_or(&Value::Null);
    let lifecycle = row["state"].as_str();
    let daemon = row["runner_runtime"]["phase"].as_str();
    let observed = &evidence["runners"][&a.allocation_id];
    let gitea_state = if a.gitea_runner_id.is_some_and(|id| id > 0)
        && evidence["gitea_url"].as_str().is_some()
        && evidence["gitea_url"].as_str() == a.gitea_url.as_deref()
        && observed["runner_id"].as_u64() == a.gitea_runner_id
        && observed["runner_name"].as_str().is_some()
        && observed["runner_name"].as_str() == a.gitea_runner_name.as_deref()
    {
        match observed["state"].as_str() {
            Some("busy") => "busy",
            Some("idle") => "idle",
            Some("offline") => "offline",
            _ => "unknown",
        }
    } else {
        "unknown"
    };

    // Runner exit and cloud release are separate facts. Keep this allocation
    // visible as recycling while its resource is still being returned.
    if matches!(lifecycle, Some("stopping" | "releasing" | "stopped"))
        || matches!(daemon, Some("exited" | "never_started"))
        || (a.session_phase == "releasing" && gitea_state != "busy")
    {
        return "releasing";
    }
    if matches!(lifecycle, Some("creating" | "starting"))
        || matches!(daemon, Some("reserved" | "registering"))
            && !matches!(lifecycle, Some("released" | "stopped" | "failed"))
        || (resource.is_none()
            && a.session_phase == "requesting"
            && a.resource_id.is_none()
            && a.gitea_runner_id.is_none())
        || (lifecycle == Some("ready") && daemon == Some("start_authorized")
            && a.start_authorized && gitea_state == "unknown")
        // An owned, running host can become ready before Cluster commits the
        // one-shot identity. That is still startup, not missing runtime evidence.
        || (lifecycle == Some("ready") && daemon == Some("running")
            && row["lifecycle_mode"] == "ephemeral"
            && a.session_phase == "executing" && a.start_authorized
            && a.resource_id.is_some() && a.gitea_runner_id.is_none())
    {
        return "creating";
    }
    if lifecycle == Some("failed") {
        return "offline";
    }
    gitea_state
}

fn awaits_recycle_confirmation(a: &AllocationRecord, row: &Value, evidence: &Value) -> bool {
    a.session_phase == "executing"
        && a.start_authorized
        && a.gitea_runner_id.is_some_and(|id| id > 0)
        && row["lifecycle_mode"] == "ephemeral"
        && row["state"] == "ready"
        && a.owns(row)
        && matches!(runner_state(a, Some(row), evidence), "unknown" | "offline" | "idle" | "creating")
}

fn has_job(a: &AllocationRecord, jobs: &[Value], status: &str) -> bool {
    jobs.iter().any(|job| {
        job["provider_id"].as_str() == Some(a.provider_id.as_str())
            && job["resource_id"].as_str() == a.resource_id.as_deref()
            && job["runner_id"].as_u64() == a.gitea_runner_id
            && job["runner_name"].as_str() == a.gitea_runner_name.as_deref()
            && job["job_id"].as_u64().is_some_and(|id| id > 0)
            && job["status"] == status
    })
}

fn project(
    allocations: &[AllocationRecord],
    supply: &LiveSupplySnapshot,
    resources: &HashMap<String, Value>,
    evidence: &Value,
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
        // This is presentation evidence only; it does not initiate or expedite
        // teardown. Explicit evidence of a running task still wins.
        let observed_state = runner_state(a, resource, evidence);
        let state = if resource.is_some_and(|row| awaits_recycle_confirmation(a, row, evidence)) {
            if has_job(a, jobs, "completed") {
                "releasing"
            } else if matches!(observed_state, "unknown" | "idle" | "creating") && has_job(a, jobs, "in_progress") {
                "busy"
            } else {
                observed_state
            }
        } else {
            observed_state
        };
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
            "constrained_reason": (state == "unknown").then_some("尚未确认 Gitea 运行器状态"),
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
            if refs.len() >= 50 {
                break;
            }
            if input["web_view"] != true && !resources.get(&a.allocation_id)
                .is_some_and(|row| awaits_recycle_confirmation(a, row, &evidence)) {
                continue;
            }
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
        let mut view = project(&allocations, &supply, resources, &evidence,
            jobs["jobs"].as_array().map_or(&[], Vec::as_slice));
        view["unavailable_supply"] = json!(supply.unavailable_providers);
        view["resource_jobs"] = jobs["jobs"].clone();
        view["history_unavailable"] = json!(jobs["history_unavailable"] == true);
        if input["web_view"] == true {
            let active: Vec<Value> = view["runners"].as_array().into_iter().flatten().map(|r| {
                let id = &r["active_allocation_id"];
                let a = allocations.iter().find(|a| Some(a.allocation_id.as_str()) == id.as_str());
                let j = jobs["jobs"].as_array().into_iter().flatten().find(|j| {
                    j["allocation_id"] == *id || a.is_some_and(|a|
                        j["provider_id"] == a.provider_id && j["resource_id"].as_str() == a.resource_id.as_deref())
                });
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
    fn confirmed_finished_ephemeral_job_bridges_the_display_gap_only_for_its_own_resource() {
        let a: AllocationRecord = serde_json::from_value(json!({
            "allocation_id":"a", "runner_id":"runner-a", "provider_id":"azure", "spec_id":"linux-x64",
            "resource_id":"res", "gitea_runner_id":7, "gitea_runner_name":"rm-a",
            "gitea_url":"https://gitea.example", "labels":[], "create_op_id":"create-a",
            "create_authorized":true, "start_authorized":true, "cleanup_pending":false,
            "session_phase":"executing", "started_at":"2026-12-08T03:00:00Z",
        })).unwrap();
        let resource = json!({
            "resource_id":"res","spec_id":"linux-x64","client_ref":"a","runner_contract":1,
            "state":"ready","lifecycle_mode":"ephemeral",
            "runner_runtime":{"phase":"running","operations":{"create":{"id":"create-a"}}},
        });
        let job = json!({"provider_id":"azure","resource_id":"res","runner_id":7,"runner_name":"rm-a",
                         "job_id":511,"status":"completed","duration_ms":13000});
        let supply = LiveSupplySnapshot::default();
        let state = |row: Value, evidence: Value, jobs: &[Value]| {
            let rows = HashMap::from([("a".into(), row)]);
            project(std::slice::from_ref(&a), &supply, &rows, &evidence, jobs)
                ["runners"][0]["matrix_state"].as_str().unwrap().to_owned()
        };
        assert_eq!(state(resource.clone(), Value::Null, &[]), "unknown");
        let mut starting = resource.clone();
        starting["runner_runtime"]["phase"] = json!("start_authorized");
        assert_eq!(state(starting.clone(), Value::Null, &[]), "creating");
        assert_eq!(state(resource.clone(), Value::Null, std::slice::from_ref(&job)), "releasing");
        let mut incomplete = job.clone();
        incomplete["duration_ms"] = Value::Null;
        assert_eq!(state(resource.clone(), Value::Null, &[incomplete]), "releasing");
        let mut started = job.clone();
        started["status"] = json!("in_progress");
        started["duration_ms"] = Value::Null;
        assert_eq!(state(starting, Value::Null, std::slice::from_ref(&started)), "busy");
        assert_eq!(state(resource.clone(), Value::Null, &[started]), "busy");
        let mut other = job.clone();
        other["resource_id"] = json!("another");
        assert_eq!(state(resource.clone(), Value::Null, &[other]), "unknown");
        let mut wrong_owner = resource.clone();
        wrong_owner["runner_runtime"]["operations"]["create"]["id"] = json!("another");
        assert_eq!(state(wrong_owner, Value::Null, std::slice::from_ref(&job)), "unknown");
        let mut not_ephemeral = resource.clone();
        not_ephemeral["lifecycle_mode"] = json!("persistent");
        assert_eq!(state(not_ephemeral, Value::Null, std::slice::from_ref(&job)), "unknown");
        let busy = json!({"gitea_url":"https://gitea.example","runners":{
            "a":{"runner_id":7,"runner_name":"rm-a","state":"busy"}
        }});
        assert_eq!(state(resource, busy, &[job]), "busy");
    }

    #[test]
    fn running_owned_one_shot_is_still_starting_until_identity_is_bound() {
        let mut a: AllocationRecord = serde_json::from_value(json!({
            "allocation_id":"a", "runner_id":"a", "provider_id":"provider_local", "spec_id":"debian-docker",
            "resource_id":"res", "gitea_url":"https://gitea.example","gitea_runner_name":"rm-a",
            "labels":[], "create_op_id":"c", "create_authorized":true,
            "start_authorized":true, "cleanup_pending":false, "session_phase":"executing",
            "started_at":"2026-12-08T03:00:00Z"
        })).unwrap();
        let row = json!({"resource_id":"res","spec_id":"debian-docker","client_ref":"a","runner_contract":1,
            "state":"ready","lifecycle_mode":"ephemeral",
            "runner_runtime":{"phase":"running","operations":{"create":{"id":"c"}}}});
        let resolve = |a: &AllocationRecord, row: Value, evidence: &Value| {
            project(std::slice::from_ref(a), &LiveSupplySnapshot::default(),
                    &HashMap::from([("a".into(), row)]), evidence, &[])
                ["runners"][0]["matrix_state"].clone()
        };
        assert_eq!(resolve(&a, row.clone(), &Value::Null), "creating");
        let mut foreign = row.clone();
        foreign["client_ref"] = json!("different");
        assert_eq!(resolve(&a, foreign, &Value::Null), "unknown");
        let mut stopped = row.clone();
        stopped["runner_runtime"]["phase"] = json!("exited");
        assert_eq!(resolve(&a, stopped, &Value::Null), "releasing");
        a.session_phase = "uncertain".into();
        assert_eq!(resolve(&a, row.clone(), &Value::Null), "unknown");
        a.session_phase = "executing".into();
        a.gitea_runner_id = Some(7);
        assert_eq!(resolve(&a, row.clone(), &Value::Null), "unknown");
        let busy = json!({"gitea_url":"https://gitea.example","runners":{
            "a":{"runner_id":7,"runner_name":"rm-a","state":"busy"}
        }});
        assert_eq!(resolve(&a, row, &busy), "busy");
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
            project(std::slice::from_ref(a), supply, &HashMap::new(), &Value::Null, &[])["runners"][0].clone()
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
        // Reserved capacity is already a known local phase, even before
        // the create call is authorized. It is not an assertion of Gitea state.
        let mut reserved = a.clone();
        reserved.session_phase = "requesting".into();
        reserved.resource_id = None;
        reserved.gitea_runner_name = None;
        reserved.create_authorized = false;
        reserved.start_authorized = false;
        assert_eq!(runner_state(&reserved, None, &Value::Null), "creating");
        reserved.session_phase = "uncertain".into();
        assert_eq!(runner_state(&reserved, None, &Value::Null), "unknown");
        assert_eq!(runner_state(&a, Some(&json!({
            "state":"ready","runner_runtime":{"phase":"start_authorized"}
        })), &Value::Null), "creating");
        assert_eq!(runner_state(&a, Some(&json!({
            "state":"ready","runner_runtime":{"phase":"registration_unknown"}
        })), &Value::Null), "unknown");
        let mut resources = HashMap::from([(
            "a".into(),
            json!({
                "resource_id":"res","spec_id":"linux-x64","client_ref":"a","runner_contract":1,
                "state":"creating","runner_runtime":{"phase":"registering","operations":{"create":{"id":"create-a"}}},
            }),
        )]);
        let view = project(std::slice::from_ref(&a), &supply, &resources, &Value::Null, &[]);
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
            project(std::slice::from_ref(&a), &supply, &resources, &Value::Null, &[])["runners"][0]
                ["matrix_state"],
            "unknown"
        );
        a.gitea_runner_id = Some(7);
        let mut evidence = json!({"gitea_url":"https://gitea.example","runners":{"a":{"runner_id":7,"runner_name":"rm-a","state":"busy"}}});
        assert_eq!(
            project(std::slice::from_ref(&a), &supply, &resources, &evidence, &[])["runners"][0]
                ["matrix_state"],
            "busy"
        );
        let mut returning = resources.clone();
        let returned = returning.get_mut("a").unwrap();
        returned["runner_runtime"]["operations"]["create"]["id"] = json!("create-a");
        returned["state"] = json!("ready");
        returned["runner_runtime"]["phase"] = json!("exited");
        returned["runner_runtime"]["cleanup"] = json!("pending");
        assert_eq!(
            project(std::slice::from_ref(&a), &supply, &returning, &evidence, &[])["runners"][0]
                ["matrix_state"],
            "releasing"
        );
        let returned = returning.get_mut("a").unwrap();
        returned["state"] = json!("released");
        returned["runner_runtime"]["cleanup"] = json!("complete");
        let returned_view = project(std::slice::from_ref(&a), &supply, &returning, &evidence, &[]);
        assert!(returned_view["runners"].as_array().unwrap().is_empty());
        assert!(returned_view["matrix_slots"]
            .as_array()
            .unwrap()
            .iter()
            .all(|r| r["slot_only"] == true));
        evidence["runners"]["a"]["runner_name"] = json!("another");
        assert_eq!(
            project(std::slice::from_ref(&a), &supply, &resources, &evidence, &[])["runners"][0]
                ["matrix_state"],
            "unknown"
        );
        supply
            .shared_pools
            .get_mut(&("azure".into(), "free".into()))
            .unwrap()
            .reserved = 0;
        a.session_phase = "closed".into();
        let view = project(&[a], &supply, &resources, &evidence, &[]);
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
        let view = project(&[], &supply, &resources, &evidence, &[]);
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
