//! Cloud ephemeral runner demand polling, Gitea assignment observation,
//! startup recovery, retired runner cleanup, and cloud job dispatch.
//!
//! Reads and writes authoritative `store_cluster` records directly with zero resident
//! in-memory business replicas.

use crate::allocation::{
    create_failure_cooldown, ephemeral_runner_already_retired, is_uncertain_create_error,
    runner_confirms_job_still_busy, AllocationRecord,
};
use crate::gitea_client::{
    build_ephemeral_bootstrap_script, delete_gitea_runner, list_gitea_actions_jobs,
    list_gitea_runners, pause_gitea_runner, GiteaActionJob,
};
use crate::reconciler::RunnerRecord;
use crate::service::{extract_rows_strict, now_iso, ClusterService};
use chrono::Utc;
use serde_json::{json, Value};
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::Duration,
};
use uuid::Uuid;

impl ClusterService {
    /// Record Gitea's assignment for one-shot runners before using it for recovery or release.
    pub async fn observe_gitea_assignments(&self, jobs: &[GiteaActionJob]) -> bool {
        let names: HashMap<_, _> = jobs
            .iter()
            .filter_map(|job| Some((job.runner_name.as_deref()?, job.id)))
            .collect();
        if names.is_empty() {
            return true;
        }
        let _guard = self.state_lock.lock().await;
        let Ok(open_allocs) = self.load_allocations_by_phases(&["requesting", "waiting_capacity", "executing"]).await
        else {
            return false;
        };
        let Ok(runners) = self.load_all_runners().await else {
            return false;
        };
        for mut alloc in open_allocs {
            if alloc.gitea_job_id.is_none() || alloc.assigned_gitea_job_id.is_some() {
                continue;
            }
            let Some(name) = alloc.registered_runner_name(runners.get(&alloc.runner_id)) else {
                continue;
            };
            let Some(&job_id) = names.get(name.as_str()) else {
                continue;
            };
            alloc.assigned_gitea_job_id = Some(job_id);
            if !self.persist_allocation(&alloc).await {
                return false;
            }
        }
        true
    }

    /// Recover explicit releases at startup, then recover cloud runners from Gitea's assignments.
    pub async fn recover_inflight_cloud_allocations(&self, running_job_ids: Option<&HashSet<u64>>) {
        let Ok(open_allocs) = self.load_open_allocations().await else {
            return;
        };
        let unclosed: Vec<AllocationRecord> = open_allocs
            .into_iter()
            .filter(|a| {
                if a.session_phase == "uncertain" {
                    return false;
                }
                let releasing = a.session_phase == "releasing";
                let needs_job_snapshot = !releasing && a.gitea_job_id.is_some();
                (releasing || a.provider_id != "provider_local")
                    && a.session_phase != "closed"
                    && needs_job_snapshot == running_job_ids.is_some()
            })
            .collect();

        for alloc in unclosed {
            let job_live = running_job_ids.is_some_and(|ids| alloc.finished_assignment(ids).is_none());
            let recovered_resource = if alloc.resource_id.is_none() {
                match self.find_created_resource(&alloc).await {
                    Ok(resource) => resource,
                    Err(_) => continue,
                }
            } else {
                None
            };
            let recovered_id = recovered_resource
                .as_ref()
                .and_then(|resource| resource.get("resource_id"))
                .and_then(Value::as_str);
            let res_state = if job_live {
                match alloc.resource_id.as_deref() {
                    Some(rid) => self.read_provider_resource_state(&alloc.provider_id, rid).await,
                    None => recovered_resource
                        .as_ref()
                        .and_then(|resource| resource.get("state"))
                        .and_then(Value::as_str)
                        .map(str::to_string),
                }
            } else {
                None
            };
            if job_live {
                if let Some(resource_id) = recovered_id {
                    if !self
                        .bind_created_resource(&alloc.allocation_id, resource_id, Some("executing"))
                        .await
                    {
                        continue;
                    }
                }
            }
            if matches!(res_state.as_deref(), Some("creating") | Some("ready")) {
                let _guard = self.state_lock.lock().await;
                if let Ok(Some(mut rec)) = self.load_runner(&alloc.runner_id).await {
                    rec.active_allocation_id = Some(alloc.allocation_id.clone());
                    rec.daemon_state = "online_busy".to_string();
                    rec.matrix_state = "busy".to_string();
                    rec.updated_at = now_iso();
                    let _ = self.persist_runner_checked(&rec).await;
                }
                continue;
            }
            if job_live
                && (alloc.resource_id.is_some() || recovered_id.is_some())
                && matches!(res_state.as_deref(), None | Some("uncertain"))
            {
                continue;
            }
            let pending_release = {
                let _guard = self.state_lock.lock().await;
                if let Ok(Some(mut runner)) = self.load_runner(&alloc.runner_id).await {
                    self.detach_runner_allocation(&mut runner, &alloc.allocation_id).await;
                }
                match self.load_allocation(&alloc.allocation_id).await {
                    Ok(Some(mut current)) => self.prepare_allocation_release(&mut current, recovered_id).await,
                    _ => None,
                }
            };
            if let Some(pending_release) = pending_release {
                self.release_allocation_resource(pending_release).await;
            }
        }
    }

    pub async fn cleanup_retired_cloud_runners(&self) -> Result<(), String> {
        let cfg = self.load_config().await.map_err(|e| e.0.to_string())?;
        let (url, token) = (cfg.gitea_url, cfg.admin_api_token);
        if token.trim().is_empty() || url.trim().is_empty() {
            return Ok(());
        }
        let mut retired = Vec::new();
        for runner in list_gitea_runners(&url, &token).await? {
            if runner.status != "offline" || runner.busy {
                continue;
            }
            let Some((_, suffix)) = runner.name.rsplit_once("-alloc-") else {
                continue;
            };
            let result = self
                .sdk
                .storage_query(json!({
                    "record_id": format!("alloc:alloc-{suffix}"),
                    "category": "allocation",
                    "limit": 1,
                }))
                .await
                .map_err(|error| error.to_string())?;
            let rows = extract_rows_strict(&result, &format!("retired_alloc(alloc-{suffix})"), false)?;
            let Some(row) = rows.into_iter().next() else {
                continue;
            };
            let allocation: AllocationRecord =
                serde_json::from_value(row).map_err(|error| error.to_string())?;
            if !allocation.owns_retired_runner(&runner) {
                continue;
            }
            let Some(resource) = allocation.resource_id.as_deref() else {
                continue;
            };
            if self
                .read_provider_resource_state(&allocation.provider_id, resource)
                .await
                .as_deref()
                == Some("released")
            {
                retired.push((runner, allocation));
            }
        }
        if retired.is_empty() {
            return Ok(());
        }
        let jobs = list_gitea_actions_jobs(&url, &token, Some("in_progress")).await?;
        if jobs.iter().any(|job| job.runner_name.is_none()) {
            return Err("在途 Gitea 作业缺少 runner 身份，跳过启动清理".into());
        }
        for (runner, allocation) in retired {
            if jobs.iter().any(|job| {
                job.runner_name.as_deref() == Some(runner.name.as_str())
                    || Some(job.id) == allocation.gitea_job_id
                    || Some(job.id) == allocation.assigned_gitea_job_id
            }) {
                continue;
            }
            match delete_gitea_runner(&url, &token, runner.id).await {
                Ok(()) => {
                    let _ = self
                        .sdk
                        .log(
                            "INFO",
                            &format!("已清理临时 Gitea runner #{} ({})", runner.id, runner.name),
                            json!({}),
                        )
                        .await;
                }
                Err(error) => {
                    let _ = self
                        .sdk
                        .log(
                            "WARN",
                            &format!("清理临时 Gitea runner #{} 失败: {error}", runner.id),
                            json!({}),
                        )
                        .await;
                }
            }
        }
        Ok(())
    }

    async fn release_idle_cloud_runners(
        &self,
        gitea_url: &str,
        admin_token: &str,
        candidates: Vec<(AllocationRecord, String, bool)>,
    ) {
        let runners = match list_gitea_runners(gitea_url, admin_token).await {
            Ok(runners) => runners,
            Err(error) => {
                let _ = self.sdk.log("WARN", &error, json!({})).await;
                return;
            }
        };
        let runners_by_name: HashMap<_, _> =
            runners.iter().map(|runner| (runner.name.as_str(), runner)).collect();
        let mut idle = Vec::new();
        for (allocation, name, timed_out) in candidates {
            if let Some(runner) = runners_by_name.get(name.as_str()) {
                if runner.busy {
                    continue;
                }
                if let Err(error) = pause_gitea_runner(gitea_url, admin_token, runner).await {
                    let _ = self.sdk.log("WARN", &error, json!({})).await;
                    continue;
                }
            }
            idle.push((allocation, name, timed_out));
        }
        if idle.is_empty() {
            return;
        }

        let jobs = match list_gitea_actions_jobs(gitea_url, admin_token, Some("in_progress")).await {
            Ok(jobs) => jobs,
            Err(error) => {
                let _ = self.sdk.log("WARN", &error, json!({})).await;
                return;
            }
        };
        if !self.observe_gitea_assignments(&jobs).await {
            return;
        }
        let Some(running): Option<HashSet<_>> = jobs.iter().map(|job| job.runner_name.as_deref()).collect() else {
            return;
        };
        for (allocation, name, timed_out) in idle {
            if running.contains(name.as_str()) {
                continue;
            }
            let job_id = allocation.gitea_job_id.expect("cloud demand job");
            let reason = if timed_out {
                self.runtime.lock().await.failed_job_cooldowns.insert(
                    (job_id, allocation.provider_id.clone()),
                    tokio::time::Instant::now() + Duration::from_secs(600),
                );
                format!("cloud runner received no Gitea assignment for demand #{job_id} within 20m")
            } else {
                format!("Gitea demand #{job_id} is gone and the cloud runner has no assignment")
            };
            self.handle_task_finished(&allocation.runner_id, Some(&allocation.allocation_id), &reason)
                .await;
        }
    }

    pub async fn poll_gitea_cloud_demand(self: &Arc<Self>, recover_jobs: &mut bool) {
        let Ok(cfg) = self.load_config().await else {
            return;
        };
        let (gitea_url, admin_tok, reg_tok, native_mode) = (
            cfg.gitea_url,
            cfg.admin_api_token,
            cfg.default_registration_token,
            cfg.runner_mode == "native",
        );
        let can_dispatch = native_mode && !reg_tok.trim().is_empty();
        if admin_tok.trim().is_empty() || (!can_dispatch && !*recover_jobs) {
            return;
        }

        let Ok(queued_jobs) = list_gitea_actions_jobs(&gitea_url, &admin_tok, Some("queued")).await else {
            return;
        };
        let Ok(in_progress_jobs) = list_gitea_actions_jobs(&gitea_url, &admin_tok, Some("in_progress")).await else {
            return;
        };
        if !self.observe_gitea_assignments(&in_progress_jobs).await {
            return;
        }
        let running_job_ids: HashSet<_> = in_progress_jobs.iter().map(|job| job.id).collect();

        if *recover_jobs {
            self.recover_inflight_cloud_allocations(Some(&running_job_ids)).await;
            *recover_jobs = false;
            self.request_reconcile();
        }
        if !can_dispatch {
            return;
        }

        let Ok(all_runners) = self.load_all_runners().await else {
            return;
        };
        let Ok(open_allocs_vec) = self.load_open_allocations().await else {
            return;
        };
        let open_allocs: HashMap<String, AllocationRecord> = open_allocs_vec
            .into_iter()
            .map(|a| (a.allocation_id.clone(), a))
            .collect();

        let mut active_cloud_runners = Vec::new();
        for r in all_runners.values() {
            if r.provider_id == "provider_local" {
                continue;
            }
            let Some(ref alloc_id) = r.active_allocation_id else {
                continue;
            };
            let Some(alloc) = open_allocs.get(alloc_id) else {
                continue;
            };
            if alloc.gitea_job_id.is_some() {
                active_cloud_runners.push((alloc.clone(), alloc.registered_runner_name(Some(r)), r.labels.clone()));
            }
        }

        let now_utc = Utc::now();
        let mut finished_candidates: Vec<(AllocationRecord, Option<String>, u64)> = Vec::new();
        let mut unobserved_active: Vec<(AllocationRecord, String)> = Vec::new();
        let mut idle_candidates = Vec::new();
        for (alloc, registered_name, labels) in active_cloud_runners {
            let rid = &alloc.runner_id;
            let pid = &alloc.provider_id;
            if let Some(job_id) = alloc.finished_assignment(&running_job_ids) {
                finished_candidates.push((alloc, registered_name, job_id));
                continue;
            }
            if alloc.assigned_gitea_job_id.is_none() && alloc.session_phase == "executing" {
                let jid = alloc.gitea_job_id.expect("cloud demand job");
                let mut failover_reason: Option<String> = None;
                if let Some(ref res_id) = alloc.resource_id {
                    if let Some(res_state) = self.read_provider_resource_state(pid, res_id).await {
                        if matches!(res_state.as_str(), "failed" | "released") {
                            failover_reason = Some(format!(
                                "cloud resource {res_id} ended with '{res_state}' before an assignment was observed"
                            ));
                        }
                    }
                }
                if let Some(reason) = failover_reason {
                    self.runtime.lock().await.failed_job_cooldowns.insert(
                        (jid, pid.clone()),
                        tokio::time::Instant::now() + Duration::from_secs(600),
                    );
                    let _ = self
                        .sdk
                        .log("WARN", &format!("[{rid}] {reason}; releasing for failover"), json!({}))
                        .await;
                    self.handle_task_finished(rid, Some(&alloc.allocation_id), &reason).await;
                } else if let Some(name) = registered_name {
                    let timed_out = chrono::DateTime::parse_from_rfc3339(&alloc.started_at)
                        .is_ok_and(|started| (now_utc - started.with_timezone(&Utc)).num_seconds() > 1200);
                    let demand_exists = queued_jobs
                        .iter()
                        .any(|job| job.id == jid || job.matches_runner(&labels));
                    if timed_out || !demand_exists {
                        idle_candidates.push((alloc, name, timed_out));
                    } else {
                        unobserved_active.push((alloc, name));
                    }
                }
            }
        }

        if !finished_candidates.is_empty() || !unobserved_active.is_empty() {
            match list_gitea_runners(&gitea_url, &admin_tok).await {
                Ok(runners) => {
                    let runners_by_name: HashMap<_, _> =
                        runners.iter().map(|runner| (runner.name.as_str(), runner)).collect();
                    for (alloc, registered_name, job_id) in finished_candidates {
                        if runner_confirms_job_still_busy(registered_name.as_deref(), &runners_by_name) {
                            let _ = self
                                .sdk
                                .log(
                                    "WARN",
                                    &format!(
                                        "[{}] Gitea job #{job_id} absent from paginated in_progress list, but runner {:?} is still busy; skipping release",
                                        alloc.runner_id, registered_name
                                    ),
                                    json!({}),
                                )
                                .await;
                            continue;
                        }
                        self.handle_task_finished(
                            &alloc.runner_id,
                            Some(&alloc.allocation_id),
                            &format!("gitea job #{job_id} completed"),
                        )
                        .await;
                    }
                    for (alloc, name) in unobserved_active {
                        if ephemeral_runner_already_retired(&name, &runners_by_name) {
                            idle_candidates.push((alloc, name, false));
                        }
                    }
                }
                Err(error) => {
                    let _ = self
                        .sdk
                        .log(
                            "WARN",
                            &format!("Could not verify Gitea runner busy states before release: {error}"),
                            json!({}),
                        )
                        .await;
                }
            }
        }

        if !idle_candidates.is_empty() {
            self.release_idle_cloud_runners(&gitea_url, &admin_tok, idle_candidates)
                .await;
        }

        if queued_jobs.is_empty() {
            return;
        }
        let waiting_jobs = queued_jobs;

        // Zero secondary scheduling: no cross-provider priority queue.
        // Cluster only enforces per-runner concurrency/supply admission (`matrix_state == "idle"`).
        let mut to_dispatch: Vec<(String, GiteaActionJob)> = Vec::new();
        {
            let mut rt = self.runtime.lock().await;
            let now_inst = tokio::time::Instant::now();
            rt.failed_job_cooldowns.retain(|_, exp| *exp > now_inst);

            let active_job_ids: HashSet<u64> = open_allocs
                .values()
                .filter(|a| !matches!(a.session_phase.as_str(), "releasing" | "uncertain" | "closed"))
                .filter_map(|a| a.assigned_gitea_job_id.or(a.gitea_job_id))
                .collect();
            let mut claimed_runners: HashSet<String> = HashSet::new();

            for job in waiting_jobs {
                if active_job_ids.contains(&job.id) {
                    continue;
                }
                let mut candidates: Vec<&RunnerRecord> = all_runners
                    .values()
                    .filter(|r| {
                        r.provider_id != "provider_local"
                            && r.matrix_state == "idle"
                            && r.active_allocation_id.is_none()
                            && !claimed_runners.contains(&r.runner_id)
                            && !rt
                                .failed_job_cooldowns
                                .contains_key(&(job.id, r.provider_id.clone()))
                            && job.matches_runner(&r.labels)
                    })
                    .collect();
                candidates.sort_by(|a, b| a.index.cmp(&b.index).then_with(|| a.runner_id.cmp(&b.runner_id)));
                if let Some(chosen) = candidates.first() {
                    claimed_runners.insert(chosen.runner_id.clone());
                    to_dispatch.push((chosen.runner_id.clone(), job));
                }
            }
        }

        for (rid, job) in to_dispatch {
            let s = self.clone();
            tokio::spawn(async move {
                s.dispatch_cloud_job(&rid, job).await;
            });
        }
    }

    async fn dispatch_cloud_job(&self, runner_id: &str, job: GiteaActionJob) {
        let (alloc, provider_id, spec_id, os, arch, labels, gitea_url, reg_tok, gitea_name, acquire_timeout) = {
            let _guard = self.state_lock.lock().await;
            let Ok(cfg) = self.load_config().await else {
                return;
            };
            let Ok(Some(mut rec)) = self.load_runner(runner_id).await else {
                return;
            };
            if rec.active_allocation_id.is_some() || rec.matrix_state != "idle" {
                return;
            }
            if let Ok(open_allocs) = self.load_open_allocations().await {
                if open_allocs.iter().any(|a| {
                    a.runner_id == runner_id
                        && !matches!(a.session_phase.as_str(), "releasing" | "uncertain" | "unresolved_uncertain" | "closed")
                }) {
                    return;
                }
            } else {
                return;
            }
            let alloc_id = format!("alloc-{}", &Uuid::new_v4().to_string()[..8]);
            let create_op_id = format!("op-cr-{alloc_id}");
            let gname = format!("{}-j{}-{alloc_id}", rec.gitea_runner_name, job.id);
            let mut alloc = AllocationRecord {
                allocation_id: alloc_id.clone(),
                runner_id: runner_id.to_string(),
                provider_id: rec.provider_id.clone(),
                spec_id: rec.spec_id.clone(),
                resource_id: None,
                gitea_job_id: Some(job.id),
                gitea_runner_name: Some(gname.clone()),
                assigned_gitea_job_id: None,
                create_op_id,
                release_op_id: None,
                session_phase: "requesting".to_string(),
                started_at: now_iso(),
                finished_at: None,
            };
            let pid = rec.provider_id.clone();
            let sid = rec.spec_id.clone();
            let os = rec.os.clone();
            let arch = rec.arch.clone();
            let labels = rec.labels.clone();
            let acq_timeout = rec.acquire_timeout_seconds.max(60);

            if !self.persist_allocation(&alloc).await {
                let _ = self
                    .sdk
                    .log(
                        "ERROR",
                        &format!(
                            "[{runner_id}] Aborting cloud create_resource for job #{}: failed to persist allocation {alloc_id}",
                            job.id
                        ),
                        json!({}),
                    )
                    .await;
                return;
            }
            rec.daemon_state = "online_busy".to_string();
            rec.matrix_state = "busy".to_string();
            rec.constrained_reason = None;
            rec.active_allocation_id = Some(alloc_id.clone());
            rec.updated_at = now_iso();
            if !self.persist_runner_checked(&rec).await {
                alloc.session_phase = "closed".to_string();
                alloc.finished_at = Some(now_iso());
                let _ = self.persist_allocation(&alloc).await;
                let _ = self
                    .sdk
                    .log(
                        "ERROR",
                        &format!(
                            "[{runner_id}] Aborting cloud create_resource for job #{}: failed to bind runner to allocation {alloc_id}",
                            job.id
                        ),
                        json!({}),
                    )
                    .await;
                return;
            }
            (
                alloc,
                pid,
                sid,
                os,
                arch,
                labels,
                cfg.gitea_url,
                cfg.default_registration_token,
                gname,
                acq_timeout,
            )
        };

        let _ = self
            .sdk
            .log(
                "INFO",
                &format!(
                    "[{runner_id}] Waiting Gitea job #{} ({}) matched; provisioning ephemeral cloud runner on {provider_id}/{spec_id}",
                    job.id, job.name
                ),
                json!({}),
            )
            .await;
        self.notify_changed("runner", Some(&format!("runner:{runner_id}"))).await;
        self.request_reconcile();

        let startup_script = build_ephemeral_bootstrap_script(&os, &arch);
        let startup_env = json!({
            "RM_ENDPOINT": gitea_url,
            "RM_TOKEN": reg_tok,
            "RM_LABELS": labels.join(","),
            "RM_INSTANCE_NAME": gitea_name,
        });

        let deadline = tokio::time::Instant::now() + Duration::from_secs(acquire_timeout);
        let (resource_id, cooldown, create_uncertain) = loop {
            if let Ok(Some(a)) = self.load_allocation(&alloc.allocation_id).await {
                if matches!(a.session_phase.as_str(), "releasing" | "uncertain" | "closed") {
                    return;
                }
            }
            let create_res = self
                .sdk
                .request(
                    &format!("{provider_id}.create_resource"),
                    "CreateResource",
                    json!({}),
                    json!({
                        "operation_id": alloc.create_op_id,
                        "client_ref": alloc.allocation_id,
                        "spec_id": spec_id,
                        "startup_script": startup_script,
                        "startup_env": startup_env,
                    }),
                    Some(Duration::from_secs(20)),
                )
                .await;
            match create_res {
                Ok(resp) => {
                    let resource_id = resp
                        .data
                        .get("resource_id")
                        .and_then(Value::as_str)
                        .map(ToString::to_string);
                    break (resource_id, Duration::from_secs(600), false);
                }
                Err(e) => {
                    let err_text = e.to_string();
                    if err_text.contains("capacity_unavailable") && tokio::time::Instant::now() < deadline {
                        {
                            let _guard = self.state_lock.lock().await;
                            if let Ok(Some(mut a)) = self.load_allocation(&alloc.allocation_id).await {
                                if matches!(a.session_phase.as_str(), "releasing" | "uncertain" | "closed") {
                                    return;
                                }
                                a.session_phase = "waiting_capacity".to_string();
                                let _ = self.persist_allocation(&a).await;
                            }
                        }
                        tokio::time::sleep(Duration::from_secs(2)).await;
                        continue;
                    }
                    let cooldown = create_failure_cooldown(&e);
                    let uncertain = is_uncertain_create_error(&e);
                    let _ = self
                        .sdk
                        .log(
                            "WARN",
                            &format!(
                                "[{runner_id}] cloud create_resource failed for job #{}: {err_text}; provider cooldown {}s (uncertain={uncertain})",
                                job.id,
                                cooldown.as_secs()
                            ),
                            json!({}),
                        )
                        .await;
                    break (None, cooldown, uncertain);
                }
            }
        };

        let Some(res_id) = resource_id else {
            self.runtime.lock().await.failed_job_cooldowns.insert(
                (job.id, provider_id.clone()),
                tokio::time::Instant::now() + cooldown,
            );
            if create_uncertain {
                self.handle_uncertain_create_failure(
                    runner_id,
                    &alloc.allocation_id,
                    "cloud create_resource timed out or returned uncertain error",
                )
                .await;
            } else {
                self.handle_task_finished(runner_id, Some(&alloc.allocation_id), "cloud create_resource failed")
                    .await;
            }
            return;
        };

        if self
            .bind_created_resource(&alloc.allocation_id, &res_id, Some("executing"))
            .await
        {
            self.notify_changed("allocation", Some(&format!("alloc:{}", alloc.allocation_id)))
                .await;
        }
    }
}
