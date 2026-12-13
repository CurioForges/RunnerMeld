//! Durable queued supply requests. Gitea's actual Runner assignments are observed elsewhere.
use crate::allocation::{AllocationPlatform, AllocationRecord, StartOutcome};
use crate::gitea_client::{get_gitea_action_job, list_gitea_actions_jobs, normalize_gitea_url};
use crate::reconcile_service::LiveSupplySnapshot;
use crate::reconciler::{derive_runner_labels, ClusterConfig, SpecSupply};
use crate::service::{fail, now_iso, parse_rows_strict, ClusterService};
use atelier_sdk::DomainExecutionFailed;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{cmp::Reverse, collections::HashSet};
use uuid::Uuid;

const CATEGORY: &str = "supply_request";
const CANCELLATION: &str = "supply_cancellation";

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Status {
    Waiting,
    Allocating,
    Recovering,
    Completed,
    Cancelled,
}

impl Status {
    fn terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Cancelled)
    }
}

#[derive(Serialize, Deserialize)]
struct SupplyRequest {
    request_id: String,
    gitea_url: String,
    job_id: u64,
    run_attempt: Option<u64>,
    repository: [String; 2],
    labels: Vec<String>,
    status: Status,
    cancel_requested: bool,
    // The allocation ledger owns Provider, spec, resource and operation identities.
    allocation_id: String,
    created_at: String,
    updated_at: String,
}

fn allocation_id() -> String {
    format!("alloc-{}", Uuid::new_v4())
}

fn request_id(instance: &str, job: u64) -> String {
    format!(
        "supply:{}",
        hex::encode(Sha256::digest(format!("{instance}\n{job}")))
    )
}

pub(crate) fn job_labels(job: &Value) -> Option<Vec<String>> {
    let labels = job
        .as_array()?
        .iter()
        .map(|label| {
            let label = label.as_str()?.trim();
            (!label.is_empty()).then(|| label.to_ascii_lowercase())
        })
        .collect::<Option<Vec<_>>>()?;
    (!labels.is_empty()).then_some(labels)
}

fn repository_from_url(instance: &str, raw: &str, api: bool) -> Option<[String; 2]> {
    let base = url::Url::parse(instance).ok()?;
    let parsed = url::Url::parse(raw).ok()?;
    if base.origin() != parsed.origin() {
        return None;
    }
    let path = parsed
        .path()
        .strip_prefix(base.path().trim_end_matches('/'))?;
    let path = if api {
        path.strip_prefix("/api/v1/repos/")?
    } else {
        path.strip_prefix('/')?
    };
    let mut parts = path.split('/');
    let owner = parts.next().filter(|s| !s.is_empty())?;
    let repo = parts.next().filter(|s| !s.is_empty())?;
    if api {
        if parts.next() != Some("actions") || parts.next() != Some("jobs") {
            return None;
        }
    } else if parts.next().is_some() {
        return None;
    }
    Some([owner.into(), repo.into()])
}

fn is_cancelled(job: &Value) -> bool {
    job["status"] == "completed" && job["conclusion"] == "cancelled"
}

impl SupplyRequest {
    fn new(
        instance: String,
        job_id: u64,
        run_attempt: Option<u64>,
        repository: [String; 2],
        labels: Vec<String>,
        cancelled: bool,
    ) -> Self {
        let now = now_iso();
        Self {
            request_id: request_id(&instance, job_id),
            gitea_url: instance,
            job_id,
            run_attempt,
            repository,
            labels,
            status: if cancelled {
                Status::Cancelled
            } else {
                Status::Waiting
            },
            cancel_requested: cancelled,
            allocation_id: allocation_id(),
            created_at: now.clone(),
            updated_at: now,
        }
    }

    fn reservation(&self, spec: &SpecSupply) -> AllocationRecord {
        let id = &self.allocation_id;
        AllocationRecord {
            allocation_id: id.clone(),
            runner_id: id.clone(),
            provider_id: spec.provider_id.clone(),
            spec_id: spec.spec_id.clone(),
            resource_id: None,
            platform: Some(AllocationPlatform {
                os: spec.os.clone(),
                arch: spec.arch.clone(),
            }),
            gitea_runner_name: Some(format!("rm-{id}")),
            gitea_url: Some(self.gitea_url.clone()),
            gitea_runner_id: None,
            labels: derive_runner_labels(
                &spec.provider_id,
                &spec.os,
                &spec.arch,
                spec.gpu.as_deref(),
            ),
            create_op_id: format!("op-cr-{id}"),
            create_authorized: false,
            start_authorized: false,
            start_outcome: StartOutcome::Pending,
            release_op_id: None,
            stop_mode: None,
            cleanup_pending: false,
            session_phase: "requesting".into(),
            started_at: now_iso(),
            finished_at: None,
        }
    }
}

pub(crate) fn matches_labels(spec: &[String], job: &[String]) -> bool {
    !job.is_empty()
        && job
            .iter()
            .all(|need| spec.iter().any(|has| has.eq_ignore_ascii_case(need)))
}

#[derive(Clone)]
pub(crate) struct QuotaSupplyInfo {
    pub authoritative: bool,
    pub limit: f64,
    pub remaining: f64,
    pub hard_limit_remaining: f64,
    pub days_until_reset: Option<f64>,
}

pub(crate) fn quota_priority(provider: &str, quota: Option<&QuotaSupplyInfo>) -> i64 {
    if provider == "provider_local" {
        return 200;
    }
    let Some(q) = quota else {
        return 500;
    };
    let Some(days) = q.days_until_reset else {
        return 500;
    };
    if !q.authoritative || q.limit <= 0.0 {
        return 500;
    }
    let hard = q.hard_limit_remaining.max(0.0);
    let ratio = ((q.remaining - hard).max(0.0) / (q.limit - hard).max(1e-6)).clamp(0.0, 1.0);
    let urgency = (30.0 / days.max(1.0)).clamp(0.25, 4.0);
    1000 + ((ratio * urgency / 4.0) * 3000.0).round() as i64
}

impl LiveSupplySnapshot {
    fn candidate(
        &self,
        labels: &[String],
        cooled: &HashSet<(String, String)>,
    ) -> Option<SpecSupply> {
        self.supply_map
            .iter()
            .filter(|(key, spec)| {
                spec.provider_enabled
                    && spec.spec_enabled
                    && spec.managed_runner
                    && spec.allocatable
                    && spec.active_count < spec.capacity
                    && !cooled.contains(*key)
                    && spec.pool_id.as_ref().is_none_or(|id| {
                        self.shared_pools
                            .get(&(key.0.clone(), id.clone()))
                            .is_some_and(|pool| {
                                pool.active.saturating_add(pool.reserved) < pool.limit
                            })
                    })
                    && matches_labels(
                        &derive_runner_labels(
                            &spec.provider_id,
                            &spec.os,
                            &spec.arch,
                            spec.gpu.as_deref(),
                        ),
                        labels,
                    )
            })
            .min_by_key(|(key, _)| {
                (
                    Reverse(quota_priority(&key.0, self.spec_quotas.get(*key))),
                    *key,
                )
            })
            .map(|(_, spec)| spec.clone())
    }

    fn account_reservation(&mut self, a: &AllocationRecord) {
        if let Some(spec) = self
            .supply_map
            .get_mut(&(a.provider_id.clone(), a.spec_id.clone()))
        {
            spec.active_count = spec.active_count.saturating_add(1);
            if let Some(pool) = spec.pool_id.as_ref().and_then(|id| {
                self.shared_pools
                    .get_mut(&(a.provider_id.clone(), id.clone()))
            }) {
                pool.reserved = pool.reserved.saturating_add(1);
            }
        }
    }
}

async fn verify_supply_token(
    cfg: &ClusterConfig,
    verified: &mut bool,
) -> Result<(), DomainExecutionFailed> {
    if !*verified {
        if !cfg.allow_instance_token_lookup || cfg.default_registration_token.trim().is_empty() {
            return Err(fail(
                "instance_registration_not_authorized",
                "Instance Runner registration is unavailable",
                false,
            ));
        }
        crate::gitea_client::verify_instance_registration_token(
            &cfg.gitea_url,
            &cfg.admin_api_token,
            &cfg.default_registration_token,
        )
        .await
        .map_err(|err| fail("gitea_registration_unverified", err, true))?;
        *verified = true;
    }
    Ok(())
}

impl ClusterService {
    async fn load_supply_request(
        &self,
        id: &str,
    ) -> Result<Option<SupplyRequest>, DomainExecutionFailed> {
        let rows = self
            .sdk
            .storage_query(json!({"record_id":id,"limit":1}))
            .await
            .map_err(|err| fail("storage_error", err.to_string(), true))?;
        Ok(parse_rows_strict::<SupplyRequest>(&rows, CATEGORY, false)
            .map_err(|err| fail("storage_error", err, true))?
            .pop())
    }

    async fn save_supply_request(
        &self,
        request: &SupplyRequest,
        upsert: bool,
    ) -> Result<(), DomainExecutionFailed> {
        let category = if request.labels.is_empty() {
            CANCELLATION
        } else {
            CATEGORY
        };
        let mut payload = json!(request);
        payload["pending"] = json!(!request.status.terminal());
        payload["inflight"] = json!(matches!(request.status, Status::Allocating | Status::Recovering));
        self.sdk
            .storage_insert(&request.request_id, category, payload, upsert)
            .await
            .map_err(|err| fail("storage_error", err.to_string(), true))?;
        Ok(())
    }

    // All producers, including backfill, use one point-key insertion. Terminal
    // records remain directly addressable, independent of dashboard retention.
    async fn enqueue_supply_request(
        &self,
        cfg: &ClusterConfig,
        mut request: SupplyRequest,
    ) -> Result<bool, DomainExecutionFailed> {
        let _guard = self.state_lock.lock().await;
        let current = self.load_config().await?;
        if normalize_gitea_url(&current.gitea_url) != request.gitea_url
            || current.webhook_secret != cfg.webhook_secret
        {
            return Err(fail(
                "conflict",
                "Gitea configuration changed during ingress",
                true,
            ));
        }
        if let Some(saved) = self.load_supply_request(&request.request_id).await? {
            if request.cancel_requested && !saved.status.terminal() && !saved.cancel_requested {
                request = saved;
                request.cancel_requested = true;
                request.updated_at = now_iso();
                self.save_supply_request(&request, true).await?;
                return Ok(true);
            }
            return Ok(false);
        }
        self.save_supply_request(&request, false).await?;
        Ok(!request.status.terminal())
    }

    pub(crate) async fn enqueue_job_event(
        &self,
        cfg: &ClusterConfig,
        payload: &Value,
    ) -> Result<(), DomainExecutionFailed> {
        let job = &payload["workflow_job"];
        let cancelled = payload["action"] == "completed" && is_cancelled(job);
        let queued = payload["action"] == "queued" && job["status"] == "queued";
        if !queued && !cancelled {
            return Ok(());
        }
        let invalid = || {
            fail(
                "invalid_request",
                "Gitea job event lacks a verified instance, job ID or labels",
                false,
            )
        };
        let instance = normalize_gitea_url(&cfg.gitea_url);
        let id = job["id"]
            .as_u64()
            .filter(|id| *id > 0)
            .ok_or_else(invalid)?;
        let repository = payload["repository"]["html_url"]
            .as_str()
            .and_then(|url| repository_from_url(&instance, url, false))
            .ok_or_else(invalid)?;
        let labels = if queued {
            job_labels(&job["labels"]).ok_or_else(invalid)?
        } else {
            Vec::new()
        };
        let request = SupplyRequest::new(
            instance,
            id,
            job["run_attempt"].as_u64(),
            repository,
            labels,
            cancelled,
        );
        if self.enqueue_supply_request(cfg, request).await? {
            self.request_reconcile();
        }
        Ok(())
    }

    pub(crate) async fn backfill_supply_requests(
        &self,
        cfg: &ClusterConfig,
    ) -> Result<(), DomainExecutionFailed> {
        let instance = normalize_gitea_url(&cfg.gitea_url);
        let jobs = list_gitea_actions_jobs(&instance, &cfg.admin_api_token, Some("queued"))
            .await
            .map_err(|err| fail("gitea_backfill_failed", err, true))?;
        let mut invalid = 0;
        for job in jobs {
            let repo = job
                .api_url
                .as_deref()
                .and_then(|url| repository_from_url(&instance, url, true));
            if let Some(repo) =
                repo.filter(|_| job.id > 0 && job.status == "queued" && !job.labels.is_empty())
            {
                let request = SupplyRequest::new(
                    instance.clone(),
                    job.id,
                    job.run_attempt,
                    repo,
                    job.labels,
                    false,
                );
                self.enqueue_supply_request(cfg, request).await?;
            } else {
                invalid += 1;
            }
        }
        if invalid > 0 {
            return Err(fail(
                "gitea_backfill_incomplete",
                format!("{invalid} queued entries lack a verified identity or labels"),
                false,
            ));
        }
        Ok(())
    }

    async fn set_supply_status(
        &self,
        request: &mut SupplyRequest,
        state: Status,
        new_allocation: bool,
    ) -> Result<(), DomainExecutionFailed> {
        let _guard = self.state_lock.lock().await;
        self.write_supply_status(request, state, new_allocation)
            .await
    }

    // Caller holds state_lock so ingress cannot lose an explicit cancellation.
    async fn write_supply_status(
        &self,
        request: &mut SupplyRequest,
        state: Status,
        new_allocation: bool,
    ) -> Result<(), DomainExecutionFailed> {
        let latest = self
            .load_supply_request(&request.request_id)
            .await?
            .ok_or_else(|| fail("storage_error", "Missing durable supply request", true))?;
        request.cancel_requested |= latest.cancel_requested;
        request.status = if state == Status::Waiting && request.cancel_requested {
            Status::Cancelled
        } else {
            state
        };
        if new_allocation && request.status == Status::Waiting {
            request.allocation_id = allocation_id();
        }
        if (
            request.status,
            request.cancel_requested,
            &request.allocation_id,
        ) == (
            latest.status,
            latest.cancel_requested,
            &latest.allocation_id,
        ) {
            return Ok(());
        }
        request.updated_at = now_iso();
        self.save_supply_request(request, true).await
    }

    async fn source_cancelled(
        &self,
        request: &SupplyRequest,
        cfg: &ClusterConfig,
    ) -> Result<bool, DomainExecutionFailed> {
        if request.cancel_requested {
            return Ok(true);
        }
        let [owner, repo] = &request.repository;
        let job = get_gitea_action_job(
            &request.gitea_url,
            &cfg.admin_api_token,
            owner,
            repo,
            request.job_id,
        )
        .await
        .map_err(|err| fail("gitea_job_unverified", err, true))?;
        if job["id"].as_u64() != Some(request.job_id) {
            return Err(fail(
                "gitea_job_unverified",
                "Gitea point lookup returned a different job",
                true,
            ));
        }
        Ok(is_cancelled(&job))
    }

    pub(crate) async fn advance_supply_requests(
        &self,
        cfg: &ClusterConfig,
        supply: &mut LiveSupplySnapshot,
        select_waiting: bool,
    ) -> Result<Vec<String>, DomainExecutionFailed> {
        let instance = normalize_gitea_url(&cfg.gitea_url);
        // One immutable creation order across all eligible states. Moving
        // between waiting and recovery cannot move a row across this cursor.
        let flag = if select_waiting { "pending" } else { "inflight" };
        let filter = json!({flag:true, "gitea_url":instance});
        let mut cursor = Value::Null;
        let mut problems = Vec::new();
        let mut omitted = 0;
        let mut token_verified = false;
        loop {
            let page = self.supply_page(&filter, &cursor).await?;
            for mut request in parse_rows_strict::<SupplyRequest>(&page, CATEGORY, false)
                .map_err(|err| fail("storage_error", err, true))?
            {
                let outcome = self.advance_supply_request(&mut request, cfg, supply, &mut token_verified).await;
                let reason = match outcome {
                    Ok(None) => continue,
                    Ok(Some(reason)) => reason.to_owned(),
                    Err(err) => err.0["error"]["code"].as_str().unwrap_or("supply_request_pending").to_owned(),
                };
                if problems.len() < 32 {
                    problems.push(format!("{reason}:{}", request.job_id));
                } else {
                    omitted += 1;
                }
            }
            cursor = crate::service::storage_page_cursor(&page)?;
            if cursor.is_null() { break; }
        }
        if omitted > 0 { problems.push(format!("additional_pending_requests:{omitted}")); }
        Ok(problems)
    }

    async fn supply_page(&self, filter: &Value, cursor: &Value) -> Result<Value, DomainExecutionFailed> {
        self.sdk.storage_query(json!({
            "category":CATEGORY, "filter":filter, "page":true, "cursor":cursor, "limit":128,
            "order_by":{"column":"created_at","direction":"asc"},
        })).await.map_err(|err| fail("storage_error", err.to_string(), true))
    }

    /// Runtime v4 did not materialize the eligibility fields for indexed
    /// native cursor reads. The worker starts only after this migration.
    pub(crate) async fn migrate_supply_paging(&self) -> Result<(), DomainExecutionFailed> {
        for status in ["waiting", "allocating", "recovering"] {
            let filter = json!({"status":status});
            let mut cursor = Value::Null;
            loop {
                let page = self.supply_page(&filter, &cursor).await?;
                for request in parse_rows_strict::<SupplyRequest>(&page, CATEGORY, false)
                    .map_err(|err| fail("storage_error", err, true))?
                {
                    self.save_supply_request(&request, true).await?;
                }
                cursor = crate::service::storage_page_cursor(&page)?;
                if cursor.is_null() { break; }
            }
        }
        Ok(())
    }

    async fn return_to_waiting(&self, request: &mut SupplyRequest) -> Result<(), DomainExecutionFailed> {
        self.set_supply_status(request, Status::Waiting, true).await?;
        if request.status == Status::Waiting {
            self.request_reconcile();
        }
        Ok(())
    }

    async fn advance_supply_request(
        &self,
        request: &mut SupplyRequest,
        cfg: &ClusterConfig,
        supply: &mut LiveSupplySnapshot,
        token_verified: &mut bool,
    ) -> Result<Option<&'static str>, DomainExecutionFailed> {
        let storage = || {
            fail(
                "storage_error",
                "Could not persist allocation transition",
                true,
            )
        };
        let mut a = match self.load_allocation(&request.allocation_id).await? {
            Some(a) => a,
            None => {
                if request.cancel_requested {
                    self.set_supply_status(request, Status::Cancelled, false)
                        .await?;
                    return Ok(None);
                }
                let cooled = {
                    let mut rt = self.runtime.lock().await;
                    rt.spec_failure_cooldowns
                        .retain(|_, until| *until > tokio::time::Instant::now());
                    rt.spec_failure_cooldowns.keys().cloned().collect()
                };
                let Some(spec) = supply.candidate(&request.labels, &cooled) else {
                    return Ok(Some("waiting_for_supply"));
                };
                verify_supply_token(cfg, token_verified).await?;
                if self.source_cancelled(request, cfg).await? {
                    self.set_supply_status(request, Status::Cancelled, false)
                        .await?;
                    return Ok(None);
                }
                let _guard = self.state_lock.lock().await;
                if self.load_config().await? != *cfg {
                    return Ok(Some("gitea_configuration_changed"));
                }
                self.write_supply_status(request, Status::Allocating, false)
                    .await?;
                if request.cancel_requested {
                    self.write_supply_status(request, Status::Cancelled, false)
                        .await?;
                    return Ok(None);
                }
                let mut a = request.reservation(&spec);
                // The operation identity and authorization commit before Provider I/O.
                a.create_authorized = true;
                if !self.persist_allocation(&a).await {
                    return Err(storage());
                }
                drop(_guard);
                let outcome = self.create_capacity_resource(&mut a).await?;
                if outcome {
                    supply.account_reservation(&a);
                }
                a
            }
        };

        if a.start_outcome == StartOutcome::Confirmed {
            self.set_supply_status(request, Status::Completed, false)
                .await?;
            return Ok(None);
        }
        if a.session_phase == "closed" {
            if !a.start_authorized || a.start_outcome == StartOutcome::Rejected {
                self.return_to_waiting(request).await?;
                return Ok(None);
            }
            // A terminal host without affirmative launch/absence evidence may
            // have supplied a Runner before a receipt was lost.
            self.set_supply_status(request, Status::Recovering, false)
                .await?;
            return Ok(Some("launch_outcome_unknown"));
        }
        if a.session_phase == "releasing" {
            return Ok(Some("allocation_release_pending"));
        }

        if a.resource_id.is_none() {
            // Recover by the original Provider and client_ref before replaying.
            let fact = self
                .find_created_resource(&a)
                .await
                .map_err(|err| fail("create_outcome_unknown", err, true))?;
            if let Some(row) = fact {
                if !a.owns(&row) {
                    return Ok(Some("create_outcome_unknown"));
                }
                a.resource_id = row["resource_id"].as_str().map(str::to_owned);
                if !self.persist_allocation(&a).await {
                    return Err(storage());
                }
            } else if request.status != Status::Recovering {
                self.set_supply_status(request, Status::Recovering, false)
                    .await?;
                return Ok(Some("create_outcome_unknown"));
            } else if self.source_cancelled(request, cfg).await? {
                // A late reservation can still be found and released by the
                // original identity. Cancellation prevents another submission.
                request.cancel_requested = true;
                self.set_supply_status(request, Status::Recovering, false)
                    .await?;
                return Ok(Some("create_outcome_unknown"));
            } else {
                self.create_capacity_resource(&mut a).await?;
                if a.session_phase == "closed" {
                    self.return_to_waiting(request).await?;
                    return Ok(None);
                }
                if a.resource_id.is_none() {
                    return Ok(Some("create_outcome_unknown"));
                }
            }
        }

        if !a.start_authorized {
            let cancelled = self.source_cancelled(request, cfg).await?;
            if !cancelled {
                verify_supply_token(cfg, token_verified).await?;
            }
            let _guard = self.state_lock.lock().await;
            if self.load_config().await? != *cfg {
                return Ok(Some("gitea_configuration_changed"));
            }
            self.write_supply_status(request, Status::Allocating, false)
                .await?;
            if cancelled || request.cancel_requested {
                request.cancel_requested = true;
                a.plan_release(None);
                if !self.persist_allocation(&a).await {
                    return Err(storage());
                }
                self.write_supply_status(request, Status::Cancelled, false)
                    .await?;
                return Ok(None);
            }
            a.start_authorized = true;
            a.session_phase = "executing".into();
            if !self.persist_allocation(&a).await {
                return Err(storage());
            }
            drop(_guard);
            self.start_capacity_resource(&mut a, cfg, true).await?;
        } else {
            let fact = self
                .find_created_resource(&a)
                .await
                .map_err(|err| fail("start_outcome_unknown", err, true))?;
            if let Some(row) = fact.filter(|row| a.owns(row)) {
                let before = (a.gitea_runner_id, a.start_outcome);
                let matches_start = a.project_start(&row);
                if matches_start
                    && (a.session_phase == "releasing"
                        || before != (a.gitea_runner_id, a.start_outcome))
                    && !self.persist_allocation(&a).await
                {
                    return Err(storage());
                }
                let rt = &row["runner_runtime"];
                let unpublished = rt["phase"] == "reserved" && rt["operations"]["start"].is_null();
                let unacknowledged = matches_start
                    && rt["phase"] == "registering"
                    && rt["registration_accepted"] != true;
                if unpublished || unacknowledged {
                    verify_supply_token(cfg, token_verified).await?;
                    // The common start handler decides if the original
                    // registration can resume. It never allocates a new host.
                    self.start_capacity_resource(&mut a, cfg, false).await?;
                }
            }
        }
        if a.start_outcome == StartOutcome::Confirmed {
            self.set_supply_status(request, Status::Completed, false)
                .await?;
            Ok(None)
        } else {
            self.set_supply_status(request, Status::Recovering, false)
                .await?;
            Ok(Some("runner_start_pending"))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::reconciler::SharedPoolSnapshot;

    fn spec(
        supply: &mut LiveSupplySnapshot,
        provider: &str,
        id: &str,
        arch: &str,
        gpu: Option<&str>,
        pool: Option<&str>,
    ) {
        supply.supply_map.insert(
            (provider.into(), id.into()),
            SpecSupply {
                provider_id: provider.into(),
                spec_id: id.into(),
                provider_display_name: provider.into(),
                os: "linux".into(),
                arch: arch.into(),
                managed_runner: true,
                gpu: gpu.map(str::to_owned),
                provider_enabled: true,
                spec_enabled: true,
                allocatable: true,
                supply_stage: "healthy".into(),
                capacity: 2,
                active_count: 0,
                pool_id: pool.map(str::to_owned),
            },
        );
    }

    #[test]
    fn compatible_requests_progress_around_unrelated_demand_and_share_one_pool() {
        let mut supply = LiveSupplySnapshot::default();
        spec(&mut supply, "provider_local", "host", "x64", None, None);
        spec(
            &mut supply,
            "provider_cloud",
            "cpu",
            "x64",
            None,
            Some("shared"),
        );
        spec(
            &mut supply,
            "provider_cloud",
            "gpu",
            "arm64",
            Some("GPU"),
            Some("shared"),
        );
        supply.shared_pools.insert(
            ("provider_cloud".into(), "shared".into()),
            SharedPoolSnapshot {
                pool_id: "shared".into(),
                name: "Shared".into(),
                limit: 2,
                active: 1,
                externally_active: 1,
                reserved: 0,
                spec_ids: vec!["cpu".into(), "gpu".into()],
            },
        );
        let empty = HashSet::new();
        let pick = |s: &LiveSupplySnapshot, labels: &[&str]| {
            s.candidate(
                &labels
                    .iter()
                    .map(|label| (*label).into())
                    .collect::<Vec<_>>(),
                &empty,
            )
        };
        assert!(pick(&supply, &["local", "gpu"]).is_none());
        assert_eq!(
            pick(&supply, &["local", "linux-x64"]).unwrap().spec_id,
            "host"
        );
        assert_eq!(pick(&supply, &["linux-x64"]).unwrap().spec_id, "cpu");
        let gpu = pick(&supply, &["Linux-ARM64", "gpu"]).unwrap();
        let job = SupplyRequest::new(
            "https://gitea.example".into(),
            1,
            Some(1),
            ["lab".into(), "repo".into()],
            vec!["gpu".into()],
            false,
        );
        supply.account_reservation(&job.reservation(&gpu));
        assert!(pick(&supply, &["linux-arm64", "gpu"]).is_none());
        assert_eq!(pick(&supply, &["linux-x64"]).unwrap().spec_id, "host");
    }

    #[test]
    fn queued_and_point_api_use_the_same_instance_key_and_reject_foreign_repositories() {
        let instance = normalize_gitea_url("HTTPS://GITEA.EXAMPLE/prefix/");
        let repo = ["lab".into(), "repo".into()];
        assert_eq!(
            repository_from_url(&instance, "https://gitea.example/prefix/lab/repo", false),
            Some(repo.clone())
        );
        assert_eq!(
            repository_from_url(
                &instance,
                "https://gitea.example/prefix/api/v1/repos/lab/repo/actions/jobs/1",
                true
            ),
            Some(repo)
        );
        assert!(repository_from_url(
            &instance,
            "https://different.example/prefix/lab/repo",
            false
        )
        .is_none());
        assert_ne!(request_id(&instance, 1), request_id(&instance, 2));
        assert_eq!(
            request_id(&instance, 1),
            request_id("https://gitea.example/prefix", 1)
        );
    }
}
