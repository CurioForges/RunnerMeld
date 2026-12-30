use crate::allocation::AllocationRecord;
use crate::gitea_client::{find_completed_gitea_jobs, get_gitea_action_job, get_gitea_runner, normalize_gitea_url, GiteaActionJob};
use crate::service::{extract_rows_strict, fail, ClusterService};
use atelier_sdk::DomainExecutionFailed;
use chrono::DateTime;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::time::Duration;
use url::Url;

#[derive(Deserialize)]
pub(crate) struct ResourceRef {
    provider_id: String,
    resource_id: String,
    allocation_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
struct ComputeUsage {
    duration_ms: u64,
    source: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
struct ReleaseEvidence {
    release_confirmed_at: Option<String>,
    compute_usage: Option<ComputeUsage>,
}

impl ReleaseEvidence {
    fn from_row(row: &Value) -> Option<Self> {
        if row["state"] != "released" { return None; }
        Some(Self {
            release_confirmed_at: nonempty(&row["release_confirmed_at"])
                .filter(|t| positive_time(Some(t)).is_some()).map(str::to_owned),
            compute_usage: serde_json::from_value::<ComputeUsage>(row["compute_usage"].clone()).ok()
                .filter(|u| u.duration_ms <= (1_u64 << 53) - 1 && !u.source.is_empty()
                    && u.source.len() <= 80
                    && u.source.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')),
        })
    }

    fn fill_missing(&mut self, newer: Self) {
        self.release_confirmed_at = self.release_confirmed_at.take().or(newer.release_confirmed_at);
        self.compute_usage = self.compute_usage.take().or(newer.compute_usage);
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
struct ResourceJob {
    instance: String,
    allocation_id: String,
    job_id: u64,
    runner_id: u64,
    name: Option<String>,
    url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    repository: Option<(String, String)>,
    #[serde(default = "completed_status")]
    status: String,
    conclusion: Option<String>,
    started_at_ms: Option<i64>,
    completed_at_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    history_order_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    release: Option<ReleaseEvidence>,
}

fn completed_status() -> String { "completed".into() }

fn nonempty(value: &Value) -> Option<&str> {
    value.as_str().filter(|s| !s.trim().is_empty())
}

fn repository(full_name: &str) -> Option<(&str, &str)> {
    let (owner, repo) = full_name.split_once('/')?;
    let valid = |s: &str| !matches!(s, "" | "." | "..") &&
        s.bytes().all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_' | b'.'));
    (valid(owner) && valid(repo)).then_some((owner, repo))
}

fn owned_job(allocation: &AllocationRecord, instance: &str, id: u64, name: Option<&str>) -> bool {
    allocation.start_authorized && allocation.resource_id.is_some()
        && allocation.gitea_url.as_deref() == Some(instance)
        && name.is_none_or(|n| allocation.gitea_runner_name.as_deref() == Some(n))
        && match allocation.gitea_runner_id {
            Some(known) => known == id,
            None => name.is_some(), // Provisional: not visible until the numeric ID is confirmed.
        }
}

/// Earliest durable evidence is the allocation itself. Later owner facts
/// advance the same lifecycle; missing observations never supply a phase.
pub(crate) fn lifecycle_phase(released: bool, reclaiming: bool, executing: bool) -> &'static str {
    if released { "released" }
    else if reclaiming { "releasing" }
    else if executing { "busy" }
    else { "creating" }
}

impl ResourceJob {
    fn from_event(a: &AllocationRecord, instance: &str, id: u64, runner: u64, status: &str, event: &Value) -> Self {
        Self {
            instance: instance.into(), allocation_id: a.allocation_id.clone(), job_id: id, runner_id: runner,
            name: nonempty(&event["name"]).map(str::to_owned),
            url: nonempty(&event["html_url"]).and_then(|link| safe_job_link(instance, link)),
            repository: None,
            status: status.into(),
            conclusion: (status == "completed").then(|| nonempty(&event["conclusion"]).map(str::to_owned)).flatten(),
            started_at_ms: positive_time(nonempty(&event["started_at"])),
            completed_at_ms: (status == "completed").then(|| positive_time(nonempty(&event["completed_at"]))).flatten(),
            history_order_ms: None, release: None,
        }
    }

    fn from_recovered_job(a: &AllocationRecord, saved: &Self, job: &GiteaActionJob) -> Option<Self> {
        if saved.view(a).is_none()
            || job.id != saved.job_id || job.runner_id != Some(saved.runner_id)
            || job.status != "completed"
            || !owned_job(a, &saved.instance, saved.runner_id, job.runner_name.as_deref()) {
            return None;
        }
        let display = job.display.as_ref()?;
        Some(Self::from_event(a, &saved.instance, saved.job_id, saved.runner_id, "completed", &json!({
            "name": job.name, "html_url": display.html_url, "started_at": display.started_at,
            "completed_at": display.completed_at, "conclusion": display.conclusion,
        })))
    }

    fn set_history_order(&mut self) {
        self.history_order_ms.get_or_insert(self.completed_at_ms.or(self.started_at_ms).unwrap_or(0));
    }

    fn needs_details(&self) -> bool {
        self.conclusion.is_none() || self.started_at_ms.zip(self.completed_at_ms)
            .is_none_or(|(start, end)| end < start)
    }

    fn fill_missing(&mut self, newer: Self) {
        self.name = self.name.take().or(newer.name);
        self.url = self.url.take().or(newer.url);
        self.repository = self.repository.take().or(newer.repository);
        self.conclusion = self.conclusion.take().or(newer.conclusion);
        self.started_at_ms = self.started_at_ms.or(newer.started_at_ms);
        if self.completed_at_ms.zip(self.started_at_ms).is_none_or(|(end, start)| end < start) {
            self.completed_at_ms = newer.completed_at_ms.or(self.completed_at_ms);
        }
    }

    fn merge_event(&mut self, newer: Self) -> bool {
        if self.instance != newer.instance || self.runner_id != newer.runner_id
            || self.job_id != newer.job_id || self.allocation_id != newer.allocation_id
            || (self.status == "completed" && newer.status != "completed") {
            return false;
        }
        self.status.clone_from(&newer.status);
        self.fill_missing(newer);
        true
    }

    fn merge_release(&mut self, evidence: ReleaseEvidence) -> bool {
        let before = self.release.clone();
        if let Some(current) = &mut self.release {
            current.fill_missing(evidence);
        } else {
            self.release = Some(evidence);
        }
        self.release != before
    }

    fn view(&self, a: &AllocationRecord) -> Option<Value> {
        if self.allocation_id != a.allocation_id || a.gitea_url.as_deref() != Some(self.instance.as_str())
            || a.gitea_runner_id != Some(self.runner_id) || !a.start_authorized || a.resource_id.is_none() {
            return None;
        }
        let duration = self.started_at_ms.zip(self.completed_at_ms)
            .filter(|(start, end)| end >= start).map(|(start, end)| end - start);
        Some(json!({
            "provider_id": a.provider_id, "resource_id": a.resource_id,
            "job_id": self.job_id, "name": self.name, "url": self.url,
            "runner_id": self.runner_id, "runner_name": a.gitea_runner_name, "status": self.status,
            "conclusion": self.conclusion, "started_at_ms": self.started_at_ms, "duration_ms": duration,
            "completed_at_ms": self.completed_at_ms, "history_order_ms": self.history_order_ms,
            "allocation_id": self.allocation_id, "spec_id": a.spec_id,
            "phase": lifecycle_phase(self.release.is_some(), self.status == "completed", self.status == "in_progress"),
            "resource_state": if self.release.is_some() { Some("released") }
                else if self.status == "completed" && a.session_phase != "closed" { Some("recycling") }
                else { None },
            "release_confirmed_at": self.release.as_ref().and_then(|r| r.release_confirmed_at.as_deref()),
            "compute_usage": self.release.as_ref().and_then(|r| r.compute_usage.as_ref()),
        }))
    }

    fn history_view(&self, a: &AllocationRecord) -> Option<Value> {
        let mut view = self.view(a)?;
        view["allocation_started_at"] = json!(a.started_at);
        Some(view)
    }
}

fn safe_job_link(instance: &str, input: &str) -> Option<String> {
    let base = Url::parse(instance).ok()?;
    let link = base.join(input).ok()?;
    let relative = link.path().strip_prefix(base.path().trim_end_matches('/'))?;
    (matches!(link.scheme(), "http" | "https")
        && link.origin() == base.origin()
        && link.username().is_empty()
        && link.password().is_none()
        && link.query().is_none()
        && link.fragment().is_none()
        && relative.starts_with('/')
        && relative.contains("/actions/runs/"))
        .then(|| link.to_string())
}

fn positive_time(raw: Option<&str>) -> Option<i64> {
    let t = DateTime::parse_from_rfc3339(raw?).ok()?.timestamp_millis();
    (t > 0).then_some(t)
}

fn matching_job<'a>(allocation: &AllocationRecord, jobs: &'a [GiteaActionJob]) -> Option<(&'a GiteaActionJob, i64)> {
    let runner_id = allocation.gitea_runner_id.filter(|id| *id > 0)?;
    let since = positive_time(Some(&allocation.started_at))?;
    let until = positive_time(allocation.finished_at.as_deref());
    let mut matches = jobs.iter().filter_map(|job| {
        if job.runner_id != Some(runner_id)
            || job.runner_name.as_ref().is_some_and(|name| Some(name) != allocation.gitea_runner_name.as_ref())
            || !matches!(job.status.as_str(), "in_progress" | "completed")
        {
            return None;
        }
        let display = job.display.as_ref()?;
        let start = positive_time(display.started_at.as_deref())?;
        (start >= since && until.is_none_or(|end| start <= end)).then_some((job, start))
    });
    let job = matches.next()?;
    matches.next().is_none().then_some(job)
}

pub(crate) fn project_job(a: &AllocationRecord, instance: &str, jobs: &[GiteaActionJob]) -> Option<Value> {
    let (job, started_at_ms) = matching_job(a, jobs)?;
    let display = job.display.as_ref()?;
    let completed_at_ms = positive_time(display.completed_at.as_deref()).filter(|end| *end >= started_at_ms);
    Some(json!({
        "provider_id": a.provider_id, "resource_id": a.resource_id, "allocation_id": a.allocation_id,
        "job_id": job.id, "name": job.name,
        "url": display.html_url.as_deref().and_then(|url| safe_job_link(instance, url)),
        "runner_id": a.gitea_runner_id, "runner_name": a.gitea_runner_name,
        "status": job.status, "conclusion": (job.status == "completed").then(|| display.conclusion.as_deref()).flatten(),
        "started_at_ms": started_at_ms,
        "completed_at_ms": (job.status == "completed").then_some(completed_at_ms).flatten(),
        "duration_ms": (job.status == "completed").then_some(completed_at_ms).flatten().map(|end| end - started_at_ms),
    }))
}

impl ClusterService {
    async fn resource_job(&self, allocation_id: &str) -> Result<Option<ResourceJob>, DomainExecutionFailed> {
        let result = self.sdk.storage_query(json!({
            "record_id": format!("resource-job:{allocation_id}"), "category": "resource_jobs", "limit": 1
        })).await.map_err(|e| fail("storage_error", e.to_string(), true))?;
        let row = extract_rows_strict(&result, "resource job", false)
            .map_err(|e| fail("storage_error", e, true))?.into_iter().next();
        row.map(|row| serde_json::from_value(row).map_err(|e| fail("storage_error", e.to_string(), true))).transpose()
    }

    async fn recover_resource_release(&self, a: &AllocationRecord) -> Result<Option<ReleaseEvidence>, DomainExecutionFailed> {
        let Some(rid) = &a.resource_id else { return Ok(None); };
        let result = self.sdk.storage_query(json!({
            "domain": a.provider_id, "record_id": format!("res:{rid}"), "category": "resource", "limit": 2
        })).await.map_err(|e| fail("storage_error", e.to_string(), true))?;
        let mut rows = extract_rows_strict(&result, "resource release recovery", true)
            .map_err(|e| fail("storage_error", e, true))?;
        if rows.len() != 1 { return Ok(None); }
        Ok(rows.pop().filter(|row| a.owns(row)).as_ref().and_then(ReleaseEvidence::from_row))
    }

    pub(crate) async fn record_provider_resource_fact(&self, provider: &str, data: &Value)
        -> Result<&'static str, DomainExecutionFailed>
    {
        let fact = &data["resource_fact"];
        if fact["version"].as_u64() != Some(1) { return Ok("unsupported_version"); }
        let (Some(allocation_id), Some(resource_id)) =
            (nonempty(&fact["allocation_id"]), nonempty(&fact["resource_id"]))
        else { return Err(fail("invalid_request", "Invalid resource fact identity", false)); };
        if data["category"] != "resource" || data["record_id"] != format!("res:{resource_id}") {
            return Err(fail("invalid_request", "Invalid resource fact record key", false));
        }
        // Never let a delayed unconfirmed fact downgrade an already-confirmed release.
        let Some(release) = ReleaseEvidence::from_row(fact) else { return Ok("not_released"); };
        let Some(a) = self.load_allocation(allocation_id).await? else { return Ok("unbound"); };
        if a.provider_id != provider || a.allocation_id != allocation_id
            || a.resource_id.as_deref() != Some(resource_id) || !a.create_authorized {
            return Ok("unbound");
        }

        self.retain_resource_release(&a, release).await
    }

    pub(crate) async fn retain_confirmed_release(&self, a: &AllocationRecord, row: &Value)
        -> Result<(), DomainExecutionFailed>
    {
        if let Some(release) = ReleaseEvidence::from_row(row) {
            self.retain_resource_release(a, release).await?;
        }
        Ok(())
    }

    async fn retain_resource_release(&self, a: &AllocationRecord, release: ReleaseEvidence)
        -> Result<&'static str, DomainExecutionFailed>
    {
        let key = format!("resource-job:{}", a.allocation_id);
        {
            let _guard = self.resource_job_write_lock.lock().await;
            let Some(mut job) = self.resource_job(&a.allocation_id).await? else { return Ok("no_job_yet"); };
            if job.allocation_id != a.allocation_id || job.view(a).is_none() { return Ok("unbound_job"); }
            if !job.merge_release(release) { return Ok("unchanged"); }
            self.sdk.storage_insert(&key, "resource_jobs", json!(job), true).await
                .map_err(|e| fail("storage_error", e.to_string(), true))?;
        }
        self.notify_view_changed("resource_jobs", Some(&key), Some(true)).await;
        Ok("applied")
    }

    pub(crate) async fn retain_observed_job(
        &self, a: &AllocationRecord, instance: &str, job: &Value,
    ) -> Result<(), DomainExecutionFailed> {
        let Some(id) = job["job_id"].as_u64().filter(|id| *id > 0) else { return Ok(()); };
        let Some(runner) = a.gitea_runner_id else { return Ok(()); };
        let Some(status @ ("in_progress" | "completed")) = job["status"].as_str() else { return Ok(()); };
        if !owned_job(a, instance, runner, nonempty(&job["runner_name"])) { return Ok(()); }
        let fact = ResourceJob {
            instance: instance.into(), allocation_id: a.allocation_id.clone(), job_id: id, runner_id: runner,
            name: nonempty(&job["name"]).map(str::to_owned), url: nonempty(&job["url"]).map(str::to_owned),
            repository: None, status: status.into(),
            conclusion: nonempty(&job["conclusion"]).map(str::to_owned),
            started_at_ms: job["started_at_ms"].as_i64(), completed_at_ms: job["completed_at_ms"].as_i64(),
            history_order_ms: None, release: None,
        };
        self.retain_resource_job(a, fact).await
    }

    pub(crate) async fn recover_completed_jobs(
        &self, instance: &str, token: &str, running: &[GiteaActionJob],
    ) -> Result<(), DomainExecutionFailed> {
        let response = self.sdk.storage_query(json!({
            "category": "resource_jobs", "filter": {"status":"in_progress", "instance":instance}, "limit":u32::MAX,
        })).await.map_err(|e| fail("storage_error", e.to_string(), true))?;
        let rows: Vec<ResourceJob> = crate::service::parse_rows_strict(&response, "unfinished jobs", true)
            .map_err(|e| fail("storage_error", e, true))?;
        let running: std::collections::HashSet<_> = running.iter()
            .filter(|job| job.status == "in_progress").map(|job| job.id).collect();
        let mut pending = Vec::new();
        for saved in rows.into_iter().filter(|job| !running.contains(&job.job_id)) {
            let Some(a) = self.load_allocation(&saved.allocation_id).await? else { continue; };
            if saved.view(&a).is_some() && saved.instance == instance {
                pending.push((a, saved));
            }
        }
        let ids = pending.iter().map(|(_, job)| job.job_id).collect();
        let completed = find_completed_gitea_jobs(instance, token, &ids).await
            .map_err(|e| fail("gitea_job_detail_unavailable", e, true))?;
        let completed: std::collections::HashMap<_, _> =
            completed.into_iter().map(|job| (job.id, job)).collect();
        for (a, saved) in pending {
            let Some(job) = completed.get(&saved.job_id) else { continue; };
            if let Some(fact) = ResourceJob::from_recovered_job(&a, &saved, job) {
                self.retain_resource_job(&a, fact).await?;
            }
        }
        Ok(())
    }

    pub(crate) async fn has_owned_terminal_job(&self, a: &AllocationRecord) -> Result<bool, DomainExecutionFailed> {
        // A completed row comes from a verified Gitea event or job read. Missing
        // display metadata (duration/conclusion) does not revoke that evidence.
        Ok(self.resource_job(&a.allocation_id).await?.is_some_and(|job| {
            job.status == "completed" && job.job_id > 0 && job.view(a).is_some()
        }))
    }

    pub(crate) async fn record_job_event(
        &self, cfg: &crate::reconciler::ClusterConfig, raw_body: &str,
    ) -> Result<(), DomainExecutionFailed> {
        let Ok(payload) = serde_json::from_str::<Value>(raw_body) else { return Ok(()); };
        let status = match payload["action"].as_str() {
            Some(status @ ("in_progress" | "completed")) => status,
            _ => return Ok(()),
        };
        let job = &payload["workflow_job"];
        if job["status"].as_str().is_some_and(|value| value != status) { return Ok(()); }
        let Some(id) = job["id"].as_u64().filter(|id| *id > 0) else { return Ok(()); };
        let Some(runner) = job["runner_id"].as_u64().filter(|id| *id > 0) else { return Ok(()); };
        let instance = normalize_gitea_url(&cfg.gitea_url);
        if instance.is_empty() { return Ok(()); }
        // A normal event resolves through the exact instance + numeric Runner binding.
        let result = self.sdk.storage_query(json!({
            "category": "allocation", "filter": {"gitea_url": instance, "gitea_runner_id": runner}, "limit": 2,
        })).await.map_err(|e| fail("storage_error", e.to_string(), true))?;
        let mut matches = extract_rows_strict(&result, "job Runner ownership", false)
            .map_err(|e| fail("storage_error", e, true))?;
        if matches.len() > 1 { return Ok(()); }
        let mut name = nonempty(&job["runner_name"]).map(str::to_owned);
        if status == "in_progress" && name.is_none() { return Ok(()); }
        let a = if let Some(row) = matches.pop() {
            serde_json::from_value::<AllocationRecord>(row)
                .map_err(|e| fail("storage_error", e.to_string(), true))?
        } else {
            // A job event can beat the start receipt. The exact generated name
            // identifies a provisional allocation, but its ID is not changed here.
            if status == "completed" && name.is_none() && !cfg.admin_api_token.trim().is_empty()
                && self.load_allocations_by_phases(&["executing", "releasing"]).await?.iter()
                    .any(|a| a.gitea_url.as_deref() == Some(instance.as_str())
                        && a.start_authorized && a.resource_id.is_some() && a.gitea_runner_id.is_none()) {
                if let Ok(Ok(found)) = tokio::time::timeout(Duration::from_secs(2),
                    get_gitea_runner(&instance, &cfg.admin_api_token, runner)).await {
                    if found.id == runner { name = Some(found.name); }
                }
            }
            let Some(allocation_id) = name.as_deref().and_then(|n| n.strip_prefix("rm-alloc-"))
                .and_then(|id| uuid::Uuid::parse_str(id).ok()).map(|id| format!("alloc-{id}"))
            else { return Ok(()); };
            let Some(a) = self.load_allocation(&allocation_id).await? else { return Ok(()); };
            a
        };
        if !owned_job(&a, &instance, runner, name.as_deref()) { return Ok(()); }
        let mut summary = ResourceJob::from_event(&a, &instance, id, runner, status, job);
        if status == "in_progress" && (!matches!(a.session_phase.as_str(), "requesting" | "executing")
            || summary.started_at_ms.zip(positive_time(Some(&a.started_at))).is_none_or(|(start, since)| start < since)) {
            return Ok(());
        }
        let repo = nonempty(&payload["repository"]["full_name"]).and_then(repository);
        summary.repository = repo.map(|(owner, repo)| (owner.to_owned(), repo.to_owned()));
        if status == "completed" && (summary.needs_details() || summary.url.is_none()) && !cfg.admin_api_token.trim().is_empty() {
            if let Some((owner, repo)) = repo {
                if let Ok(Ok(detail)) = tokio::time::timeout(Duration::from_secs(2),
                    get_gitea_action_job(&instance, &cfg.admin_api_token, owner, repo, id)).await {
                    if detail["id"].as_u64() == Some(id) && detail["runner_id"].as_u64() == Some(runner)
                        && detail["status"].as_str() == Some("completed")
                        && owned_job(&a, &instance, runner, nonempty(&detail["runner_name"]).or(name.as_deref())) {
                        summary.fill_missing(ResourceJob::from_event(&a, &instance, id, runner, status, &detail));
                    }
                }
            }
        }
        self.retain_resource_job(&a, summary).await
    }

    async fn retain_resource_job(&self, a: &AllocationRecord, mut job: ResourceJob)
        -> Result<(), DomainExecutionFailed>
    {
        let terminal = job.status == "completed";
        let key = format!("resource-job:{}", a.allocation_id);
        {
            let _guard = self.resource_job_write_lock.lock().await;
            let saved = self.resource_job(&a.allocation_id).await?;
            if let Some(mut previous) = saved.clone() {
                if !previous.merge_event(job) { return Ok(()); }
                job = previous;
            }
            if terminal { job.set_history_order(); }
            if terminal && job.release.is_none() {
                if let Ok(Some(release)) = self.recover_resource_release(a).await {
                    job.merge_release(release);
                }
            }
            if saved.as_ref() == Some(&job) { return Ok(()); }
            self.sdk.storage_insert(&key, "resource_jobs", json!(job), true).await
                .map_err(|e| fail("storage_error", e.to_string(), true))?;
        }
        self.notify_view_changed("resource_jobs", Some(&key), Some(terminal)).await;
        Ok(())
    }

    async fn web_task_platform(&self, a: &AllocationRecord) -> Option<(Value, Value)> {
        if let Some(platform) = &a.platform {
            return Some((json!(platform.os), json!(platform.arch)));
        }
        // Older allocations had no immutable platform: use only the exact spec.
        let result = self.sdk.storage_query(json!({
            "domain":a.provider_id, "record_id":format!("spec:{}",a.spec_id), "category":"spec", "limit":2,
        })).await.ok()?;
        let rows = extract_rows_strict(&result,"task platform",true).ok()?;
        let row = rows.first().filter(|row| rows.len() == 1 && row["spec_id"] == a.spec_id)?;
        Some((row["os"].clone(), row["arch"].clone()))
    }

    pub(crate) async fn web_history_patch(&self, key: &str) -> Result<Option<Value>, DomainExecutionFailed> {
        let Some(id) = key.strip_prefix("resource-job:") else { return Ok(None); };
        let Some(a) = self.load_allocation(id).await? else { return Ok(None); };
        let Some(job) = self.resource_job(id).await? else { return Ok(None); };
        if job.status != "completed" { return Ok(None); }
        let Some(mut view) = job.history_view(&a) else { return Ok(None); };
        if let Some((os, arch)) = self.web_task_platform(&a).await {
            view["os"] = os;
            view["arch"] = arch;
        }
        Ok(Some(view))
    }

    pub(crate) async fn prepare_history_order(&self) -> Result<(), atelier_sdk::DomainRequestError> {
        self.history_order_ready.get_or_try_init(|| self.backfill_history_order()).await?;
        Ok(())
    }

    async fn backfill_history_order(&self) -> Result<(), atelier_sdk::DomainRequestError> {
        const KEY: &str = "resource_job_history_order";
        if self.sdk.storage_query(json!({"record_id":KEY,"limit":1})).await?["count"] == 1 {
            return Ok(());
        }
        // Only a pre-v0.0.7 ledger needs backfilling. Native creation order is
        // stable while we add the sort key to the existing job records.
        let _guard = self.resource_job_write_lock.lock().await;
        let mut cursor = Value::Null;
        loop {
            let page = self.sdk.storage_query(json!({
                "category":"resource_jobs","filter":{"status":"completed"},
                "page":true,"limit":200,"cursor":cursor,
            })).await?;
            let rows: Vec<ResourceJob> = crate::service::parse_rows_strict(&page, "history order backfill", false)
                .map_err(|message| atelier_sdk::DomainRequestError {
                    status: "storage_error".into(), data: json!({"error":message}), message_id: None,
                })?;
            for mut job in rows.into_iter().filter(|job| job.history_order_ms.is_none()) {
                job.set_history_order();
                let key = format!("resource-job:{}", job.allocation_id);
                self.sdk.storage_update(&key, json!({"history_order_ms":job.history_order_ms}), true).await?;
            }
            cursor = page["next_cursor"].clone();
            if cursor.is_null() { break; }
        }
        self.sdk.storage_insert(KEY, "cluster_runtime", json!({"version":1}), true).await?;
        Ok(())
    }

    pub(crate) async fn get_web_history(&self, input: Value) -> Result<Value, DomainExecutionFailed> {
        self.prepare_history_order().await.map_err(|err| fail("storage_error", err.to_string(), true))?;
        let limit = input["limit"].as_u64().unwrap_or(20).clamp(1, 50);
        let response = self.sdk.storage_query(json!({
            "category": "resource_jobs", "filter": {"status":"completed"}, "limit": limit,
            "page": true, "cursor": input["cursor"],
            "order_by": {"column":"data", "key":"history_order_ms", "type":"integer", "direction":"desc"},
        })).await.map_err(|err| {
            if err.data["error"] == "invalid_storage_query" {
                fail("invalid_request", "Invalid history cursor", false)
            } else {
                fail("storage_error", err.to_string(), true)
            }
        })?;
        let rows: Vec<ResourceJob> = crate::service::parse_rows_strict(&response, "Cluster history page", false)
            .map_err(|err| fail("storage_error", err, true))?;
        let mut jobs = Vec::new();
        let mut platforms = std::collections::HashMap::new();
        for mut job in rows {
            let Some(a) = self.load_allocation(&job.allocation_id).await? else { continue; };
            if job.release.is_none() {
                if let Ok(Some(evidence)) = self.recover_resource_release(&a).await {
                    job.merge_release(evidence);
                }
            }
            if let Some(mut row) = job.history_view(&a) {
                let key = (a.provider_id.clone(), a.spec_id.clone());
                if !platforms.contains_key(&key) {
                    platforms.insert(key.clone(), self.web_task_platform(&a).await);
                }
                if let Some((os, arch)) = &platforms[&key] {
                    row["os"] = os.clone();
                    row["arch"] = arch.clone();
                }
                jobs.push(row);
            }
        }
        Ok(json!({"jobs":jobs, "next_cursor":response["next_cursor"]}))
    }

    pub(crate) async fn get_resource_jobs(&self, input: Value) -> Result<Value, DomainExecutionFailed> {
        let refs: Vec<ResourceRef> = serde_json::from_value(input["resources"].clone())
            .map_err(|_| fail("invalid_request", "Expected resource references", false))?;
        if refs.len() > 50 {
            return Err(fail("invalid_request", "At most 50 visible resources per query", false));
        }
        if refs.is_empty() { return Ok(json!({ "jobs": [] })); }
        let evidence = self.read_runner_observations().await;
        self.read_resource_jobs(refs, &evidence, &[], true).await
    }

    pub(crate) async fn read_runner_observations(&self) -> Value {
        self.sdk.storage_query(json!({"record_id":"runner_observations","limit":1})).await
            .ok().and_then(|reply| extract_rows_strict(&reply, "runner observations", false).ok())
            .and_then(|mut rows| rows.pop()).unwrap_or(Value::Null)
    }

    pub(crate) async fn read_resource_jobs(
        &self, refs: Vec<ResourceRef>, evidence: &Value, allocations: &[AllocationRecord],
        recover_release: bool,
    ) -> Result<Value, DomainExecutionFailed> {
        let mut jobs = Vec::new();
        for item in refs {
            let mut cached = allocations.iter().filter(|a| a.allocation_id == item.allocation_id);
            let stored;
            let a = if let Some(a) = cached.next() {
                if cached.next().is_some() { continue; }
                a
            } else {
                stored = self.load_allocation(&item.allocation_id).await?;
                let Some(a) = stored.as_ref() else { continue; };
                a
            };
            if a.allocation_id != item.allocation_id || a.provider_id != item.provider_id
                || a.resource_id.as_deref() != Some(item.resource_id.as_str())
                || !a.gitea_runner_id.is_some_and(|id| id > 0) { continue; }
            let row = &evidence["runners"][&a.allocation_id];
            if let Some(mut job) = self.resource_job(&a.allocation_id).await? {
                if recover_release && job.status == "completed"
                    && job.release.as_ref().is_none_or(|r| r.compute_usage.is_none()) {
                    if let Ok(Some(fact)) = self.recover_resource_release(a).await {
                        job.merge_release(fact);
                    }
                }
                if let Some(view) = job.view(a) {
                    jobs.push(view);
                    continue;
                }
            }
            let job = &row["job"];
            if matches!(a.session_phase.as_str(), "requesting" | "executing")
                && evidence["gitea_url"].as_str() == a.gitea_url.as_deref()
                && row["runner_id"].as_u64() == a.gitea_runner_id
                && row["runner_name"].as_str().is_some()
                && row["runner_name"].as_str() == a.gitea_runner_name.as_deref()
                && job["resource_id"].as_str() == a.resource_id.as_deref()
                && job["job_id"].as_u64().is_some() {
                jobs.push(job.clone());
            }
        }
        Ok(json!({ "jobs": jobs }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn task_links_stay_inside_the_configured_gitea() {
        let base = "https://forge.example/git";
        assert!(safe_job_link(base, "https://forge.example/git/org/repo/actions/runs/2/jobs/5").is_some());
        assert!(safe_job_link(base, "https://forge.example/gitea/org/repo/actions/runs/2").is_none());
        assert!(safe_job_link(base, "https://other.example/git/org/repo/actions/runs/2").is_none());
        assert!(safe_job_link(base, "https://user@forge.example/git/org/repo/actions/runs/2").is_none());
    }

    #[test]
    fn epoch_placeholder_is_not_an_execution_time() {
        assert!(positive_time(Some("1970-01-01T00:00:00Z")).is_none());
        assert!(positive_time(Some("2026-12-08T20:58:37Z")).is_some());
    }
    fn allocation() -> AllocationRecord {
        serde_json::from_value(json!({
            "allocation_id":"alloc-123", "runner_id":"alloc-123", "provider_id":"provider_azure_pipelines",
            "resource_id":"res-1", "gitea_runner_name":"rm-alloc-123", "gitea_url":"https://forge.example",
            "gitea_runner_id":42, "spec_id":"windows-x64", "labels":[], "create_op_id":"create-1",
            "create_authorized":true, "start_authorized":true, "cleanup_pending":false,
            "session_phase":"closed", "started_at":"2026-12-10T00:00:00Z"
        })).unwrap()
    }

    #[test]
    fn terminal_snapshot_survives_reclamation_and_needs_exact_ownership() {
        let mut a = allocation();
        let instance = "https://forge.example";
        let job = json!({"name":"Build", "conclusion":"failure", "started_at":"2026-12-10T00:00:30Z",
                         "completed_at":"2026-12-10T00:01:30Z", "html_url":"/org/repo/actions/runs/1/jobs/2"});
        assert!(owned_job(&a, instance, 42, None));
        assert!(!owned_job(&a, instance, 43, None));
        assert!(!owned_job(&a, "https://other.example", 42, None));
        a.gitea_runner_id = None;
        assert!(owned_job(&a, instance, 42, Some("rm-alloc-123")));
        assert!(!owned_job(&a, instance, 42, None));
        let snapshot = ResourceJob::from_event(&a, instance, 2, 42, "completed", &job);
        assert!(snapshot.view(&a).is_none());
        a.gitea_runner_id = Some(42);
        let reloaded: ResourceJob = serde_json::from_str(&serde_json::to_string(&snapshot).unwrap()).unwrap();
        let view = reloaded.view(&a).unwrap();
        assert_eq!(view["conclusion"], "failure");
        assert_eq!(view["status"], "completed");
        assert_eq!(view["duration_ms"], 60000);
    }

    #[test]
    fn release_updates_history_without_rewriting_the_task_or_losing_late_usage() {
        let mut a = allocation();
        a.session_phase = "releasing".into();
        let mut job = ResourceJob::from_event(&a, "https://forge.example", 2, 42, "completed", &json!({
            "conclusion":"success", "started_at":"2026-12-10T00:00:30Z", "completed_at":"2026-12-10T00:00:33Z"
        }));
        assert_eq!(job.view(&a).unwrap()["resource_state"], "recycling");
        assert!(ReleaseEvidence::from_row(&json!({"state":"stopped"})).is_none());
        let released = ReleaseEvidence::from_row(&json!({
            "state":"released", "release_confirmed_at":"2026-12-10T00:01:00Z"
        })).unwrap();
        assert!(job.merge_release(released.clone()));
        assert!(!job.merge_release(released));
        let late = ReleaseEvidence::from_row(&json!({
            "state":"released", "release_confirmed_at":"2026-12-10T00:02:00Z",
            "compute_usage":{"duration_ms":22000,"source":"cnb_pipeline_metric_duration"}
        })).unwrap();
        assert!(job.merge_release(late));
        let old_update = ReleaseEvidence::from_row(&json!({"state":"released"})).unwrap();
        assert!(!job.merge_release(old_update));
        let view = job.view(&a).unwrap();
        assert_eq!(view["conclusion"], "success");
        assert_eq!(view["duration_ms"], 3000);
        assert_eq!(view["resource_state"], "released");
        assert_eq!(view["release_confirmed_at"], "2026-12-10T00:01:00Z");
        assert_eq!(view["compute_usage"]["duration_ms"], 22000);
    }

    #[test]
    fn malformed_usage_and_time_do_not_become_history_measurements() {
        let fact = ReleaseEvidence::from_row(&json!({
            "state":"released","release_confirmed_at":"not a timestamp",
            "compute_usage":{"source":"https://unsafe.example","duration_ms":20}
        })).unwrap();
        assert!(fact.release_confirmed_at.is_none());
        assert!(fact.compute_usage.is_none());
    }

    #[tokio::test]
    async fn mismatched_source_is_rejected_and_nonterminal_event_never_queries_storage() {
        let service = ClusterService::new(atelier_sdk::AtelierDomain::new("cluster"));
        let data = json!({"provider_id":"provider_local", "category":"resource", "record_id":"res:one",
            "resource_fact":{"version":1,"allocation_id":"alloc-one","resource_id":"one","state":"stopped"}});
        assert!(service.notify_provider_changed("provider_other", data.clone()).await.is_err());
        let receipt = service.notify_provider_changed("provider_local", data).await.unwrap();
        assert_eq!(receipt["resource_fact_status"], "not_released");
    }

    #[test]
    fn duplicate_terminal_event_only_fills_missing_details() {
        let a = allocation();
        let instance = "https://forge.example";
        let mut snapshot = ResourceJob::from_event(&a, instance, 2, 42, "completed", &json!({"conclusion":"cancelled"}));
        assert!(snapshot.needs_details());
        snapshot.set_history_order();
        let original_order = snapshot.history_order_ms;
        assert!(snapshot.view(&a).unwrap()["duration_ms"].is_null());
        snapshot.fill_missing(ResourceJob::from_event(&a, instance, 2, 42, "completed", &json!({
            "name":"Build", "conclusion":"success", "started_at":"2026-12-10T00:01:00Z",
            "completed_at":"2026-12-10T00:01:10Z"
        })));
        assert!(!snapshot.needs_details());
        snapshot.set_history_order();
        assert_eq!(snapshot.history_order_ms, original_order);
        assert_eq!(snapshot.view(&a).unwrap()["conclusion"], "cancelled");
        assert_eq!(snapshot.view(&a).unwrap()["duration_ms"], 10000);
        assert_eq!(snapshot.history_view(&a).unwrap()["allocation_started_at"], a.started_at);
    }

    #[test]
    fn completed_or_legacy_fact_cannot_be_rewound_by_a_late_start() {
        let a = allocation();
        let instance = "https://forge.example";
        let mut start = ResourceJob::from_event(&a, instance, 2, 42, "in_progress",
            &json!({"started_at":"2026-12-10T00:01:00Z","conclusion":"success","completed_at":"2026-12-10T00:01:10Z"}));
        assert!(start.view(&a).unwrap()["conclusion"].is_null());
        let done = ResourceJob::from_event(&a, instance, 2, 42, "completed",
            &json!({"completed_at":"2026-12-10T00:01:10Z"}));
        let late = start.clone();
        assert_eq!(start.view(&a).unwrap()["phase"], "busy");
        assert!(start.merge_event(done));
        assert!(!start.merge_event(late));
        assert_eq!(start.view(&a).unwrap()["phase"], "releasing");
        assert_eq!(start.view(&a).unwrap()["duration_ms"], 10000);
        let mut data = json!(start);
        data.as_object_mut().unwrap().remove("status");
        let legacy: ResourceJob = serde_json::from_value(data).unwrap();
        assert_eq!(legacy.status, "completed");
    }

    #[test]
    fn job_detail_target_is_a_repository_pair_not_an_arbitrary_url() {
        assert_eq!(repository("Atelier/domain-web"), Some(("Atelier", "domain-web")));
        assert!(repository("https://other.example/repo").is_none());
        assert!(repository("Atelier/..").is_none());
    }

    #[test]
    fn terminal_recovery_uses_exact_gitea_job_and_keeps_release_fact() {
        let a = allocation();
        let mut saved = ResourceJob::from_event(&a, "https://forge.example", 2, 42, "in_progress",
            &json!({"started_at":"2026-12-10T00:00:30Z"}));
        saved.merge_release(ReleaseEvidence::from_row(&json!({
            "state":"released","release_confirmed_at":"2026-12-10T00:02:00Z"
        })).unwrap());
        let mut authority = GiteaActionJob {
            id: 2, name: "Build".into(), labels: vec![], status: "completed".into(),
            runner_name: None, runner_id: Some(42),
            display: Some(crate::gitea_client::GiteaJobDisplay {
                html_url: Some("/org/repo/actions/runs/1/jobs/2".into()),
                started_at: Some("2026-12-10T00:00:30Z".into()),
                completed_at: Some("2026-12-10T00:01:30Z".into()),
                conclusion: Some("success".into()),
            }),
        };
        authority.runner_id = Some(41);
        assert!(ResourceJob::from_recovered_job(&a, &saved, &authority).is_none());
        authority.runner_id = Some(42);
        authority.id = 3;
        assert!(ResourceJob::from_recovered_job(&a, &saved, &authority).is_none());
        authority.id = 2;
        authority.status = "in_progress".into();
        assert!(ResourceJob::from_recovered_job(&a, &saved, &authority).is_none());
        authority.status = "completed".into();
        let terminal = ResourceJob::from_recovered_job(&a, &saved, &authority).unwrap();
        assert!(saved.merge_event(terminal));
        saved.set_history_order();
        let view = saved.history_view(&a).unwrap();
        assert_eq!(view["status"], "completed");
        assert_eq!(view["conclusion"], "success");
        assert_eq!(view["duration_ms"], 60000);
        assert_eq!(view["release_confirmed_at"], "2026-12-10T00:02:00Z");
        assert_eq!(view["resource_state"], "released");
    }

}
