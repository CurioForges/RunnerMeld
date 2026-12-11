use crate::allocation::AllocationRecord;
use crate::gitea_client::{get_gitea_action_job, get_gitea_runner, normalize_gitea_url, GiteaActionJob};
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

#[derive(Clone, Debug, Deserialize, Serialize)]
struct ResourceJob {
    instance: String,
    allocation_id: String,
    job_id: u64,
    runner_id: u64,
    name: Option<String>,
    url: Option<String>,
    #[serde(default = "completed_status")]
    status: String,
    conclusion: Option<String>,
    started_at_ms: Option<i64>,
    completed_at_ms: Option<i64>,
}

fn completed_status() -> String { "completed".into() }

fn nonempty(value: &Value) -> Option<&str> {
    value.as_str().filter(|s| !s.trim().is_empty())
}

fn repository(value: &Value) -> Option<(&str, &str)> {
    let (owner, repo) = nonempty(&value["repository"]["full_name"])?.split_once('/')?;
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

impl ResourceJob {
    fn from_event(a: &AllocationRecord, instance: &str, id: u64, runner: u64, status: &str, event: &Value) -> Self {
        Self {
            instance: instance.into(), allocation_id: a.allocation_id.clone(), job_id: id, runner_id: runner,
            name: nonempty(&event["name"]).map(str::to_owned),
            url: nonempty(&event["html_url"]).and_then(|link| safe_job_link(instance, link)),
            status: status.into(),
            conclusion: nonempty(&event["conclusion"]).map(str::to_owned),
            started_at_ms: positive_time(nonempty(&event["started_at"])),
            completed_at_ms: positive_time(nonempty(&event["completed_at"])),
        }
    }

    fn needs_details(&self) -> bool {
        self.conclusion.is_none() || self.started_at_ms.zip(self.completed_at_ms)
            .is_none_or(|(start, end)| end < start)
    }

    fn fill_missing(&mut self, newer: Self) {
        self.name = self.name.take().or(newer.name);
        self.url = self.url.take().or(newer.url);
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
        }))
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
        "provider_id": a.provider_id, "resource_id": a.resource_id,
        "job_id": job.id, "name": job.name,
        "url": display.html_url.as_deref().and_then(|url| safe_job_link(instance, url)),
        "runner_id": a.gitea_runner_id, "runner_name": a.gitea_runner_name,
        "status": job.status, "conclusion": display.conclusion, "started_at_ms": started_at_ms,
        "duration_ms": completed_at_ms.map(|end| end - started_at_ms),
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

    pub(crate) async fn has_owned_terminal_job(&self, a: &AllocationRecord) -> Result<bool, DomainExecutionFailed> {
        // A completed row can only come from a verified completed event. Missing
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
        if status == "completed" && (summary.needs_details() || summary.url.is_none()) && !cfg.admin_api_token.trim().is_empty() {
            if let Some((owner, repo)) = repository(&payload) {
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
        let _guard = self.resource_job_write_lock.lock().await;
        let key = format!("resource-job:{}", a.allocation_id);
        let output = if let Some(mut saved) = self.resource_job(&a.allocation_id).await? {
            let old = json!(saved);
            if !saved.merge_event(summary) { return Ok(()); }
            let updated = json!(saved);
            if old == updated { return Ok(()); }
            updated
        } else { json!(summary) };
        self.sdk.storage_insert(&key, "resource_jobs", output, true).await
            .map_err(|e| fail("storage_error", e.to_string(), true))?;
        self.notify_view_changed("resource_jobs", Some(&key), Some(status == "completed")).await;
        Ok(())
    }

    pub(crate) async fn get_resource_jobs(&self, input: Value) -> Result<Value, DomainExecutionFailed> {
        let refs: Vec<ResourceRef> = serde_json::from_value(input["resources"].clone())
            .map_err(|_| fail("invalid_request", "Expected resource references", false))?;
        if refs.len() > 50 {
            return Err(fail("invalid_request", "At most 50 visible resources per query", false));
        }
        if refs.is_empty() { return Ok(json!({ "jobs": [] })); }
        let evidence = self.read_runner_observations().await;
        self.read_resource_jobs(refs, &evidence, &[]).await
    }

    pub(crate) async fn read_runner_observations(&self) -> Value {
        self.sdk.storage_query(json!({"record_id":"runner_observations","limit":1})).await
            .ok().and_then(|reply| extract_rows_strict(&reply, "runner observations", false).ok())
            .and_then(|mut rows| rows.pop()).unwrap_or(Value::Null)
    }

    pub(crate) async fn read_resource_jobs(
        &self, refs: Vec<ResourceRef>, evidence: &Value, allocations: &[AllocationRecord],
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
            if let Some(job) = self.resource_job(&a.allocation_id).await?.and_then(|job| {
                let superseded = matches!(row["state"].as_str(), Some("offline" | "idle"))
                    && evidence["gitea_url"].as_str() == a.gitea_url.as_deref()
                    && row["runner_id"].as_u64() == a.gitea_runner_id
                    && row["runner_name"].as_str() == a.gitea_runner_name.as_deref();
                (job.status == "completed" || !superseded
                    && matches!(a.session_phase.as_str(), "requesting" | "executing"))
                    .then(|| job.view(a)).flatten()
            }) {
                jobs.push(job);
                continue;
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
    fn duplicate_terminal_event_only_fills_missing_details() {
        let a = allocation();
        let instance = "https://forge.example";
        let mut snapshot = ResourceJob::from_event(&a, instance, 2, 42, "completed", &json!({"conclusion":"cancelled"}));
        assert!(snapshot.needs_details());
        assert!(snapshot.view(&a).unwrap()["duration_ms"].is_null());
        snapshot.fill_missing(ResourceJob::from_event(&a, instance, 2, 42, "completed", &json!({
            "name":"Build", "conclusion":"success", "started_at":"2026-12-10T00:01:00Z",
            "completed_at":"2026-12-10T00:01:10Z"
        })));
        assert!(!snapshot.needs_details());
        assert_eq!(snapshot.view(&a).unwrap()["conclusion"], "cancelled");
        assert_eq!(snapshot.view(&a).unwrap()["duration_ms"], 10000);
    }

    #[test]
    fn completed_or_legacy_fact_cannot_be_rewound_by_a_late_start() {
        let a = allocation();
        let instance = "https://forge.example";
        let mut start = ResourceJob::from_event(&a, instance, 2, 42, "in_progress",
            &json!({"started_at":"2026-12-10T00:01:00Z"}));
        let done = ResourceJob::from_event(&a, instance, 2, 42, "completed",
            &json!({"completed_at":"2026-12-10T00:01:10Z"}));
        let late = start.clone();
        assert!(start.merge_event(done));
        assert!(!start.merge_event(late));
        assert_eq!(start.view(&a).unwrap()["duration_ms"], 10000);
        let mut data = json!(start);
        data.as_object_mut().unwrap().remove("status");
        let legacy: ResourceJob = serde_json::from_value(data).unwrap();
        assert_eq!(legacy.status, "completed");
    }

    #[test]
    fn job_detail_target_is_a_repository_pair_not_an_arbitrary_url() {
        assert_eq!(repository(&json!({"repository":{"full_name":"Atelier/domain-web"}})), Some(("Atelier", "domain-web")));
        assert!(repository(&json!({"repository":{"full_name":"https://other.example/repo"}})).is_none());
        assert!(repository(&json!({"repository":{"full_name":"Atelier/.."}})).is_none());
    }

}
