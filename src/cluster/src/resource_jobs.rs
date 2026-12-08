use crate::allocation::AllocationRecord;
use crate::gitea_client::{list_gitea_actions_jobs, normalize_gitea_url, GiteaActionJob};
use crate::service::{extract_rows_strict, fail, ClusterService};
use atelier_sdk::DomainExecutionFailed;
use chrono::DateTime;
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::time::{Duration, Instant};
use url::Url;

#[derive(Deserialize)]
struct ResourceRef {
    provider_id: String,
    resource_id: String,
    allocation_id: String,
}

pub(crate) struct JobSnapshot {
    key: [u8; 32],
    at: Instant,
    jobs: Vec<GiteaActionJob>,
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
    pub(crate) async fn get_resource_jobs(&self, input: Value) -> Result<Value, DomainExecutionFailed> {
        let refs: Vec<ResourceRef> = serde_json::from_value(input["resources"].clone())
            .map_err(|_| fail("invalid_request", "Expected resource references", false))?;
        if refs.len() > 50 {
            return Err(fail("invalid_request", "At most 50 visible resources per query", false));
        }
        let config = self.load_config().await?;
        let instance = normalize_gitea_url(&config.gitea_url);
        if instance.is_empty() || config.admin_api_token.trim().is_empty() {
            return Ok(json!({ "jobs": [] }));
        }
        let mut allocations = Vec::new();
        for item in refs {
            let Some(a) = self.load_allocation(&item.allocation_id).await? else { continue; };
            if a.allocation_id == item.allocation_id
                && a.resource_id.as_deref() == Some(item.resource_id.as_str())
                && a.provider_id == item.provider_id
                && a.gitea_url.as_deref() == Some(instance.as_str())
                && a.gitea_runner_id.is_some_and(|id| id > 0)
            {
                allocations.push(a);
            }
        }
        if allocations.is_empty() {
            return Ok(json!({ "jobs": [] }));
        }

        // Read-through only: no timer, no scheduling side effects. New allocations,
        // teardown, or Runner observations invalidate the short coalescing window.
        let evidence = self.sdk.storage_query(json!({"record_id":"runner_observations","limit":1})).await
            .ok().and_then(|reply| extract_rows_strict(&reply, "runner observations", false).ok())
            .and_then(|mut rows| rows.pop()).unwrap_or(Value::Null);
        let mut jobs = Vec::new();
        allocations.retain(|a| {
            let row = &evidence["runners"][&a.allocation_id];
            let job = &row["job"];
            if matches!(a.session_phase.as_str(), "requesting" | "executing")
                && evidence["gitea_url"].as_str() == Some(instance.as_str())
                && row["runner_id"].as_u64() == a.gitea_runner_id
                && job["resource_id"].as_str() == a.resource_id.as_deref()
                && job["job_id"].as_u64().is_some()
            {
                jobs.push(job.clone());
                false
            } else {
                true
            }
        });
        if allocations.is_empty() {
            return Ok(json!({ "jobs": jobs }));
        }
        let identities: Vec<_> = allocations.iter().map(|a| (&a.allocation_id, a.gitea_runner_id, &a.session_phase)).collect();
        let mut hash = Sha256::new();
        hash.update(config.admin_api_token.as_bytes());
        hash.update(json!([instance, identities, evidence["observed_at"]]).to_string().as_bytes());
        let key = hash.finalize().into();
        let mut cache = self.resource_jobs_cache.lock().await;
        if !cache.as_ref().is_some_and(|snapshot| snapshot.key == key && snapshot.at.elapsed() < Duration::from_secs(10)) {
            let limit = allocations.iter().filter_map(|a| a.gitea_runner_id).collect::<std::collections::HashSet<_>>();
            let Ok(Ok(mut snapshot)) = tokio::time::timeout(Duration::from_secs(5),
                list_gitea_actions_jobs(&instance, &config.admin_api_token, None)).await else {
                return Ok(json!({ "jobs": jobs, "history_unavailable": true }));
            };
            snapshot.retain(|job| job.runner_id.is_some_and(|id| limit.contains(&id)));
            *cache = Some(JobSnapshot { key, at: Instant::now(), jobs: snapshot });
        }
        let current = cache.as_ref().expect("job snapshot loaded");
        jobs.extend(allocations.iter().filter_map(|a| project_job(a, &instance, &current.jobs)));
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
}
