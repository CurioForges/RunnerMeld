//! Gitea Actions Admin API client and ephemeral cloud runner bootstrap builder.
//!
//! Uses `reqwest` (connection-pooled HTTPS/HTTP with rustls + OS native roots) and `url::Url`
//! for all Gitea Admin API requests. Admin tokens are sent strictly via HTTP headers in memory,
//! never on command lines, in environment variables, or in kernel logs.

use reqwest::{Method, StatusCode};
use serde::Deserialize;
use serde_json::Value;
use std::{collections::HashSet, sync::OnceLock, time::Duration};
use url::Url;

fn gitea_http_client() -> &'static reqwest::Client {
    static CLIENT: OnceLock<reqwest::Client> = OnceLock::new();
    CLIENT.get_or_init(|| {
        reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(12))
            .build()
            .expect("failed to build reqwest HTTP client")
    })
}

fn build_gitea_api_url(
    base: &str,
    segments: &[&str],
    query: &[(&str, String)],
) -> Result<Url, String> {
    let trimmed = base.trim();
    if trimmed.is_empty() {
        return Err("Gitea 地址或管理令牌未配置".to_string());
    }
    let mut url = Url::parse(trimmed).map_err(|e| format!("无效的 Gitea 地址: {e}"))?;
    {
        let mut path_segments = url
            .path_segments_mut()
            .map_err(|_| "Gitea 地址不支持路径拼接".to_string())?;
        path_segments.pop_if_empty();
        for seg in segments {
            path_segments.push(seg);
        }
    }
    if !query.is_empty() {
        let mut pairs = url.query_pairs_mut();
        for (k, v) in query {
            pairs.append_pair(k, v);
        }
    }
    Ok(url)
}

async fn send_gitea_request(
    method: Method,
    url: Url,
    token: &str,
    json_body: Option<&serde_json::Value>,
) -> Result<reqwest::Response, String> {
    let tok = token.trim();
    if tok.is_empty() {
        return Err("Gitea 地址或管理令牌未配置".to_string());
    }
    let mut req = gitea_http_client()
        .request(method, url)
        .header(reqwest::header::AUTHORIZATION, format!("token {tok}"))
        .header(reqwest::header::ACCEPT, "application/json");
    if let Some(body) = json_body {
        req = req.json(body);
    }
    req.send()
        .await
        .map_err(|e| format!("Gitea Actions 请求失败: {e}"))
}

async fn gitea_request_bytes(
    method: Method,
    url: Url,
    token: &str,
    json_body: Option<&serde_json::Value>,
) -> Result<Vec<u8>, String> {
    let resp = send_gitea_request(method, url, token, json_body).await?;
    let status = resp.status();
    let bytes = resp
        .bytes()
        .await
        .map_err(|e| format!("读取 Gitea Actions 响应失败: {e}"))?;
    if !status.is_success() {
        let detail = String::from_utf8_lossy(&bytes);
        let detail = detail.trim();
        return Err(if detail.is_empty() {
            format!("Gitea Actions 请求返回 HTTP {status}")
        } else {
            format!("Gitea Actions 请求返回 HTTP {status}: {detail}")
        });
    }
    Ok(bytes.to_vec())
}

/// Get or initialize the active instance registration token; never request rotation.
pub(crate) async fn instance_registration_token(url: &str, admin: &str) -> Result<String, &'static str> {
    #[derive(Deserialize)]
    struct Registration { token: String }
    let response = setup_request(url, admin, Method::POST,
        &["api", "v1", "admin", "actions", "runners", "registration-token"], &[], None).await?;
    let actual = response.json::<Registration>().await.map_err(|_| "instance_token_lookup_failed")?;
    if actual.token.trim().is_empty() || actual.token.len() > 512 { return Err("instance_token_invalid"); }
    Ok(actual.token)
}

pub(crate) async fn verify_instance_registration_token(
    url: &str, admin_token: &str, candidate: &str,
) -> Result<(), &'static str> {
    if candidate.trim().is_empty() { return Err("missing_registration_token"); }
    let actual = instance_registration_token(url, admin_token).await?;
    if actual.as_bytes() != candidate.trim().as_bytes() { return Err("instance_token_mismatch"); }
    Ok(())
}

async fn setup_request(
    url: &str, admin: &str, method: Method, route: &[&str], query: &[(&str, String)],
    body: Option<&serde_json::Value>,
) -> Result<reqwest::Response, &'static str> {
    let endpoint = build_gitea_api_url(url, route, query).map_err(|_| "gitea_url_invalid")?;
    let response = send_gitea_request(method, endpoint, admin, body).await
        .map_err(|_| "gitea_setup_unreachable")?;
    match response.status().as_u16() {
        200..=299 => Ok(response),
        401 | 403 => Err("gitea_setup_admin_permission"),
        404 | 405 => Err("gitea_setup_api_unavailable"),
        400 | 422 => Err("gitea_setup_request_rejected"),
        429 => Err("gitea_setup_rate_limited"),
        _ => Err("gitea_setup_request_failed"),
    }
}

pub(crate) const HOOK_EVENTS: [&str; 2] = ["workflow_job", "workflow_run"];
const HOOK_ROUTE: &[&str] = &["api", "v1", "admin", "hooks"];

#[derive(Deserialize)]
pub(crate) struct SystemHook {
    pub id: u64,
    #[serde(rename = "type")]
    pub kind: String,
    pub active: bool,
    pub events: Vec<String>,
    #[serde(default)]
    pub branch_filter: String,
    pub config: std::collections::HashMap<String, String>,
}

pub(crate) async fn list_system_hooks(url: &str, admin: &str) -> Result<Vec<SystemHook>, &'static str> {
    const LIMIT: usize = 50;
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    let mut expected_total = None;
    for page in 1..=100 {
        let q = [("page", page.to_string()), ("limit", LIMIT.to_string())];
        let response = setup_request(url, admin, Method::GET, HOOK_ROUTE, &q, None).await?;
        if let Some(raw) = response.headers().get("x-total-count") {
            let total = raw.to_str().ok().and_then(|v| v.parse::<usize>().ok())
                .ok_or("gitea_hook_list_invalid")?;
            if expected_total.is_some_and(|previous| total != previous) {
                return Err("gitea_hook_list_incomplete");
            }
            expected_total = Some(total);
        }
        let rows = response.json::<Vec<SystemHook>>().await.map_err(|_| "gitea_hook_list_invalid")?;
        if rows.iter().any(|row| row.id == 0 || !seen.insert(row.id)) {
            return Err("gitea_hook_list_invalid");
        }
        let last_page = rows.is_empty();
        out.extend(rows);
        match expected_total {
            Some(total) if out.len() > total || (last_page && out.len() != total) => {
                return Err("gitea_hook_list_incomplete");
            }
            Some(total) if out.len() == total => return Ok(out),
            None if last_page => return Ok(out),
            _ => {}
        }
    }
    Err("gitea_hook_list_incomplete")
}

pub(crate) async fn create_system_hook(
    url: &str, admin: &str, callback: &str, secret: &str,
) -> Result<SystemHook, &'static str> {
    let body = serde_json::json!({
        "type": "gitea", "active": true, "events": HOOK_EVENTS,
        "config": {"url": callback, "content_type": "json", "secret": secret, "is_system_webhook": "true"}
    });
    setup_request(url, admin, Method::POST, HOOK_ROUTE, &[], Some(&body)).await?
        .json::<SystemHook>().await.map_err(|_| "gitea_hook_receipt_unknown")
}

/// Edit in place only after the caller has confirmed ownership. Gitea's edit
/// API preserves the existing signing secret; it does not accept a new one.
pub(crate) async fn repair_system_hook(
    url: &str, admin: &str, id: u64, callback: &str,
) -> Result<SystemHook, &'static str> {
    let id = id.to_string();
    let body = serde_json::json!({
        "active": true, "events": HOOK_EVENTS, "branch_filter": "",
        "config": {"url": callback, "content_type": "json"}
    });
    setup_request(url, admin, Method::PATCH, &["api", "v1", "admin", "hooks", &id], &[], Some(&body)).await?
        .json::<SystemHook>().await.map_err(|_| "gitea_hook_receipt_unknown")
}

/// Minimal Gitea Actions job summary from `GET /api/v1/admin/actions/jobs`.
#[derive(Clone, Debug)]
pub struct GiteaActionJob {
    pub id: u64,
    #[allow(dead_code)]
    pub name: String,
    pub labels: Vec<String>,
    #[allow(dead_code)]
    pub status: String,
    pub runner_name: Option<String>,
    pub runner_id: Option<u64>,
    pub display: Option<GiteaJobDisplay>,
}

#[derive(Clone, Debug)]
pub struct GiteaJobDisplay {
    pub html_url: Option<String>,
    pub started_at: Option<String>,
    pub completed_at: Option<String>,
    pub conclusion: Option<String>,
}

impl GiteaActionJob {
    #[allow(dead_code)]
    pub fn matches_runner(&self, labels: &[String]) -> bool {
        crate::capacity_solver::matches_labels(labels, &self.labels)
    }
}

#[derive(Clone, Debug, Deserialize)]
pub struct GiteaRunner {
    pub id: u64,
    pub name: String,
    pub busy: bool,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub disabled: bool,
    #[serde(default)]
    pub ephemeral: bool,
}

/// Query Gitea global Actions jobs via `GET /api/v1/admin/actions/jobs` with full pagination.
pub async fn list_gitea_actions_jobs(
    gitea_url: &str,
    admin_api_token: &str,
    status_filter: Option<&str>,
) -> Result<Vec<GiteaActionJob>, String> {
    let token = admin_api_token.trim();
    if gitea_url.trim().is_empty() || token.is_empty() {
        return Err("Gitea 地址或管理令牌未配置".to_string());
    }
    const PAGE_SIZE: usize = 50;
    let mut jobs = Vec::new();
    let mut ids = HashSet::new();
    let mut page = 1;
    loop {
        let mut query = vec![
            ("limit", PAGE_SIZE.to_string()),
            ("page", page.to_string()),
        ];
        if let Some(st) = status_filter.filter(|s| !s.is_empty()) {
            query.push(("status", st.to_string()));
        }
        let url = build_gitea_api_url(
            gitea_url,
            &["api", "v1", "admin", "actions", "jobs"],
            &query,
        )?;
        let body = gitea_request_bytes(Method::GET, url, token, None).await?;
        let page_jobs = parse_gitea_actions_page(&body)?;
        let complete = page_jobs.len() < PAGE_SIZE;
        for job in page_jobs {
            if !ids.insert(job.id) {
                return Err("Gitea 任务分页出现重复记录".to_string());
            }
            jobs.push(job);
        }
        if complete {
            return Ok(jobs);
        }
        page += 1;
    }
}

/// Recover only known missing terminal facts from the instance-level Actions
/// API. The administration token need not have repository-scoped Actions access.
pub(crate) async fn find_completed_gitea_jobs(
    instance: &str, token: &str, job_ids: &HashSet<u64>,
) -> Result<Vec<GiteaActionJob>, String> {
    if job_ids.is_empty() {
        return Ok(Vec::new());
    }
    const PAGE_SIZE: usize = 50;
    let mut missing = job_ids.clone();
    let mut found = Vec::new();
    let mut previous = None;
    for page in 1.. {
        let query = [
            ("limit", PAGE_SIZE.to_string()), ("page", page.to_string()),
            ("status", "completed".into()), ("sort", "id".into()), ("order", "desc".into()),
        ];
        let url = build_gitea_api_url(instance, &["api", "v1", "admin", "actions", "jobs"], &query)?;
        let body = gitea_request_bytes(Method::GET, url, token, None).await?;
        let rows = parse_gitea_actions_page(&body)?;
        let complete = rows.len() < PAGE_SIZE;
        for job in rows {
            if job.id == 0 || previous.is_some_and(|id| job.id >= id) || job.status != "completed" {
                return Err("Invalid descending completed Gitea jobs page".into());
            }
            previous = Some(job.id);
            if missing.remove(&job.id) {
                found.push(job);
            }
        }
        // Gitea returns descending IDs. No reason to scan earlier history when
        // all requested IDs have been found or passed.
        if complete || missing.is_empty()
            || previous.is_some_and(|last| missing.iter().all(|id| *id >= last)) {
            return Ok(found);
        }
    }
    unreachable!()
}

/// Extract `(owner, owner/repo)` from Gitea Actions job JSON (`repository.full_name`, `url`, or `html_url`).
pub async fn list_gitea_runners(url: &str, token: &str) -> Result<Vec<GiteaRunner>, String> {
    #[derive(Deserialize)]
    struct Runners {
        runners: Vec<GiteaRunner>,
    }

    const PAGE_SIZE: usize = 50;
    let mut runners = Vec::new();
    let mut ids = HashSet::new();
    for page in 1.. {
        let query = vec![
            ("limit", PAGE_SIZE.to_string()),
            ("page", page.to_string()),
        ];
        let endpoint = build_gitea_api_url(
            url,
            &["api", "v1", "admin", "actions", "runners"],
            &query,
        )?;
        let body = gitea_request_bytes(Method::GET, endpoint, token, None).await?;
        let response: Runners = serde_json::from_slice(&body)
            .map_err(|error| format!("解析 Gitea runner 列表失败: {error}"))?;
        let complete = response.runners.len() < PAGE_SIZE;
        for runner in response.runners {
            if !ids.insert(runner.id) {
                return Err("Gitea runner 分页出现重复记录".to_string());
            }
            runners.push(runner);
        }
        if complete {
            break;
        }
    }
    Ok(runners)
}

pub(crate) async fn find_gitea_runner(url: &str, token: &str, id: u64) -> Result<Option<GiteaRunner>, String> {
    let id = id.to_string();
    let endpoint = build_gitea_api_url(url, &["api", "v1", "admin", "actions", "runners", &id], &[])?;
    let resp = send_gitea_request(Method::GET, endpoint, token, None).await?;
    let status = resp.status();
    if status == StatusCode::NOT_FOUND {
        return Ok(None);
    }
    if !status.is_success() {
        return Err(format!("Gitea GET runner #{id}: HTTP {status}"));
    }
    let body = resp.bytes().await.map_err(|e| e.to_string())?;
    serde_json::from_slice(&body).map(Some).map_err(|e| e.to_string())
}

pub(crate) async fn get_gitea_runner(url: &str, token: &str, id: u64) -> Result<GiteaRunner, String> {
    find_gitea_runner(url, token, id).await?.ok_or_else(|| format!("Gitea runner #{id} not found"))
}


/// Read one job referenced by a verified Gitea event, never an instance-wide list.
pub(crate) async fn get_gitea_action_job(
    instance: &str, token: &str, owner: &str, repo: &str, job_id: u64,
) -> Result<Value, String> {
    let id = job_id.to_string();
    let url = build_gitea_api_url(instance, &["api", "v1", "repos", owner, repo, "actions", "jobs", &id], &[])?;
    let body = gitea_request_bytes(Method::GET, url, token, None).await?;
    serde_json::from_slice(&body).map_err(|e| format!("Invalid Gitea job response: {e}"))
}

fn parse_gitea_actions_page(body: &[u8]) -> Result<Vec<GiteaActionJob>, String> {
    let parsed: serde_json::Value = serde_json::from_slice(body)
        .map_err(|e| format!("解析 Gitea 队列 JSON 失败: {e}"))?;
    let arr = parsed
        .get("jobs")
        .and_then(|v| v.as_array())
        .or_else(|| parsed.as_array())
        .ok_or_else(|| "Gitea 响应没有任务列表".to_string())?;
    let mut jobs = Vec::with_capacity(arr.len());
    for item in arr {
        let Some(id) = item.get("id").and_then(|v| v.as_u64()) else {
            return Err("Gitea 任务记录缺少有效 ID".to_string());
        };
        let name = item.get("name").and_then(|v| v.as_str()).unwrap_or("").to_string();
        let status = item
            .get("status")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_ascii_lowercase();
        let labels: Vec<String> = item
            .get("labels")
            .and_then(|v| v.as_array())
            .map(|a| {
                a.iter()
                    .filter_map(|x| x.as_str().map(|s| s.trim().to_ascii_lowercase()))
                    .filter(|s| !s.is_empty())
                    .collect()
            })
            .unwrap_or_default();
        let runner_name = item
            .get("runner_name")
            .and_then(|v| v.as_str())
            .filter(|name| !name.is_empty())
            .map(str::to_owned);
        jobs.push(GiteaActionJob {
            id,
            name,
            labels,
            status,
            runner_name,
            display: Some(GiteaJobDisplay {
                html_url: item.get("html_url").and_then(serde_json::Value::as_str).map(str::to_owned),
                started_at: item.get("started_at").and_then(serde_json::Value::as_str).map(str::to_owned),
                completed_at: item.get("completed_at").and_then(serde_json::Value::as_str).map(str::to_owned),
                conclusion: item.get("conclusion").and_then(serde_json::Value::as_str).map(str::to_owned),
            }),
            runner_id: item.get("runner_id").and_then(serde_json::Value::as_u64).filter(|id| *id > 0),
        });
    }
    Ok(jobs)
}

pub fn normalize_gitea_url(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    if let Ok(mut parsed) = url::Url::parse(trimmed) {
        parsed.set_query(None);
        parsed.set_fragment(None);
        let path = parsed.path().trim_end_matches('/').to_string();
        parsed.set_path(&path);
        return parsed.to_string().trim_end_matches('/').to_string();
    }
    trimmed.trim_end_matches('/').to_ascii_lowercase()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn action_job_uses_gitea_runner_name_and_accepts_missing_assignment() {
        let jobs = parse_gitea_actions_page(br#"{"jobs":[
            {"id":128,"runner_id":4,"runner_name":"rm-runner-j135","status":"in_progress"},
            {"id":135,"runner_name":null,"status":"queued"}
        ]}"#)
        .unwrap();
        assert_eq!(jobs[0].runner_name.as_deref(), Some("rm-runner-j135"));
        assert!(jobs[1].runner_name.is_none());
    }

    async fn spawn_mock_gitea_server<F>(handler: F) -> (String, tokio::task::JoinHandle<()>)
    where
        F: Fn(&str, &str) -> (u16, String) + Send + Sync + 'static,
    {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handler = std::sync::Arc::new(handler);
        let handle = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let h = handler.clone();
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    let n = stream.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let first_line = req.lines().next().unwrap_or("");
                    let mut parts = first_line.split_whitespace();
                    let method = parts.next().unwrap_or("GET");
                    let path = parts.next().unwrap_or("/");
                    let (status, body) = h(method, path);
                    let reason = match status {
                        200 => "OK",
                        204 => "No Content",
                        _ => "Error",
                    };
                    let resp = format!(
                        "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                });
            }
        });
        (format!("http://127.0.0.1:{}", addr.port()), handle)
    }

    #[tokio::test]
    async fn live_http_gitea_pagination_reads_all_pages_and_rejects_duplicate_ids() {
        let (url, server) = spawn_mock_gitea_server(|_method, path| {
            if path.contains("status=in_progress") && path.contains("page=1") {
                let jobs: Vec<_> = (1..=50)
                    .map(|id| serde_json::json!({"id": id, "name": format!("j{id}"), "status": "in_progress", "runner_name": format!("rm-r-{id}"), "labels": ["linux"]}))
                    .collect();
                (200, serde_json::json!({"jobs": jobs}).to_string())
            } else if path.contains("status=in_progress") && path.contains("page=2") {
                let jobs: Vec<_> = (51..=75)
                    .map(|id| serde_json::json!({"id": id, "name": format!("j{id}"), "status": "in_progress", "runner_name": format!("rm-r-{id}"), "labels": ["linux"]}))
                    .collect();
                (200, serde_json::json!({"jobs": jobs}).to_string())
            } else if path.contains("status=queued") && path.contains("page=1") {
                let jobs: Vec<_> = (1..=50)
                    .map(|id| serde_json::json!({"id": id, "name": format!("q{id}"), "status": "queued", "labels": ["linux"]}))
                    .collect();
                (200, serde_json::json!({"jobs": jobs}).to_string())
            } else if path.contains("status=queued") && path.contains("page=2") {
                (200, serde_json::json!({"jobs": [{"id": 50, "name": "dup", "status": "queued", "labels": ["linux"]}]}).to_string())
            } else {
                (200, r#"{"jobs":[]}"#.to_string())
            }
        })
        .await;

        let jobs = list_gitea_actions_jobs(&url, "test-token", Some("in_progress"))
            .await
            .expect("should paginate 75 jobs across 2 pages");
        assert_eq!(jobs.len(), 75);
        assert_eq!(jobs.first().unwrap().id, 1);
        assert_eq!(jobs.last().unwrap().id, 75);

        let dup_err = list_gitea_actions_jobs(&url, "test-token", Some("queued"))
            .await
            .expect_err("duplicate ID across pages must fail instead of returning corrupted snapshot");
        assert!(dup_err.contains("重复"));

        server.abort();
    }


    #[tokio::test]
    async fn completed_recovery_uses_admin_scope_and_reads_only_relevant_pages() {
        use std::sync::{Arc, atomic::{AtomicUsize, Ordering}};
        let requests = Arc::new(AtomicUsize::new(0));
        let seen = requests.clone();
        let (url, server) = spawn_mock_gitea_server(move |method, path| {
            assert_eq!(method, "GET");
            assert!(path.starts_with("/api/v1/admin/actions/jobs?"));
            assert!(path.contains("status=completed"));
            assert!(path.contains("sort=id"));
            assert!(path.contains("order=desc"));
            seen.fetch_add(1, Ordering::SeqCst);
            let page = if path.contains("page=1") { Some((101,150)) }
                else if path.contains("page=2") { Some((51,100)) } else { None };
            let rows: Vec<_> = page.into_iter().flat_map(|(low,high)| (low..=high).rev())
                .map(|id| serde_json::json!({"id":id,"status":"completed","runner_id":42,
                    "runner_name":null,"conclusion":"success","completed_at":"2026-12-10T00:01:00Z"})).collect();
            (200, serde_json::json!({"jobs":rows}).to_string())
        }).await;
        assert!(find_completed_gitea_jobs(&url, "admin-only", &HashSet::new()).await.unwrap().is_empty());
        assert_eq!(requests.load(Ordering::SeqCst), 0);
        let rows = find_completed_gitea_jobs(&url, "admin-only", &HashSet::from([147, 80, 151])).await.unwrap();
        assert_eq!(rows.iter().map(|r| r.id).collect::<Vec<_>>(), vec![147, 80]);
        assert_eq!(rows[0].runner_id, Some(42));
        assert_eq!(rows[0].display.as_ref().unwrap().conclusion.as_deref(), Some("success"));
        assert_eq!(requests.load(Ordering::SeqCst), 2);
        server.abort();
    }

    #[tokio::test]
    async fn completed_recovery_rejects_nonterminal_or_unsorted_authority() {
        let (url, server) = spawn_mock_gitea_server(|_, _|
            (200, r#"{"jobs":[{"id":2,"status":"in_progress"}]}"#.into())
        ).await;
        assert!(find_completed_gitea_jobs(&url, "admin-only", &HashSet::from([2])).await.is_err());
        server.abort();
        let (url, server) = spawn_mock_gitea_server(|_, _|
            (200, r#"{"jobs":[{"id":2,"status":"completed"},{"id":3,"status":"completed"}]}"#.into())
        ).await;
        assert!(find_completed_gitea_jobs(&url, "admin-only", &HashSet::from([2])).await.is_err());
        server.abort();
    }

}
