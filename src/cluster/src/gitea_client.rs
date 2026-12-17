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

fn gitea_request(
    method: Method,
    url: Url,
    token: &str,
    json_body: Option<&serde_json::Value>,
) -> Result<reqwest::RequestBuilder, &'static str> {
    let tok = token.trim();
    if tok.is_empty() {
        return Err("Gitea 地址或管理令牌未配置");
    }
    let mut req = gitea_http_client()
        .request(method, url)
        .header(reqwest::header::AUTHORIZATION, format!("token {tok}"))
        .header(reqwest::header::ACCEPT, "application/json");
    if let Some(body) = json_body {
        req = req.json(body);
    }
    Ok(req)
}

async fn send_gitea_request(
    method: Method,
    url: Url,
    token: &str,
    json_body: Option<&serde_json::Value>,
) -> Result<reqwest::Response, String> {
    gitea_request(method, url, token, json_body)?.send().await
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

pub(crate) struct SetupFailure {
    pub code: &'static str,
    pub retryable: bool,
}

/// Get or initialize the active instance registration token; never request rotation.
pub(crate) async fn instance_registration_token(url: &str, admin: &str) -> Result<String, SetupFailure> {
    #[derive(Deserialize)]
    struct Registration { token: String }
    let response = setup_request(url, admin, Method::POST,
        &["api", "v1", "admin", "actions", "runners", "registration-token"], &[], None).await?;
    let actual = response.json::<Registration>().await.map_err(|err| SetupFailure {
        code: "instance_token_lookup_failed",
        retryable: err.is_timeout() || err.is_body(),
    })?;
    if actual.token.trim().is_empty() || actual.token.len() > 512 {
        return Err(SetupFailure { code: "instance_token_invalid", retryable: false });
    }
    Ok(actual.token)
}

pub(crate) async fn verify_instance_registration_token(
    url: &str, admin_token: &str, candidate: &str,
) -> Result<(), SetupFailure> {
    if candidate.trim().is_empty() {
        return Err(SetupFailure { code: "missing_registration_token", retryable: false });
    }
    let actual = instance_registration_token(url, admin_token).await?;
    if actual.as_bytes() != candidate.trim().as_bytes() {
        return Err(SetupFailure { code: "instance_token_mismatch", retryable: false });
    }
    Ok(())
}

async fn setup_request(
    url: &str, admin: &str, method: Method, route: &[&str], query: &[(&str, String)],
    body: Option<&serde_json::Value>,
) -> Result<reqwest::Response, SetupFailure> {
    let endpoint = build_gitea_api_url(url, route, query)
        .map_err(|_| SetupFailure { code: "gitea_url_invalid", retryable: false })?;
    let response = gitea_request(method, endpoint, admin, body)
        .map_err(|_| SetupFailure { code: "gitea_setup_unreachable", retryable: false })?
        .send().await
        .map_err(|err| SetupFailure { code: "gitea_setup_unreachable", retryable: !err.is_builder() })?;
    let (code, retryable) = match response.status().as_u16() {
        200..=299 => return Ok(response),
        401 | 403 => ("gitea_setup_admin_permission", false),
        404 | 405 => ("gitea_setup_api_unavailable", false),
        400 | 422 => ("gitea_setup_request_rejected", false),
        429 => ("gitea_setup_rate_limited", true),
        408 | 500..=599 => ("gitea_setup_request_failed", true),
        _ => ("gitea_setup_request_failed", false),
    };
    Err(SetupFailure { code, retryable })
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
        let response = setup_request(url, admin, Method::GET, HOOK_ROUTE, &q, None).await.map_err(|err| err.code)?;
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
    setup_request(url, admin, Method::POST, HOOK_ROUTE, &[], Some(&body)).await.map_err(|err| err.code)?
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
    setup_request(url, admin, Method::PATCH, &["api", "v1", "admin", "hooks", &id], &[], Some(&body)).await.map_err(|err| err.code)?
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

#[derive(Clone, Debug, Deserialize)]
pub struct GiteaRunner {
    pub id: u64,
    pub name: String,
    pub busy: bool,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub disabled: bool,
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
        let labels = crate::supply_tasks::job_labels(&item["labels"]).unwrap_or_default();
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


}
