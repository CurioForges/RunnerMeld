//! Gitea Actions Admin API client and ephemeral cloud runner bootstrap builder.
//!
//! Uses `reqwest` (connection-pooled HTTPS/HTTP with rustls + OS native roots) and `url::Url`
//! for all Gitea Admin API requests. Admin tokens are sent strictly via HTTP headers in memory,
//! never on command lines, in environment variables, or in kernel logs.

use reqwest::{Method, StatusCode};
use serde::Deserialize;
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

/// Compare against the Gitea-issued instance credential. This POST can
/// generate a token when none is active; callers require explicit opt-in.
pub(crate) async fn verify_instance_registration_token(
    url: &str, admin_token: &str, candidate: &str,
) -> Result<(), &'static str> {
    if candidate.trim().is_empty() {
        return Err("missing_registration_token");
    }
    #[derive(Deserialize)]
    struct Registration { token: String }
    let endpoint = build_gitea_api_url(url, &["api", "v1", "admin", "actions", "runners", "registration-token"], &[])
        .map_err(|_| "instance_token_lookup_failed")?;
    let response = send_gitea_request(Method::POST, endpoint, admin_token, None).await
        .map_err(|_| "instance_token_lookup_failed")?;
    if !response.status().is_success() {
        return Err("instance_token_lookup_failed");
    }
    let actual = response.json::<Registration>().await.map_err(|_| "instance_token_lookup_failed")?;
    if actual.token.is_empty() || actual.token.as_bytes() != candidate.trim().as_bytes() {
        return Err("instance_token_mismatch");
    }
    Ok(())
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
    pub repo_full_name: String,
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

/// A positive, exact terminal receipt for the recorded job/Runner identity.
pub(crate) async fn gitea_job_finished(
    base: &str, token: &str, repo: &str, job_id: u64, runner_id: u64, runner_name: &str,
) -> Result<bool, String> {
    let (owner, repo) = repo.split_once('/').filter(|(o, r)| !o.is_empty() && !r.is_empty() && !r.contains('/'))
        .ok_or_else(|| "Gitea 作业缺少有效的仓库归属".to_string())?;
    let job_segment = job_id.to_string();
    let url = build_gitea_api_url(base, &["api", "v1", "repos", owner, repo, "actions", "jobs", &job_segment], &[])?;
    let body = gitea_request_bytes(Method::GET, url, token, None).await?;
    let value: serde_json::Value = serde_json::from_slice(&body).map_err(|err| err.to_string())?;
    Ok(matches_terminal_job(&value, job_id, runner_id, runner_name))
}

fn matches_terminal_job(value: &serde_json::Value, job_id: u64, runner_id: u64, runner_name: &str) -> bool {
    job_id > 0 && runner_id > 0 && !runner_name.trim().is_empty()
        && value["id"].as_u64() == Some(job_id)
        && value["runner_id"].as_u64() == Some(runner_id)
        && value["runner_name"].as_str() == Some(runner_name)
        && value["status"].as_str() == Some("completed")
        && matches!(value["conclusion"].as_str(), Some("success" | "failure" | "cancelled" | "canceled" | "skipped" | "timed_out"))
}

/// Bounded candidate lookup for a one-shot job that finished between snapshots.
pub(crate) async fn recent_actions_jobs(base: &str, token: &str) -> Result<Vec<GiteaActionJob>, String> {
    let query = [("limit", "50".into()), ("order", "desc".into())];
    let url = build_gitea_api_url(base, &["api", "v1", "admin", "actions", "jobs"], &query)?;
    let body = gitea_request_bytes(Method::GET, url, token, None).await?;
    parse_gitea_actions_page(&body)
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

#[cfg(test)]
pub async fn delete_gitea_runner(url: &str, token: &str, id: u64) -> Result<(), String> {
    let id_seg = id.to_string();
    let endpoint = build_gitea_api_url(
        url,
        &["api", "v1", "admin", "actions", "runners", &id_seg],
        &[],
    )?;
    gitea_request_bytes(Method::DELETE, endpoint, token, None).await?;
    Ok(())
}

/// Delete a Gitea runner treating HTTP 404 as already deleted (idempotent scale-down cleanup).
pub async fn delete_gitea_runner_if_exists(url: &str, token: &str, id: u64) -> Result<bool, String> {
    if url.trim().is_empty() || token.trim().is_empty() {
        return Ok(false);
    }
    let id_seg = id.to_string();
    let endpoint = build_gitea_api_url(
        url,
        &["api", "v1", "admin", "actions", "runners", &id_seg],
        &[],
    )?;
    let resp = send_gitea_request(Method::DELETE, endpoint, token, None).await?;
    let status = resp.status();
    if status.is_success() || status == StatusCode::NOT_FOUND {
        Ok(true)
    } else {
        let detail = resp.text().await.unwrap_or_default();
        Err(format!("Gitea 删除 Runner #{id} 返回 HTTP {status} {}", detail.trim()))
    }
}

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

/// Stop future claims, not proof that no older request is still in flight.
pub async fn pause_gitea_runner(url: &str, token: &str, runner: &GiteaRunner) -> Result<(), String> {
    if runner.disabled {
        return Ok(());
    }
    set_gitea_runner_disabled(url, token, runner.id, true).await
}

pub async fn set_gitea_runner_disabled(
    url: &str,
    token: &str,
    runner_id: u64,
    disabled: bool,
) -> Result<(), String> {
    let id_seg = runner_id.to_string();
    let endpoint = build_gitea_api_url(
        url,
        &["api", "v1", "admin", "actions", "runners", &id_seg],
        &[],
    )?;
    let payload = serde_json::json!({ "disabled": disabled });
    gitea_request_bytes(Method::PATCH, endpoint, token, Some(&payload)).await?;
    Ok(())
}

/// Extract `(owner, owner/repo)` from Gitea Actions job JSON (`repository.full_name`, `url`, or `html_url`).
fn extract_job_repo_scope(item: &serde_json::Value) -> (String, String) {
    if let Some(full) = item
        .get("repository")
        .and_then(|r| r.get("full_name"))
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| s.contains('/'))
    {
        let owner = full.split('/').next().unwrap_or("").to_string();
        return (owner, full.to_string());
    }
    for raw_url in ["url", "run_url"].iter().filter_map(|key| item.get(*key).and_then(|v| v.as_str())) {
        if let Ok(parsed) = Url::parse(raw_url) {
            if let Some(segs) = parsed.path_segments() {
                let segs: Vec<&str> = segs.filter(|s| !s.is_empty()).collect();
                if let Some(pos) = segs.windows(3).position(|w| w == ["api", "v1", "repos"]) {
                    if let (Some(&owner), Some(&repo)) = (segs.get(pos + 3), segs.get(pos + 4)) {
                        return (owner.to_string(), format!("{owner}/{repo}"));
                    }
                }
            }
        }
    }
    if let Some(html) = item.get("html_url").and_then(|v| v.as_str()) {
        if let Ok(parsed) = Url::parse(html) {
            if let Some(mut segs) = parsed.path_segments().map(|it| it.filter(|s| !s.is_empty())) {
                if let (Some(owner), Some(repo)) = (segs.next(), segs.next()) {
                    return (owner.to_string(), format!("{owner}/{repo}"));
                }
            }
        }
    }
    (String::new(), String::new())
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
        let (_owner, repo_full_name) = extract_job_repo_scope(item);
        jobs.push(GiteaActionJob {
            id,
            name,
            labels,
            status,
            runner_name,
            runner_id: item.get("runner_id").and_then(serde_json::Value::as_u64).filter(|id| *id > 0),
            repo_full_name,
        });
    }
    Ok(jobs)
}

pub const RUNNER_ENVIRONMENT: &str = include_str!("runner_environment.py");

/// Cloud transports run this wrapper in the same host execution environment as the daemon.
pub fn build_ephemeral_bootstrap_script(os: &str, arch: &str) -> String {
    if os == "windows" {
        format!(
            r#"$work = Join-Path $env:TEMP ("rm-runner-" + [guid]::NewGuid().ToString('N'))
@'
{RUNNER_ENVIRONMENT}
'@ | python - bootstrap {os} {arch} $work
exit $LASTEXITCODE
"#
        )
    } else {
        format!(
            r#"#!/usr/bin/env bash
set -euo pipefail
work="$(mktemp -d)"
exec python3 - bootstrap {os} {arch} "$work" <<'RM_ENVIRONMENT'
{RUNNER_ENVIRONMENT}
RM_ENVIRONMENT
"#
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn terminal_job_must_match_exact_recorded_runner_and_job() {
        let done = serde_json::json!({"id":1,"runner_id":2,"runner_name":"exact","status":"completed","conclusion":"success"});
        assert!(matches_terminal_job(&done, 1, 2, "exact"));
        assert!(!matches_terminal_job(&done, 1, 3, "exact"));
        assert!(!matches_terminal_job(&done, 1, 2, "other"));
        assert!(!matches_terminal_job(&done, 2, 2, "exact"));
        let mut active = done.clone();
        active["status"] = serde_json::json!("in_progress");
        assert!(!matches_terminal_job(&active, 1, 2, "exact"));
        active["status"] = serde_json::json!("completed");
        active["conclusion"] = serde_json::Value::Null;
        assert!(!matches_terminal_job(&active, 1, 2, "exact"));
    }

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
    async fn live_http_gitea_runner_list_pause_and_delete_roundtrip() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let patch_hits = std::sync::Arc::new(AtomicUsize::new(0));
        let delete_hits = std::sync::Arc::new(AtomicUsize::new(0));
        let p_clone = patch_hits.clone();
        let d_clone = delete_hits.clone();

        let (url, server) = spawn_mock_gitea_server(move |method, path| match (method, path) {
            ("GET", p) if p.contains("/admin/actions/runners") => (
                200,
                serde_json::json!({
                    "runners": [
                        {"id": 101, "name": "rm-runner-cnb-linux-x64-01-j1-alloc-a", "busy": false, "status": "offline", "disabled": false},
                        {"id": 102, "name": "rm-runner-cnb-linux-x64-01-j2-alloc-b", "busy": true, "status": "online", "disabled": true}
                    ]
                })
                .to_string(),
            ),
            ("PATCH", "/api/v1/admin/actions/runners/101") => {
                p_clone.fetch_add(1, Ordering::SeqCst);
                (200, r#"{"id":101,"disabled":true}"#.to_string())
            }
            ("DELETE", "/api/v1/admin/actions/runners/101") => {
                d_clone.fetch_add(1, Ordering::SeqCst);
                (204, String::new())
            }
            _ => (404, "{}".to_string()),
        })
        .await;

        let runners = list_gitea_runners(&url, "test-token").await.unwrap();
        assert_eq!(runners.len(), 2);

        pause_gitea_runner(&url, "test-token", &runners[0]).await.unwrap();
        assert_eq!(patch_hits.load(Ordering::SeqCst), 1);

        pause_gitea_runner(&url, "test-token", &runners[1]).await.unwrap();
        assert_eq!(patch_hits.load(Ordering::SeqCst), 1);

        delete_gitea_runner(&url, "test-token", 101).await.unwrap();
        assert_eq!(delete_hits.load(Ordering::SeqCst), 1);

        server.abort();
    }
}
