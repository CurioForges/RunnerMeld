//! Gitea Actions Admin API client and ephemeral cloud runner bootstrap builder.
//!
//! All admin tokens are passed strictly via stdin (`curl -K -`), never on the
//! command line, in environment variables, or in kernel logs.

use serde::Deserialize;
use std::{collections::HashSet, process::Stdio};
use tokio::{io::AsyncWriteExt, process::Command};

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
    pub owner: String,
    pub repo_full_name: String,
}

impl GiteaActionJob {
    #[allow(dead_code)]
    pub fn matches_runner(&self, labels: &[String]) -> bool {
        !self.labels.is_empty()
            && self
                .labels
                .iter()
                .all(|label| labels.iter().any(|candidate| candidate.eq_ignore_ascii_case(label)))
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
}

/// Query Gitea global Actions jobs via `GET /api/v1/admin/actions/jobs` with full pagination.
pub async fn list_gitea_actions_jobs(
    gitea_url: &str,
    admin_api_token: &str,
    status_filter: Option<&str>,
) -> Result<Vec<GiteaActionJob>, String> {
    let base = gitea_url.trim().trim_end_matches('/');
    let token = admin_api_token.trim();
    if base.is_empty() || token.is_empty() {
        return Err("Gitea 地址或管理令牌未配置".to_string());
    }
    let status = match status_filter {
        Some(st) if !st.is_empty() => format!("&status={st}"),
        _ => String::new(),
    };
    const PAGE_SIZE: usize = 50;
    let mut jobs = Vec::new();
    let mut ids = HashSet::new();
    let mut page = 1;
    loop {
        let url = format!("{base}/api/v1/admin/actions/jobs?limit={PAGE_SIZE}&page={page}{status}");
        let page_jobs = list_gitea_actions_page(&url, token).await?;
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

async fn list_gitea_actions_page(url: &str, token: &str) -> Result<Vec<GiteaActionJob>, String> {
    let body = gitea_actions_request(url, token, &[]).await?;
    parse_gitea_actions_page(&body)
}

async fn gitea_actions_request(url: &str, token: &str, args: &[&str]) -> Result<Vec<u8>, String> {
    let mut child = Command::new("curl")
        .args(["-sS", "--fail", "--max-time", "12", "-K", "-"])
        .args(args)
        .arg(url)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| format!("启动 Gitea Actions 请求失败: {e}"))?;
    if let Some(mut stdin) = child.stdin.take() {
        let cfg = format!("header = \"Authorization: token {token}\"\nheader = \"Accept: application/json\"\n");
        let _ = stdin.write_all(cfg.as_bytes()).await;
    }
    let out = child
        .wait_with_output()
        .await
        .map_err(|e| format!("等待 Gitea Actions 请求失败: {e}"))?;
    if !out.status.success() {
        return Err(format!("Gitea Actions 请求失败: {}", String::from_utf8_lossy(&out.stderr).trim()));
    }
    Ok(out.stdout)
}

pub async fn delete_gitea_runner(url: &str, token: &str, id: u64) -> Result<(), String> {
    let url = format!("{}/api/v1/admin/actions/runners/{id}", url.trim().trim_end_matches('/'));
    gitea_actions_request(&url, token.trim(), &["--request", "DELETE"]).await?;
    Ok(())
}

/// Delete a Gitea runner treating HTTP 404 as already deleted (idempotent scale-down cleanup).
pub async fn delete_gitea_runner_if_exists(url: &str, token: &str, id: u64) -> Result<bool, String> {
    let base = url.trim().trim_end_matches('/');
    let tok = token.trim();
    if base.is_empty() || tok.is_empty() {
        return Ok(false);
    }
    let endpoint = format!("{base}/api/v1/admin/actions/runners/{id}");
    let null_sink = if cfg!(windows) { "NUL" } else { "/dev/null" };
    let mut child = Command::new("curl")
        .args(["-sS", "-o", null_sink, "-w", "%{http_code}", "-X", "DELETE", "-K", "-", &endpoint])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| format!("启动 curl 清理远端 Runner 失败: {e}"))?;
    if let Some(mut stdin) = child.stdin.take() {
        let cfg_line = format!("header = \"Authorization: token {tok}\"\n");
        let _ = stdin.write_all(cfg_line.as_bytes()).await;
    }
    let out = child
        .wait_with_output()
        .await
        .map_err(|e| format!("等待 curl 清理远端 Runner 失败: {e}"))?;
    let code = String::from_utf8_lossy(&out.stdout).trim().to_string();
    if code.starts_with('2') || code == "404" {
        Ok(true)
    } else {
        let stderr = String::from_utf8_lossy(&out.stderr).trim().to_string();
        Err(format!("Gitea 删除 Runner #{id} 返回 HTTP {code} {stderr}"))
    }
}

pub async fn list_gitea_runners(url: &str, token: &str) -> Result<Vec<GiteaRunner>, String> {
    #[derive(Deserialize)]
    struct Runners {
        runners: Vec<GiteaRunner>,
    }

    const PAGE_SIZE: usize = 50;
    let base = url.trim().trim_end_matches('/');
    let mut runners = Vec::new();
    let mut ids = HashSet::new();
    for page in 1.. {
        let url = format!("{base}/api/v1/admin/actions/runners?limit={PAGE_SIZE}&page={page}");
        let body = gitea_actions_request(&url, token.trim(), &[]).await?;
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

/// Stop this registered runner from receiving new work. Gitea lets its current task finish.
pub async fn pause_gitea_runner(url: &str, token: &str, runner: &GiteaRunner) -> Result<(), String> {
    if runner.disabled {
        return Ok(());
    }
    set_gitea_runner_disabled(url, token, runner.id, true).await
}

/// Re-enable a paused registered runner so Gitea can assign new jobs to it (A01 local on-demand start).
pub async fn resume_gitea_runner(url: &str, token: &str, runner: &GiteaRunner) -> Result<(), String> {
    if !runner.disabled {
        return Ok(());
    }
    set_gitea_runner_disabled(url, token, runner.id, false).await
}

pub async fn set_gitea_runner_disabled(
    url: &str,
    token: &str,
    runner_id: u64,
    disabled: bool,
) -> Result<(), String> {
    let url = format!("{}/api/v1/admin/actions/runners/{runner_id}", url.trim().trim_end_matches('/'));
    let payload = if disabled {
        r#"{"disabled":true}"#
    } else {
        r#"{"disabled":false}"#
    };
    gitea_actions_request(
        &url,
        token.trim(),
        &["--request", "PATCH", "--header", "Content-Type: application/json", "--data", payload],
    )
    .await?;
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
    if let Some(url) = item.get("url").and_then(|v| v.as_str()) {
        if let Some((_, rest)) = url.split_once("/api/v1/repos/") {
            let mut parts = rest.split('/');
            if let (Some(owner), Some(repo)) = (parts.next(), parts.next()) {
                if !owner.is_empty() && !repo.is_empty() {
                    return (owner.to_string(), format!("{owner}/{repo}"));
                }
            }
        }
    }
    if let Some(html) = item.get("html_url").and_then(|v| v.as_str()) {
        if let Some((_, rest)) = html.split_once("://") {
            let mut parts = rest.split('/').skip(1);
            if let (Some(owner), Some(repo)) = (parts.next(), parts.next()) {
                if !owner.is_empty() && !repo.is_empty() {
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
        let (owner, repo_full_name) = extract_job_repo_scope(item);
        jobs.push(GiteaActionJob {
            id,
            name,
            labels,
            status,
            runner_name,
            owner,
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
