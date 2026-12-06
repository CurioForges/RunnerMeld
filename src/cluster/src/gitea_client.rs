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
    pub name: String,
    pub labels: Vec<String>,
    #[allow(dead_code)]
    pub status: String,
    pub runner_name: Option<String>,
}

impl GiteaActionJob {
    pub fn matches_runner(&self, labels: &[String]) -> bool {
        !self.labels.is_empty()
            && self
                .labels
                .iter()
                .all(|label| labels.iter().any(|candidate| candidate.eq_ignore_ascii_case(label)))
    }
}

#[derive(Deserialize)]
pub struct GiteaRunner {
    pub id: u64,
    pub name: String,
    pub busy: bool,
    #[serde(default)]
    pub status: String,
    disabled: bool,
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
    let url = format!("{}/api/v1/admin/actions/runners/{}", url.trim().trim_end_matches('/'), runner.id);
    gitea_actions_request(
        &url,
        token.trim(),
        &["--request", "PATCH", "--header", "Content-Type: application/json", "--data", r#"{"disabled":true}"#],
    )
    .await?;
    Ok(())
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
        });
    }
    Ok(jobs)
}

/// Build an ephemeral `act_runner --ephemeral` bootstrap script for cloud compute targets.
/// Reads `RM_ENDPOINT`, `RM_TOKEN`, `RM_LABELS`, and `RM_INSTANCE_NAME` from environment.
pub fn build_ephemeral_bootstrap_script(os: &str, arch: &str) -> String {
    let os_l = os.to_ascii_lowercase();
    let arch_l = arch.to_ascii_lowercase();
    if os_l == "windows" {
        return r#"$ErrorActionPreference = 'Stop'
$ver = '0.2.13'
$work = Join-Path $env:TEMP ("rm-runner-" + [guid]::NewGuid().ToString('N').Substring(0,8))
New-Item -ItemType Directory -Force -Path $work | Out-Null
Set-Location $work
$bin = Join-Path $work 'act_runner.exe'
$url = "https://dl.gitea.com/act_runner/$ver/act_runner-$ver-windows-amd64.exe"
$ok = $false
for ($i = 1; $i -le 3; $i++) {
  try {
    Invoke-WebRequest -Uri $url -OutFile $bin -TimeoutSec 180
    $ok = $true
    break
  } catch {
    Write-Warning "Download attempt $i failed: $_"
    if ($i -lt 3) { Start-Sleep -Seconds 5 }
  }
}
if (-not $ok) { throw "Failed to download act_runner after 3 attempts" }
$labelsHost = (($env:RM_LABELS -split ',') | ForEach-Object { "$($_.Trim()):host" }) -join ','
& $bin register --no-interactive --instance $env:RM_ENDPOINT --token $env:RM_TOKEN --name $env:RM_INSTANCE_NAME --labels $labelsHost --ephemeral
& $bin daemon
"#
        .to_string();
    }
    let dl_os = if os_l == "macos" { "darwin" } else { "linux" };
    let _ = arch_l;
    format!(
        r#"#!/usr/bin/env bash
set -euo pipefail
VER="0.2.13"
WORK="$(mktemp -d /tmp/rm-runner-XXXXXX)"
cd "$WORK"
BIN="$WORK/act_runner"
ARCH="$(uname -m)"
if [ "$ARCH" = "arm64" ] || [ "$ARCH" = "aarch64" ]; then DL_ARCH="arm64"; else DL_ARCH="amd64"; fi
echo "[runnermeld] host=$(uname -s)/$ARCH -> act_runner-$VER-{dl_os}-$DL_ARCH"
curl -fsSL --retry 3 --retry-delay 3 --connect-timeout 20 --max-time 180 "https://dl.gitea.com/act_runner/$VER/act_runner-$VER-{dl_os}-$DL_ARCH" -o "$BIN"
chmod +x "$BIN"
LABELS_HOST="$(echo "$RM_LABELS" | tr ',' '\n' | sed 's/^[[:space:]]*//;s/[[:space:]]*$//' | grep -v '^$' | sed 's/$/:host/' | paste -sd ',' -)"
"$BIN" register --no-interactive --instance "$RM_ENDPOINT" --token "$RM_TOKEN" --name "$RM_INSTANCE_NAME" --labels "$LABELS_HOST" --ephemeral
"$BIN" daemon
"#
    )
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
