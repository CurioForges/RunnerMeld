//! Native `act_runner` process manager.
//!
//! Registration tokens are passed directly to `act_runner register` in memory
//! and are never written to logs, `config.yaml`, or `runner:<id>` records.

use atelier_sdk::AtelierDomain;
use serde::Deserialize;
use std::{
    collections::{HashMap, HashSet},
    path::{Path, PathBuf},
    process::Stdio,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    process::{Child, Command},
    sync::mpsc::UnboundedSender,
};

#[derive(Clone, Debug)]
pub enum DaemonEvent {
    TaskStarted { runner_id: String, line: String },
    TaskFinished { runner_id: String, line: String },
    LogLine { runner_id: String, line: String },
}

pub fn classify_daemon_line(line: &str) -> Option<&'static str> {
    let lower = line.to_ascii_lowercase();
    if lower.contains("job succeeded")
        || lower.contains("job failed")
        || lower.contains("failed to run task")
        || lower.contains("is finished")
        || lower.contains("finished with")
        || lower.contains("result=success")
        || lower.contains("result=failure")
        || lower.contains("result=cancelled")
        || lower.contains("close reporter")
        || (lower.contains("task ") && lower.contains("finished"))
    {
        return Some("finished");
    }
    if lower.contains("repo is ")
        || lower.contains("run set up job")
        || (lower.contains("task ") && (lower.contains("started") || lower.contains("executing") || lower.contains("picked")))
    {
        return Some("started");
    }
    None
}

/// Resolve an isolated per-runner working directory for `.runner` identity files.
pub fn runner_work_dir(runner_id: &str) -> PathBuf {
    let base = std::env::var_os("RUNNERMELD_CLUSTER_RUNTIME_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| std::env::temp_dir().join("runnermeld-cluster"));
    base.join("runners").join(runner_id)
}

/// Render a minimal non-secret `act_runner` config YAML and store it via C4 `vfs://`.
pub async fn ensure_runner_config_vfs(
    sdk: &AtelierDomain,
    runner_id: &str,
    labels: &[String],
) -> Result<String, String> {
    let formatted_labels: Vec<String> = labels
        .iter()
        .map(|l| {
            if l.contains(':') {
                format!("    - \"{l}\"")
            } else {
                format!("    - \"{l}:host\"")
            }
        })
        .collect();
    let yaml = format!(
        "log:\n  level: debug\nrunner:\n  file: .runner\n  capacity: 1\n  fetch_interval: 10s\n  fetch_timeout: 15s\n  labels:\n{}\ncache:\n  enabled: false\n",
        formatted_labels.join("\n")
    );
    let vpath = format!("vfs://runners/{runner_id}/config.yaml");
    let meta = sdk
        .write_vfs(&vpath, yaml.as_bytes())
        .await
        .map_err(|e| format!("写入 C4 运行器配置失败: {e}"))?;
    meta.get("physical_path")
        .and_then(|v| v.as_str())
        .map(ToString::to_string)
        .ok_or_else(|| "内核未返回配置文件 physical_path".to_string())
}

/// Read numeric Gitea runner ID from `.runner` identity file if present.
pub fn read_gitea_runner_numeric_id(runner_id: &str) -> Option<u64> {
    let raw = std::fs::read_to_string(runner_work_dir(runner_id).join(".runner")).ok()?;
    let val: serde_json::Value = serde_json::from_str(&raw).ok()?;
    val.get("id").and_then(|v| v.as_u64()).filter(|id| *id > 0)
}

/// On permanent runner scale-down/removal, optionally delete the runner record from Gitea
/// via `DELETE /api/v1/admin/actions/runners/{id}` (token passed via stdin `-K -`, never in argv)
/// and clean up the local `.runner` identity file.
pub async fn cleanup_permanent_runner_identity(
    gitea_url: &str,
    admin_api_token: &str,
    runner_id: &str,
) -> Result<Option<u64>, String> {
    let numeric_id = read_gitea_runner_numeric_id(runner_id);
    let token = admin_api_token.trim();
    let base = gitea_url.trim().trim_end_matches('/');

    let mut deleted_id = None;
    if !token.is_empty() && !base.is_empty() {
        if let Some(gid) = numeric_id {
            let url = format!("{base}/api/v1/admin/actions/runners/{gid}");
            let null_sink = if cfg!(windows) { "NUL" } else { "/dev/null" };
            let mut child = Command::new("curl")
                .args(["-sS", "-o", null_sink, "-w", "%{http_code}", "-X", "DELETE", "-K", "-", &url])
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .map_err(|e| format!("启动 curl 清理远端 Runner 失败: {e}"))?;
            if let Some(mut stdin) = child.stdin.take() {
                let cfg_line = format!("header = \"Authorization: token {token}\"\n");
                let _ = stdin.write_all(cfg_line.as_bytes()).await;
            }
            let out = child
                .wait_with_output()
                .await
                .map_err(|e| format!("等待 curl 清理远端 Runner 失败: {e}"))?;
            let code = String::from_utf8_lossy(&out.stdout).trim().to_string();
            if code.starts_with('2') || code == "404" {
                deleted_id = Some(gid);
            } else {
                let stderr = String::from_utf8_lossy(&out.stderr).trim().to_string();
                return Err(format!("Gitea 删除 Runner #{gid} 返回 HTTP {code} {stderr}"));
            }
        }
    }

    let _ = tokio::fs::remove_file(runner_work_dir(runner_id).join(".runner")).await;
    Ok(deleted_id)
}

/// Minimal Gitea Actions job summary from `GET /api/v1/admin/actions/jobs`.
#[derive(Clone, Debug)]
pub struct GiteaActionJob {
    pub id: u64,
    pub name: String,
    pub labels: Vec<String>,
    pub status: String,
    pub runner_name: Option<String>,
}

impl GiteaActionJob {
    pub fn matches_runner(&self, labels: &[String]) -> bool {
        !self.labels.is_empty()
            && self.labels.iter().all(|label| labels.iter().any(|candidate| candidate.eq_ignore_ascii_case(label)))
    }
}

/// Query Gitea global Actions jobs via `GET /api/v1/admin/actions/jobs` using `admin_api_token`
/// passed strictly on stdin (`curl -K -`), never on the command line or in logs.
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

#[derive(Deserialize)]
pub struct GiteaRunner {
    pub id: u64,
    pub name: String,
    pub busy: bool,
    #[serde(default)]
    pub status: String,
    disabled: bool,
}

pub async fn delete_gitea_runner(url: &str, token: &str, id: u64) -> Result<(), String> {
    let url = format!("{}/api/v1/admin/actions/runners/{id}", url.trim().trim_end_matches('/'));
    gitea_actions_request(&url, token.trim(), &["--request", "DELETE"]).await?;
    Ok(())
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
        &url, token.trim(),
        &["--request", "PATCH", "--header", "Content-Type: application/json", "--data", r#"{"disabled":true}"#],
    ).await?;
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
        let runner_name = item.get("runner_name").and_then(|v| v.as_str())
            .filter(|name| !name.is_empty())
            .map(str::to_owned);
        jobs.push(GiteaActionJob { id, name, labels, status, runner_name });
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

pub struct DaemonManager {
    children: HashMap<String, Child>,
}

impl DaemonManager {
    pub fn new() -> Self {
        Self {
            children: HashMap::new(),
        }
    }

    pub async fn register_native(
        &self,
        sdk: &AtelierDomain,
        runner_binary: &str,
        gitea_url: &str,
        runner_id: &str,
        gitea_runner_name: &str,
        labels: &[String],
        registration_token: &str,
    ) -> Result<(), String> {
        let token = registration_token.trim();
        if token.is_empty() {
            return Err("native 模式需要提供非空的 Gitea Runner 注册令牌".to_string());
        }
        let bin = Path::new(runner_binary);
        if !bin.exists() {
            return Err(format!("未找到原生运行器可执行文件: {runner_binary}"));
        }

        let work_dir = runner_work_dir(runner_id);
        tokio::fs::create_dir_all(&work_dir)
            .await
            .map_err(|e| format!("创建隔离工作目录失败: {e}"))?;

        let config_path = ensure_runner_config_vfs(sdk, runner_id, labels).await?;
        let labels_csv = labels
            .iter()
            .map(|l| if l.contains(':') { l.clone() } else { format!("{l}:host") })
            .collect::<Vec<_>>()
            .join(",");

        let output = Command::new(bin)
            .args([
                "register",
                "--no-interactive",
                "--instance",
                gitea_url,
                "--token",
                token,
                "--name",
                gitea_runner_name,
                "--labels",
                &labels_csv,
                "-c",
                &config_path,
            ])
            .current_dir(&work_dir)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .output()
            .await
            .map_err(|e| format!("启动 act_runner register 失败: {e}"))?;

        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            return Err(format!(
                "act_runner register 返回非零退出码 ({:?}): {}",
                output.status.code(),
                stderr.trim()
            ));
        }
        Ok(())
    }

    /// Reconcile a single runner's live `act_runner daemon` child process.
    pub async fn sync_daemon(
        &mut self,
        sdk: &AtelierDomain,
        runner_binary: &str,
        runner_id: &str,
        labels: &[String],
        should_run: bool,
        event_tx: &UnboundedSender<DaemonEvent>,
    ) -> Result<(), String> {
        // Reap if previously exited
        if let Some(child) = self.children.get_mut(runner_id) {
            if let Ok(Some(_)) = child.try_wait() {
                self.children.remove(runner_id);
            }
        }

        if should_run {
            if self.children.contains_key(runner_id) {
                return Ok(());
            }
            let bin = Path::new(runner_binary);
            if !bin.exists() {
                return Err(format!("未找到原生运行器可执行文件: {runner_binary}"));
            }
            let work_dir = runner_work_dir(runner_id);
            if !work_dir.join(".runner").exists() {
                // Skip spawning native daemon for runners that were registered in mock mode without a .runner file
                return Ok(());
            }
            let config_path = ensure_runner_config_vfs(sdk, runner_id, labels).await?;

            let mut child = Command::new(bin)
                .args(["daemon", "-c", &config_path])
                .current_dir(&work_dir)
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .kill_on_drop(true)
                .spawn()
                .map_err(|e| format!("拉起 act_runner daemon 失败: {e}"))?;

            if let Some(stdout) = child.stdout.take() {
                let tx = event_tx.clone();
                let rid = runner_id.to_string();
                tokio::spawn(async move {
                    let mut lines = BufReader::new(stdout).lines();
                    while let Ok(Some(line)) = lines.next_line().await {
                        dispatch_line(&tx, &rid, line);
                    }
                });
            }
            if let Some(stderr) = child.stderr.take() {
                let tx = event_tx.clone();
                let rid = runner_id.to_string();
                tokio::spawn(async move {
                    let mut lines = BufReader::new(stderr).lines();
                    while let Ok(Some(line)) = lines.next_line().await {
                        dispatch_line(&tx, &rid, line);
                    }
                });
            }

            self.children.insert(runner_id.to_string(), child);
            tokio::time::sleep(std::time::Duration::from_millis(150)).await;
            Ok(())
        } else {
            self.stop_daemon(runner_id).await;
            Ok(())
        }
    }

    pub async fn stop_daemon(&mut self, runner_id: &str) {
        if let Some(mut child) = self.children.remove(runner_id) {
            let _ = child.kill().await;
            let _ = child.wait().await;
        }
    }

    pub async fn stop_all(&mut self) {
        let ids: Vec<String> = self.children.keys().cloned().collect();
        for id in ids {
            self.stop_daemon(&id).await;
        }
    }
}

fn dispatch_line(tx: &UnboundedSender<DaemonEvent>, runner_id: &str, line: String) {
    let trimmed = line.trim();
    if trimmed.is_empty() {
        return;
    }
    match classify_daemon_line(trimmed) {
        Some("started") => {
            let _ = tx.send(DaemonEvent::TaskStarted {
                runner_id: runner_id.to_string(),
                line: trimmed.to_string(),
            });
        }
        Some("finished") => {
            let _ = tx.send(DaemonEvent::TaskFinished {
                runner_id: runner_id.to_string(),
                line: trimmed.to_string(),
            });
        }
        _ => {
            let lower = trimmed.to_ascii_lowercase();
            if lower.contains("task")
                || lower.contains("job")
                || lower.contains("error")
                || lower.contains("warn")
                || lower.contains("runner")
            {
                let _ = tx.send(DaemonEvent::LogLine {
                    runner_id: runner_id.to_string(),
                    line: trimmed.to_string(),
                });
            }
        }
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
        ]}"#).unwrap();
        assert_eq!(jobs[0].runner_name.as_deref(), Some("rm-runner-j135"));
        assert!(jobs[1].runner_name.is_none());
    }

    #[test]
    fn runner_work_dir_isolates_per_runner_id() {
        let d1 = runner_work_dir("runner-a");
        let d2 = runner_work_dir("runner-b");
        assert_ne!(d1, d2);
        assert!(d1.ends_with("runner-a"));
    }

    #[test]
    fn classifies_act_runner_task_lifecycle_lines() {
        assert_eq!(
            classify_daemon_line(r#"level=info msg="task 42 repo is Atelier/RunnerMeld""#),
            Some("started")
        );
        assert_eq!(
            classify_daemon_line(r#"level=info msg="🏁  Job succeeded""#),
            Some("finished")
        );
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
                // Inject duplicate ID=50 to simulate pagination drift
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

        // Pausing an enabled runner sends PATCH
        pause_gitea_runner(&url, "test-token", &runners[0]).await.unwrap();
        assert_eq!(patch_hits.load(Ordering::SeqCst), 1);

        // Pausing an already-disabled runner is a no-op
        pause_gitea_runner(&url, "test-token", &runners[1]).await.unwrap();
        assert_eq!(patch_hits.load(Ordering::SeqCst), 1);

        // Deleting a retired runner sends DELETE
        delete_gitea_runner(&url, "test-token", 101).await.unwrap();
        assert_eq!(delete_hits.load(Ordering::SeqCst), 1);

        server.abort();
    }
}
