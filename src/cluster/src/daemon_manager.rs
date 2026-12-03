//! Native `act_runner` process manager.
//!
//! Registration tokens are passed directly to `act_runner register` in memory
//! and are never written to logs, `config.yaml`, or `runner:<id>` records.

use atelier_sdk::AtelierDomain;
use std::{
    collections::HashMap,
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
        return Ok(Vec::new());
    }
    let url = match status_filter {
        Some(st) if !st.is_empty() => format!("{base}/api/v1/admin/actions/jobs?status={st}&limit=50"),
        _ => format!("{base}/api/v1/admin/actions/jobs?limit=50"),
    };
    let mut child = Command::new("curl")
        .args(["-sS", "--max-time", "12", "-K", "-", &url])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| format!("启动 curl 查询 Gitea 队列失败: {e}"))?;
    if let Some(mut stdin) = child.stdin.take() {
        let cfg = format!("header = \"Authorization: token {token}\"\nheader = \"Accept: application/json\"\n");
        let _ = stdin.write_all(cfg.as_bytes()).await;
    }
    let out = child
        .wait_with_output()
        .await
        .map_err(|e| format!("等待 curl 查询 Gitea 队列失败: {e}"))?;
    if !out.status.success() {
        return Err(format!("curl 查询 Gitea 队列失败: {}", String::from_utf8_lossy(&out.stderr).trim()));
    }
    let parsed: serde_json::Value = serde_json::from_slice(&out.stdout)
        .map_err(|e| format!("解析 Gitea 队列 JSON 失败: {e}"))?;
    let arr = parsed
        .get("jobs")
        .and_then(|v| v.as_array())
        .or_else(|| parsed.as_array())
        .cloned()
        .unwrap_or_default();
    let mut jobs = Vec::new();
    for item in arr {
        let Some(id) = item.get("id").and_then(|v| v.as_u64()) else {
            continue;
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
        jobs.push(GiteaActionJob { id, name, labels, status });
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
}
