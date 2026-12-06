//! Native local `act_runner` process manager.
//!
//! Registration tokens are passed directly to `act_runner register` in memory
//! and are never written to logs, `config.yaml`, or `runner:<id>` records.

use crate::gitea_client::{delete_gitea_runner_if_exists, RUNNER_ENVIRONMENT};
use atelier_sdk::AtelierDomain;
use serde::Deserialize;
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
    if labels
        .iter()
        .any(|label| label.split_once(':').is_some_and(|(_, executor)| executor != "host"))
    {
        return Err("运行器基础环境仅支持 host 执行器".into());
    }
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

/// On permanent runner scale-down/removal, delete the runner record from Gitea (if configured)
/// and remove the local `.runner` identity file ONLY after remote cleanup succeeds (or is unconfigured).
/// If remote deletion fails, preserves `.runner` so the numeric Gitea ID remains recoverable for retry.
pub async fn cleanup_permanent_runner_identity(
    gitea_url: &str,
    admin_api_token: &str,
    runner_id: &str,
) -> Result<Option<u64>, String> {
    let mut deleted_id = None;
    if let Some(gid) = read_gitea_runner_numeric_id(runner_id) {
        if delete_gitea_runner_if_exists(gitea_url, admin_api_token, gid).await? {
            deleted_id = Some(gid);
        }
    }
    let _ = tokio::fs::remove_file(runner_work_dir(runner_id).join(".runner")).await;
    Ok(deleted_id)
}

#[derive(Deserialize)]
struct RunnerEnvironment {
    path: String,
    pythonpath: Option<String>,
    profile: String,
}

async fn local_runner_environment(work: &Path, os: &str, arch: &str) -> Result<RunnerEnvironment, String> {
    let python = if cfg!(windows) { "python" } else { "python3" };
    let mut child = Command::new(python)
        .args(["-", "prepare", os, arch])
        .arg(work.join("environment"))
        .current_dir(work)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .map_err(|e| format!("启动运行器环境检查失败: {e}"))?;
    child
        .stdin
        .take()
        .unwrap()
        .write_all(RUNNER_ENVIRONMENT.as_bytes())
        .await
        .map_err(|e| format!("写入运行器环境脚本失败: {e}"))?;
    let output = child
        .wait_with_output()
        .await
        .map_err(|e| format!("运行器环境检查失败: {e}"))?;
    if !output.status.success() {
        return Err(String::from_utf8_lossy(&output.stderr).trim().to_owned());
    }
    serde_json::from_slice(&output.stdout).map_err(|e| format!("无法读取运行器环境检查结果: {e}"))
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
        platform: (&str, &str),
        should_run: bool,
        event_tx: &UnboundedSender<DaemonEvent>,
    ) -> Result<(), String> {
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
                return Ok(());
            }
            let config_path = ensure_runner_config_vfs(sdk, runner_id, labels).await?;
            let environment = local_runner_environment(&work_dir, platform.0, platform.1).await?;

            let mut command = Command::new(bin);
            if let Some(pythonpath) = environment.pythonpath {
                command.env("PYTHONPATH", pythonpath);
            }
            let mut child = command
                .args(["daemon", "-c", &config_path])
                .env("PATH", environment.path)
                .env("RUNNERMELD_ENVIRONMENT", environment.profile)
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
