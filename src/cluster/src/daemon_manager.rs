//! Native local `act_runner` process manager.
//!
//! Registration tokens are passed directly to `act_runner register` in memory
//! and are never written to logs, `config.yaml`, or `runner:<id>` records.

use crate::gitea_client::RUNNER_ENVIRONMENT;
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
    Wake,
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

/// Canonical normalized Gitea instance URL via `url::Url` (RFC 3986 scheme/host lowercasing,
/// default port stripping, trailing slash normalization) used consistently across registration,
/// adoption, ownership verification, and cleanup obligation namespacing (R11/R12/A01).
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

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LocalRunnerIdentity {
    pub id: u64,
    pub name: String,
    pub address: String,
}

impl LocalRunnerIdentity {
    /// Returns true iff this local `.runner` identity belongs to the target Gitea instance URL
    /// and expected runner name (R11/R12 adoption & registration verification).
    pub fn matches_target(&self, expected_url: &str, expected_name: &str) -> bool {
        let target_url = normalize_gitea_url(expected_url);
        let local_url = normalize_gitea_url(&self.address);
        !target_url.is_empty()
            && !expected_name.trim().is_empty()
            && local_url == target_url
            && self.name == expected_name
    }

    /// Returns true iff this local `.runner` identity matches the exact external cleanup target
    /// `(gitea_runner_id, normalized_gitea_url, gitea_runner_name)` (R12).
    /// Fails closed when URL does not match so cross-instance same numeric IDs never collide.
    pub fn matches_cleanup(&self, expected_gid: u64, expected_url: &str, expected_name: &str) -> bool {
        if self.id != expected_gid {
            return false;
        }
        let target_url = normalize_gitea_url(expected_url);
        let local_url = normalize_gitea_url(&self.address);
        if target_url.is_empty() || local_url != target_url {
            return false;
        }
        if !expected_name.trim().is_empty() && self.name != expected_name.trim() {
            return false;
        }
        true
    }
}

/// Inspects local `.runner` identity file inside a specific work directory for verifiable
/// external registration identity (id, runner name, Gitea URL) (R11/R12).
pub fn inspect_local_runner_identity_in_dir(dir: &Path) -> Option<LocalRunnerIdentity> {
    let raw = std::fs::read_to_string(dir.join(".runner")).ok()?;
    let val: serde_json::Value = serde_json::from_str(&raw).ok()?;
    let id = val.get("id").and_then(|v| v.as_u64()).filter(|id| *id > 0)?;
    let name = val
        .get("name")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .trim()
        .to_string();
    let address = val
        .get("address")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .trim()
        .trim_end_matches('/')
        .to_string();
    Some(LocalRunnerIdentity { id, name, address })
}

pub fn inspect_local_runner_identity(runner_id: &str) -> Option<LocalRunnerIdentity> {
    inspect_local_runner_identity_in_dir(&runner_work_dir(runner_id))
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

/// A per-allocation host-side launch witness. The supervisor (not Cluster)
/// owns the lock while it owns the native child. Runner work files are not
/// used as exit proof; only this witness, written after observing child exit.
fn launch_dir(runner_id: &str) -> PathBuf {
    runner_work_dir(runner_id).with_extension("launch")
}

fn write_marker(dir: &Path, name: &str) -> std::io::Result<()> {
    let path = dir.join(name);
    match std::fs::OpenOptions::new().write(true).create_new(true).open(path) {
        Ok(file) => file.sync_all(),
        Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => Ok(()),
        Err(err) => Err(err),
    }
}

pub(crate) fn prepare_spawn_witness(runner_id: &str) -> std::io::Result<()> {
    let dir = launch_dir(runner_id);
    std::fs::create_dir_all(&dir)?;
    write_marker(&dir, "lock")
}

fn witness_exists(dir: &Path, name: &str) -> bool {
    dir.join(name).metadata().is_ok_and(|meta| meta.is_file())
}

pub(crate) fn spawn_was_fenced(runner_id: &str) -> bool {
    witness_exists(&launch_dir(runner_id), "never_started")
}

/// Recovery may fence only a launch that has not reached the native spawn
/// boundary. The original supervisor can no longer spawn after this.
pub(crate) fn fence_unstarted_launch(runner_id: &str) -> bool {
    let dir = launch_dir(runner_id);
    let Ok(lock) = std::fs::OpenOptions::new().read(true).write(true).open(dir.join("lock")) else { return false };
    if lock.try_lock().is_err() { return false; }
    match dir.join("entered").try_exists() {
        Ok(false) => write_marker(&dir, "never_started").is_ok(),
        Ok(true) => spawn_was_fenced(runner_id),
        Err(_) => false,
    }
}

pub(crate) async fn supervise_local_runner(
    runner_id: &str, executable: std::ffi::OsString, config: std::ffi::OsString,
) -> std::io::Result<()> {
    let dir = launch_dir(runner_id);
    let lock = std::fs::OpenOptions::new().read(true).write(true).open(dir.join("lock"))?;
    lock.lock()?;
    if dir.join("entered").try_exists()? || dir.join("never_started").try_exists()? {
        return Ok(());
    }
    if witness_exists(&dir, "stop_requested") {
        return write_marker(&dir, "never_started");
    }
    write_marker(&dir, "entered")?;
    let mut child = match Command::new(executable).args(["daemon", "-c"]).arg(config)
        .kill_on_drop(false).spawn() {
        Ok(child) => child,
        Err(err) => {
            write_marker(&dir, "never_started")?;
            return Err(err);
        }
    };
    let mut tick = tokio::time::interval(std::time::Duration::from_millis(200));
    loop {
        tokio::select! {
            status = child.wait() => {
                status?;
                // Keep this proof across supervisor exit and Cluster restart.
                return write_marker(&dir, "exited");
            }
            _ = tick.tick() => {
                if witness_exists(&dir, "stop_requested") {
                    let _ = child.start_kill();
                }
            }
        }
    }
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
                "--ephemeral",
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
    pub async fn start_daemon(
        &mut self,
        sdk: &AtelierDomain,
        runner_binary: &str,
        runner_id: &str,
        labels: &[String],
        platform: (&str, &str),
        event_tx: &UnboundedSender<DaemonEvent>,
    ) -> Result<(), String> {
        if let Some(child) = self.children.get_mut(runner_id) {
            if let Ok(Some(_)) = child.try_wait() {
                self.children.remove(runner_id);
            }
        }

        if self.children.contains_key(runner_id) {
            return Ok(());
        }
        let bin = std::fs::canonicalize(runner_binary).map_err(|e| e.to_string())?;
        let work_dir = runner_work_dir(runner_id);
        if !work_dir.join(".runner").exists() {
            return Err("本地 Runner 身份文件缺失".into());
        }
        let config_path = ensure_runner_config_vfs(sdk, runner_id, labels).await?;
        let environment = local_runner_environment(&work_dir, platform.0, platform.1).await?;

        let mut command = Command::new(std::env::current_exe().map_err(|e| e.to_string())?);
        if let Some(pythonpath) = environment.pythonpath {
            command.env("PYTHONPATH", pythonpath);
        }
        let mut child = command
            .args(["--supervise-local", runner_id]).arg(bin).arg(config_path)
            .env("RUNNERMELD_CLUSTER_RUNTIME_DIR", std::fs::canonicalize(work_dir.parent().and_then(Path::parent).ok_or("missing runtime root")?).map_err(|e| e.to_string())?)
            .env("PATH", environment.path)
            .env("RUNNERMELD_ENVIRONMENT", environment.profile)
            .current_dir(&work_dir)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            // Cluster shutdown is not authority to cancel a job.
            .kill_on_drop(false)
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
                let _ = tx.send(DaemonEvent::Wake);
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
    }

    pub fn has_exited(&mut self, runner_id: &str) -> bool {
        witness_exists(&launch_dir(runner_id), "exited")
    }

    pub fn forget_exited(&mut self, runner_id: &str) {
        if self.has_exited(runner_id) || spawn_was_fenced(runner_id) {
            self.children.remove(runner_id);
        }
    }

    pub async fn stop_and_confirm_exit(&mut self, runner_id: &str) -> bool {
        let dir = launch_dir(runner_id);
        if !witness_exists(&dir, "lock") || write_marker(&dir, "stop_requested").is_err() {
            return false;
        }
        if fence_unstarted_launch(runner_id) {
            return true;
        }
        for _ in 0..20 {
            if self.has_exited(runner_id) || spawn_was_fenced(runner_id) {
                return true;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        false
    }
}

fn dispatch_line(tx: &UnboundedSender<DaemonEvent>, runner_id: &str, line: String) {
    let trimmed = line.trim();
    if trimmed.is_empty() {
        return;
    }
    match classify_daemon_line(trimmed) {
        Some("started" | "finished") => {
            let _ = tx.send(DaemonEvent::Wake);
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

    #[test]
    fn fi15_local_runner_identity_verifies_id_name_and_normalized_url() {
        let dir = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("target")
            .join("test-tmp")
            .join(format!("runnermeld-fi15-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join(".runner"),
            r#"{"id":777,"name":"rm-runner-cnb-01","address":"https://git.curioforge.top/"}"#,
        )
        .unwrap();
        let ident = inspect_local_runner_identity_in_dir(&dir).unwrap();
        assert_eq!(ident.id, 777);
        assert_eq!(ident.name, "rm-runner-cnb-01");
        assert_eq!(ident.address, "https://git.curioforge.top");

        // Zero ID is rejected as invalid
        std::fs::write(dir.join(".runner"), r#"{"id":0,"name":"rm-bad"}"#).unwrap();
        assert!(inspect_local_runner_identity_in_dir(&dir).is_none());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
