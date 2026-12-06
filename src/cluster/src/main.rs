//! RunnerMeld `cluster` domain (Rust + packaged `atelier-sdk` 0.0.4).
//!
//! Owns logical Runner registration records, daemon availability states, and
//! execution session allocation ledgers in `store_cluster`. Reads provider specs
//! directly from `store_provider_*` via `kernel.storage` — zero state replicas
//! and zero secondary scheduling.

mod daemon_manager;
mod reconciler;

use atelier_sdk::{AtelierDomain, DomainExecutionFailed, DomainRequestError};
use chrono::Utc;
use daemon_manager::{
    build_ephemeral_bootstrap_script, cleanup_permanent_runner_identity, delete_gitea_runner,
    list_gitea_actions_jobs, list_gitea_runners, pause_gitea_runner, runner_work_dir, DaemonEvent,
    DaemonManager, GiteaActionJob, GiteaRunner,
};
use reconciler::{
    build_settings_schema, normalize_arch, normalize_os, parse_runner_index, reconcile_runners,
    redacted_config_json, validate_config_update, ClusterConfig, RunnerRecord, SharedPoolSnapshot,
    SpecSupply,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::Duration,
};
use tokio::sync::{
    mpsc::{unbounded_channel, UnboundedReceiver, UnboundedSender},
    Mutex,
};
use uuid::Uuid;

fn now_iso() -> String {
    Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

fn fail(code: &str, message: impl Into<String>, retryable: bool) -> DomainExecutionFailed {
    DomainExecutionFailed(json!({
        "error": {
            "code": code,
            "message": message.into(),
            "retryable": retryable,
            "details": {}
        }
    }))
}

const UNCERTAIN_CREATE_GRACE_SECS: i64 = 120;

fn create_failure_cooldown(error: &DomainRequestError) -> Duration {
    if error.status == "execution_failed" && error.data["error"]["retryable"].as_bool() == Some(true) {
        Duration::from_secs(15)
    } else {
        Duration::from_secs(600)
    }
}

/// Returns true when a `create_resource` error cannot prove the provider never created a remote instance
/// (e.g. local timeout, transport drop, or provider explicitly reporting an uncertain state).
fn is_uncertain_create_error(error: &DomainRequestError) -> bool {
    if error.status == "execution_failed" {
        return error.data["error"]["code"].as_str() == Some("uncertain");
    }
    true
}

/// Guards against Gitea `in_progress` pagination drift: if the unique ephemeral runner is still
/// reported as `busy` by Gitea, do NOT treat the missing job ID in a paginated snapshot as finished.
fn runner_confirms_job_still_busy(
    registered_name: Option<&str>,
    runners_by_name: &HashMap<&str, &GiteaRunner>,
) -> bool {
    registered_name
        .and_then(|name| runners_by_name.get(name))
        .is_some_and(|runner| runner.busy)
}

/// Detects an ephemeral cloud runner that registered, executed an ultra-short job (< poll interval),
/// and already exited (`status == "offline"` and `!busy`) while queued demand still exists.
fn ephemeral_runner_already_retired(
    registered_name: &str,
    runners_by_name: &HashMap<&str, &GiteaRunner>,
) -> bool {
    runners_by_name
        .get(registered_name)
        .is_some_and(|runner| !runner.busy && runner.status.eq_ignore_ascii_case("offline"))
}

fn extract_rows(val: &Value) -> Vec<Value> {
    let raw = val
        .get("records")
        .or_else(|| val.get("rows"))
        .or_else(|| val.get("items"))
        .and_then(Value::as_array);
    let Some(arr) = raw else { return Vec::new() };
    arr.iter()
        .filter_map(|item| {
            if let Some(d) = item.get("data").filter(|d| d.is_object()) {
                Some(d.clone())
            } else if item.is_object() {
                Some(item.clone())
            } else {
                None
            }
        })
        .collect()
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct AllocationRecord {
    allocation_id: String,
    runner_id: String,
    provider_id: String,
    spec_id: String,
    resource_id: Option<String>,
    #[serde(default)]
    gitea_job_id: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    gitea_runner_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    assigned_gitea_job_id: Option<u64>,
    create_op_id: String,
    release_op_id: Option<String>,
    session_phase: String,
    started_at: String,
    finished_at: Option<String>,
}

impl AllocationRecord {
    fn owns_retired_runner(&self, runner: &GiteaRunner) -> bool {
        self.provider_id != "provider_local"
            && self.session_phase == "closed"
            && self.gitea_job_id.is_some()
            && self.gitea_runner_name.as_deref() == Some(runner.name.as_str())
    }

    fn registered_runner_name(&self, runner: Option<&RunnerRecord>) -> Option<String> {
        if let Some(name) = &self.gitea_runner_name {
            return Some(name.clone());
        }
        // Allocations created before the unique name was persisted used this format.
        let job_id = self.gitea_job_id?;
        let runner = runner?;
        Some(format!("{}-j{job_id}", runner.gitea_runner_name))
    }

    fn finished_assignment(&self, running_job_ids: &HashSet<u64>) -> Option<u64> {
        self.assigned_gitea_job_id
            .filter(|job_id| !running_job_ids.contains(job_id))
    }

    fn is_uncertain_expired(&self, now: chrono::DateTime<Utc>, grace_secs: i64) -> bool {
        chrono::DateTime::parse_from_rfc3339(&self.started_at)
            .map(|started| (now - started.with_timezone(&Utc)).num_seconds() >= grace_secs)
            .unwrap_or(true)
    }
}

#[cfg(test)]
mod allocation_tests {
    use super::*;

    #[test]
    fn cleanup_requires_exact_persisted_cloud_registration_and_closed_allocation() {
        let mut allocation: AllocationRecord = serde_json::from_value(json!({
            "allocation_id": "alloc-test",
            "runner_id": "runner-cnb-linux-x64-01",
            "provider_id": "provider_cnb",
            "spec_id": "linux-x64",
            "resource_id": "cnb-test",
            "gitea_job_id": 135,
            "gitea_runner_name": "rm-runner-cnb-linux-x64-01-j135-alloc-test",
            "create_op_id": "op-cr-alloc-test",
            "session_phase": "closed",
            "started_at": "2026-12-04T06:00:00Z",
        })).unwrap();
        let runner = |name| serde_json::from_value::<GiteaRunner>(json!({
            "id": 10, "name": name, "busy": false, "status": "offline", "disabled": false,
        })).unwrap();
        let matching = runner("rm-runner-cnb-linux-x64-01-j135-alloc-test");
        assert!(allocation.owns_retired_runner(&matching));
        assert!(!allocation.owns_retired_runner(&runner("debian")));
        assert!(!allocation.owns_retired_runner(&runner("rm-other-j135-alloc-test")));
        allocation.session_phase = "releasing".into();
        assert!(!allocation.owns_retired_runner(&matching));
        allocation.session_phase = "closed".into();
        allocation.provider_id = "provider_local".into();
        assert!(!allocation.owns_retired_runner(&matching));
        allocation.provider_id = "provider_cnb".into();
        allocation.gitea_runner_name = None;
        assert!(!allocation.owns_retired_runner(&matching));
    }

    #[test]
    fn transient_provider_failure_returns_to_matching_after_a_short_cooldown() {
        let failure = |status: &str, data| DomainRequestError {
            status: status.into(),
            data,
            message_id: None,
        };
        assert_eq!(
            create_failure_cooldown(&failure("execution_failed", json!({"error": {"retryable": true}}))),
            Duration::from_secs(15),
        );
        assert_eq!(
            create_failure_cooldown(&failure("execution_failed", json!({"error": {"retryable": false}}))),
            Duration::from_secs(600),
        );
        assert_eq!(
            create_failure_cooldown(&failure("local_timeout", json!({"submitted": true}))),
            Duration::from_secs(600),
        );
    }

    #[test]
    fn demand_completion_cannot_end_a_different_gitea_assignment() {
        let mut allocation: AllocationRecord = serde_json::from_value(json!({
            "allocation_id": "alloc-test",
            "runner_id": "runner-cnb-linux-x64-01",
            "provider_id": "provider_cnb",
            "spec_id": "linux-x64",
            "resource_id": "cnb-test",
            "gitea_job_id": 135,
            "create_op_id": "op-cr-alloc-test",
            "session_phase": "executing",
            "started_at": "2026-12-04T06:00:00Z",
        })).unwrap();
        assert_eq!(allocation.finished_assignment(&HashSet::new()), None);

        allocation.gitea_runner_name = Some("rm-runner-cnb-linux-x64-01-j135-alloc-test".into());
        allocation.assigned_gitea_job_id = Some(128);
        let recovered: AllocationRecord = serde_json::from_value(serde_json::to_value(allocation).unwrap()).unwrap();
        assert_eq!(recovered.finished_assignment(&HashSet::from([128])), None);
        assert_eq!(recovered.finished_assignment(&HashSet::from([135])), Some(128));
    }

    #[test]
    fn create_error_classification_separates_definitive_rejections_from_uncertain_failures() {
        let err = |status: &str, data| DomainRequestError {
            status: status.into(),
            data,
            message_id: None,
        };
        // Explicit provider rejections never created a remote instance
        assert!(!is_uncertain_create_error(&err(
            "execution_failed",
            json!({"error": {"code": "quota_exceeded", "retryable": false}}),
        )));
        assert!(!is_uncertain_create_error(&err(
            "execution_failed",
            json!({"error": {"code": "provider_error", "retryable": true}}),
        )));
        // Provider-reported uncertain or transport/timeout errors may have created a remote instance
        assert!(is_uncertain_create_error(&err(
            "execution_failed",
            json!({"error": {"code": "uncertain", "retryable": true}}),
        )));
        assert!(is_uncertain_create_error(&err(
            "local_timeout",
            json!({"submitted": true}),
        )));
        assert!(is_uncertain_create_error(&err("transport_closed", json!({}))));
    }

    #[test]
    fn uncertain_allocation_respects_grace_window_before_closing() {
        let base = chrono::DateTime::parse_from_rfc3339("2026-12-06T12:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let alloc: AllocationRecord = serde_json::from_value(json!({
            "allocation_id": "alloc-uncertain",
            "runner_id": "runner-cnb-linux-x64-01",
            "provider_id": "provider_cnb",
            "spec_id": "linux-x64",
            "resource_id": null,
            "gitea_job_id": 201,
            "create_op_id": "op-cr-alloc-uncertain",
            "session_phase": "uncertain",
            "started_at": "2026-12-06T12:00:00Z",
        }))
        .unwrap();
        // Still within 120s grace window (0s, 1s, 119s) -> must NOT close prematurely
        assert!(!alloc.is_uncertain_expired(base, UNCERTAIN_CREATE_GRACE_SECS));
        assert!(!alloc.is_uncertain_expired(
            base + chrono::Duration::seconds(1),
            UNCERTAIN_CREATE_GRACE_SECS
        ));
        assert!(!alloc.is_uncertain_expired(
            base + chrono::Duration::seconds(119),
            UNCERTAIN_CREATE_GRACE_SECS
        ));
        // At/after 120s grace window -> safe to close if provider still has no resource
        assert!(alloc.is_uncertain_expired(
            base + chrono::Duration::seconds(120),
            UNCERTAIN_CREATE_GRACE_SECS
        ));
        assert!(alloc.is_uncertain_expired(
            base + chrono::Duration::seconds(300),
            UNCERTAIN_CREATE_GRACE_SECS
        ));
    }

    #[test]
    fn busy_gitea_runner_blocks_false_completion_on_pagination_drift() {
        let busy_runner: GiteaRunner = serde_json::from_value(json!({
            "id": 11,
            "name": "rm-runner-cnb-linux-x64-01-j135-alloc-a",
            "busy": true,
            "status": "online",
            "disabled": false,
        }))
        .unwrap();
        let idle_runner: GiteaRunner = serde_json::from_value(json!({
            "id": 12,
            "name": "rm-runner-cnb-linux-x64-01-j136-alloc-b",
            "busy": false,
            "status": "offline",
            "disabled": false,
        }))
        .unwrap();
        let map = HashMap::from([
            (busy_runner.name.as_str(), &busy_runner),
            (idle_runner.name.as_str(), &idle_runner),
        ]);
        // Busy runner -> must NOT release even if job was missed in paginated in_progress list
        assert!(runner_confirms_job_still_busy(Some(busy_runner.name.as_str()), &map));
        // Offline non-busy or deleted runner -> safe to release
        assert!(!runner_confirms_job_still_busy(Some(idle_runner.name.as_str()), &map));
        assert!(!runner_confirms_job_still_busy(Some("rm-deleted-runner"), &map));
        assert!(!runner_confirms_job_still_busy(None, &map));
    }

    #[test]
    fn ultra_short_job_ephemeral_runner_is_detected_as_retired_only_after_registration() {
        let online_runner: GiteaRunner = serde_json::from_value(json!({
            "id": 21,
            "name": "rm-runner-cnb-linux-x64-01-j201-alloc-a",
            "busy": false,
            "status": "online",
            "disabled": false,
        }))
        .unwrap();
        let retired_runner: GiteaRunner = serde_json::from_value(json!({
            "id": 22,
            "name": "rm-runner-cnb-linux-x64-01-j202-alloc-b",
            "busy": false,
            "status": "offline",
            "disabled": false,
        }))
        .unwrap();
        let busy_offline_edge: GiteaRunner = serde_json::from_value(json!({
            "id": 23,
            "name": "rm-runner-cnb-linux-x64-01-j203-alloc-c",
            "busy": true,
            "status": "offline",
            "disabled": false,
        }))
        .unwrap();
        let map = HashMap::from([
            (online_runner.name.as_str(), &online_runner),
            (retired_runner.name.as_str(), &retired_runner),
            (busy_offline_edge.name.as_str(), &busy_offline_edge),
        ]);
        // Not yet registered in Gitea -> still booting, must NOT treat as retired
        assert!(!ephemeral_runner_already_retired("rm-booting-runner", &map));
        // Online waiting for job -> must NOT treat as retired
        assert!(!ephemeral_runner_already_retired(online_runner.name.as_str(), &map));
        // Still busy -> must NOT treat as retired
        assert!(!ephemeral_runner_already_retired(busy_offline_edge.name.as_str(), &map));
        // Registered and already offline & not busy -> ephemeral job finished in < poll interval
        assert!(ephemeral_runner_already_retired(retired_runner.name.as_str(), &map));
    }
}

struct ClusterState {
    config: ClusterConfig,
    runners: HashMap<String, RunnerRecord>,
    allocations: HashMap<String, AllocationRecord>,
    op_dedup: HashMap<String, Value>,
    failed_job_cooldowns: HashMap<(u64, String), tokio::time::Instant>,
    daemons: DaemonManager,
}

struct ClusterService {
    sdk: AtelierDomain,
    state: Mutex<ClusterState>,
    reconcile_lock: Mutex<()>,
    daemon_tx: UnboundedSender<DaemonEvent>,
}

impl ClusterService {
    fn new(sdk: AtelierDomain) -> (Self, UnboundedReceiver<DaemonEvent>) {
        let (daemon_tx, daemon_rx) = unbounded_channel();
        (
            Self {
                sdk,
                state: Mutex::new(ClusterState {
                    config: ClusterConfig::default(),
                    runners: HashMap::new(),
                    allocations: HashMap::new(),
                    op_dedup: HashMap::new(),
                    failed_job_cooldowns: HashMap::new(),
                    daemons: DaemonManager::new(),
                }),
                reconcile_lock: Mutex::new(()),
                daemon_tx,
            },
            daemon_rx,
        )
    }

    async fn bootstrap(&self) -> Result<(), DomainRequestError> {
        let mut st = self.state.lock().await;

        if let Ok(res) = self.sdk.storage_query(json!({ "record_id": "global" })).await {
            if let Some(first) = extract_rows(&res).into_iter().next() {
                if let Ok(cfg) = serde_json::from_value::<ClusterConfig>(first) {
                    st.config = cfg;
                }
            }
        }

        // Kernel's storage filter is exact-match. Load each outstanding phase without history.
        for phase in ["requesting", "waiting_capacity", "executing", "uncertain", "releasing"] {
            let res = self.sdk.storage_query(json!({
                "category": "allocation",
                "filter": { "session_phase": phase },
                "limit": u32::MAX,
            })).await?;
            for row in extract_rows(&res) {
                if let Ok(alloc) = serde_json::from_value::<AllocationRecord>(row) {
                    st.allocations.insert(alloc.allocation_id.clone(), alloc);
                }
            }
        }

        if let Ok(res) = self.sdk.storage_query(json!({ "category": "runner", "limit": 500 })).await {
            for row in extract_rows(&res) {
                if let Ok(mut rec) = serde_json::from_value::<RunnerRecord>(row) {
                    let active_cloud_job = rec.provider_id != "provider_local"
                        && rec.active_allocation_id.as_ref()
                            .and_then(|id| st.allocations.get(id))
                            .is_some_and(|allocation| allocation.gitea_job_id.is_some()
                                && !matches!(allocation.session_phase.as_str(), "releasing" | "uncertain"));
                    // A cloud job can outlive Cluster. Keep its binding until Gitea can be queried.
                    if !active_cloud_job && matches!(
                        rec.daemon_state.as_str(),
                        "online_idle" | "online_busy" | "starting" | "draining"
                    ) {
                        rec.daemon_state = "offline".to_string();
                        rec.active_allocation_id = None;
                    }
                    st.runners.insert(rec.runner_id.clone(), rec);
                }
            }
        }

        if let Ok(res) = self.sdk.storage_query(json!({ "category": "op_dedup", "limit": 500 })).await {
            for row in extract_rows(&res) {
                if let (Some(op_id), Some(result)) = (
                    row.get("operation_id").and_then(Value::as_str),
                    row.get("result"),
                ) {
                    st.op_dedup.insert(op_id.to_string(), result.clone());
                }
            }
        }

        let _ = self.persist_meta_locked(&st).await;
        let _ = self
            .sdk
            .storage_insert("global", "config", json!(st.config), true)
            .await;
        Ok(())
    }

    async fn persist_meta_locked(&self, st: &ClusterState) -> Result<(), DomainExecutionFailed> {
        let meta = json!({
            "cluster_status": "ready",
            "gitea_url": st.config.gitea_url,
            "updated_at": now_iso(),
        });
        self.sdk
            .storage_insert("state", "cluster_meta", meta, true)
            .await
            .map_err(|e| fail("storage_error", e.to_string(), true))?;
        Ok(())
    }

    async fn notify_changed(&self, category: &str, record_id: Option<&str>) {
        let _ = self
            .sdk
            .notify(
                "info",
                &format!("cluster {category} updated"),
                "StateChanged",
                json!({ "category": category, "record_id": record_id }),
            )
            .await;
    }

    async fn register_settings_with_ui(&self) {
        if self
            .sdk
            .request(
                "web.register_settings_schema",
                "RegisterSettingsSchema",
                json!({}),
                build_settings_schema(),
                Some(Duration::from_secs(3)),
            )
            .await
            .is_ok()
        {
            let _ = self
                .sdk
                .log("INFO", "Registered cluster settings schema with web host", json!({}))
                .await;
        }
    }

    /// Read authoritative supply status & shared concurrency pools directly from each active `store_provider_*` table.
    async fn read_live_supply(
        &self,
    ) -> (
        HashSet<String>,
        HashMap<(String, String), SpecSupply>,
        HashMap<(String, String), SharedPoolSnapshot>,
    ) {
        let mut active_set = HashSet::new();
        let mut supply_map = HashMap::new();
        let mut shared_pools = HashMap::new();
        let Ok(rt) = self.sdk.query_runtime(json!({})).await else {
            return (active_set, supply_map, shared_pools);
        };

        let mut active_providers = Vec::new();
        if let Some(arr) = rt.get("domains").and_then(Value::as_array) {
            for item in arr {
                let did = item
                    .get("domain_id")
                    .or_else(|| item.get("domain"))
                    .and_then(Value::as_str)
                    .unwrap_or("");
                let status = item
                    .get("status")
                    .or_else(|| item.get("state"))
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_lowercase();
                if did.starts_with("provider_") && status == "active" {
                    active_providers.push(did.to_string());
                }
            }
        } else if let Some(obj) = rt.get("domains").and_then(Value::as_object) {
            for (did, item) in obj {
                let status = item
                    .get("status")
                    .or_else(|| item.get("state"))
                    .and_then(Value::as_str)
                    .or_else(|| item.as_str())
                    .unwrap_or("")
                    .to_lowercase();
                if did.starts_with("provider_") && status == "active" {
                    active_providers.push(did.clone());
                }
            }
        }

        for pid in active_providers {
            active_set.insert(pid.clone());
            let mut meta_ok = false;
            let mut display_name = pid.clone();
            let mut spec_to_pool: HashMap<String, String> = HashMap::new();

            if let Ok(res) = self
                .sdk
                .storage_query(json!({ "domain": pid, "record_id": "state" }))
                .await
            {
                if let Some(m) = extract_rows(&res).first() {
                    meta_ok = m.get("enabled").and_then(Value::as_bool).unwrap_or(false)
                        && m.get("status").and_then(Value::as_str).unwrap_or("") != "disabled";
                    if let Some(dn) = m.get("display_name").and_then(Value::as_str) {
                        if !dn.trim().is_empty() {
                            display_name = dn.trim().to_string();
                        }
                    }
                    if let Some(arr) = m.get("shared_pools").and_then(Value::as_array) {
                        for pval in arr {
                            if let Ok(pool) = serde_json::from_value::<SharedPoolSnapshot>(pval.clone()) {
                                for s in &pool.spec_ids {
                                    spec_to_pool.insert(s.clone(), pool.pool_id.clone());
                                }
                                shared_pools.insert((pid.clone(), pool.pool_id.clone()), pool);
                            }
                        }
                    }
                }
            }

            if let Ok(res) = self
                .sdk
                .storage_query(json!({ "domain": pid, "category": "spec", "limit": 200 }))
                .await
            {
                for spec in extract_rows(&res) {
                    let Some(sid) = spec.get("spec_id").and_then(Value::as_str) else {
                        continue;
                    };
                    let os = spec.get("os").and_then(Value::as_str).unwrap_or("");
                    let arch = spec.get("arch").and_then(Value::as_str).unwrap_or("");
                    let gpu = spec
                        .get("hardware")
                        .and_then(|h| h.get("gpu"))
                        .and_then(Value::as_str)
                        .map(ToString::to_string);
                    let pool_id = spec
                        .get("pool_id")
                        .and_then(Value::as_str)
                        .map(ToString::to_string)
                        .or_else(|| spec_to_pool.get(sid).cloned());
                    supply_map.insert(
                        (pid.clone(), sid.to_string()),
                        SpecSupply {
                            provider_id: pid.clone(),
                            provider_display_name: display_name.clone(),
                            spec_id: sid.to_string(),
                            os: normalize_os(os, sid),
                            arch: normalize_arch(arch, sid),
                            gpu,
                            provider_enabled: meta_ok,
                            spec_enabled: spec.get("enabled").and_then(Value::as_bool).unwrap_or(false),
                            allocatable: spec.get("allocatable").and_then(Value::as_bool).unwrap_or(false),
                            supply_stage: spec
                                .get("supply_stage")
                                .and_then(Value::as_str)
                                .unwrap_or("blocked")
                                .to_string(),
                            allocatable_reason: spec
                                .get("allocatable_reason")
                                .and_then(Value::as_str)
                                .map(ToString::to_string),
                            capacity: spec.get("capacity").and_then(Value::as_u64).unwrap_or(0) as usize,
                            active_count: spec.get("active_count").and_then(Value::as_u64).unwrap_or(0) as usize,
                            pool_id,
                        },
                    );
                }
            }
        }

        (active_set, supply_map, shared_pools)
    }

    async fn run_reconcile(&self) -> Result<Value, DomainExecutionFailed> {
        let _reconcile_guard = self.reconcile_lock.lock().await;
        let (active_providers, supply, shared_pools) = self.read_live_supply().await;
        let now = now_iso();

        // Phase 1: Plan auto-creates, scale-downs, and state transitions
        let (to_create, to_remove, initial_changed, native_mode, runner_bin, gitea_url, default_token) = {
            let mut st = self.state.lock().await;
            let cfg_snap = st.config.clone();
            let outcome = reconcile_runners(
                &mut st.runners,
                &active_providers,
                &supply,
                &shared_pools,
                &cfg_snap,
                &now,
            );
            (
                outcome.to_create,
                outcome.to_remove,
                outcome.changed,
                cfg_snap.runner_mode == "native",
                cfg_snap.runner_binary,
                cfg_snap.gitea_url,
                cfg_snap.default_registration_token,
            )
        };

        // Phase 2: Register newly derived logical runners outside the state lock
        // Only `provider_local` registers & hosts a persistent local `act_runner` on this machine;
        // cloud providers execute via on-demand ephemeral cloud `act_runner --ephemeral` instances.
        let mut created_records: Vec<RunnerRecord> = Vec::new();
        for mut rec in to_create {
            let is_local = rec.provider_id == "provider_local";
            if native_mode && is_local {
                let already_has_identity = runner_work_dir(&rec.runner_id).join(".runner").exists();
                if already_has_identity {
                    rec.registration_state = "registered".to_string();
                    rec.last_error = None;
                } else if default_token.trim().is_empty() {
                    rec.registration_state = "unregistered".to_string();
                    rec.daemon_state = "offline".to_string();
                    rec.matrix_state = "offline".to_string();
                    rec.constrained_reason = Some("缺少默认 Gitea 注册令牌".to_string());
                    rec.last_error = Some("请在 Cluster 设置中配置默认 Gitea 注册令牌".to_string());
                } else {
                    let tmp_mgr = DaemonManager::new();
                    match tmp_mgr
                        .register_native(
                            &self.sdk,
                            &runner_bin,
                            &gitea_url,
                            &rec.runner_id,
                            &rec.gitea_runner_name,
                            &rec.labels,
                            &default_token,
                        )
                        .await
                    {
                        Ok(()) => {
                            rec.registration_state = "registered".to_string();
                            rec.last_error = None;
                            let _ = self
                                .sdk
                                .log(
                                    "INFO",
                                    &format!("Auto-registered local runner {} ({}/{})", rec.runner_id, rec.provider_id, rec.spec_id),
                                    json!({}),
                                )
                                .await;
                        }
                        Err(err_msg) => {
                            rec.registration_state = "failed".to_string();
                            rec.daemon_state = "error".to_string();
                            rec.matrix_state = "offline".to_string();
                            rec.constrained_reason = Some("自动注册失败".to_string());
                            rec.last_error = Some(err_msg.clone());
                            let _ = self
                                .sdk
                                .log("WARN", &format!("Auto-register {} failed: {err_msg}", rec.runner_id), json!({}))
                                .await;
                        }
                    }
                }
            } else {
                rec.registration_state = "registered".to_string();
            }
            created_records.push(rec);
        }

        // Phase 3: Commit created/removed runners, evaluate final states, and sync daemons
        let (changed_vec, removed_ids, hard_stop_allocations, total, online, admin_token_for_cleanup) = {
            let mut st = self.state.lock().await;
            let mut changed_ids: HashSet<String> = initial_changed.into_iter().collect();
            let mut removed_ids: Vec<String> = Vec::new();

            for rec in created_records {
                if !st.runners.contains_key(&rec.runner_id) {
                    changed_ids.insert(rec.runner_id.clone());
                    st.runners.insert(rec.runner_id.clone(), rec);
                }
            }

            for rid in &to_remove {
                if let Some(r) = st.runners.get(rid) {
                    if r.active_allocation_id.is_some() || r.daemon_state == "online_busy" {
                        continue;
                    }
                }
                st.daemons.stop_daemon(rid).await;
                let _ = self
                    .sdk
                    .storage_delete(json!({ "record_id": format!("runner:{rid}") }))
                    .await;
                if st.runners.remove(rid).is_some() {
                    removed_ids.push(rid.clone());
                    changed_ids.remove(rid);
                }
            }

            let cfg_snap = st.config.clone();
            let admin_tok = cfg_snap.admin_api_token.clone();
            let pass2 = reconcile_runners(
                &mut st.runners,
                &active_providers,
                &supply,
                &shared_pools,
                &cfg_snap,
                &now,
            );
            for rid in pass2.changed {
                changed_ids.insert(rid);
            }
            let hard_stop_allocations = pass2.hard_stop_allocations;

            if native_mode {
                let runner_list: Vec<(String, Vec<String>, bool)> = st
                    .runners
                    .values()
                    .map(|r| {
                        let should_run = r.provider_id == "provider_local"
                            && matches!(
                                r.daemon_state.as_str(),
                                "online_idle" | "online_busy" | "starting" | "draining"
                            );
                        (r.runner_id.clone(), r.labels.clone(), should_run)
                    })
                    .collect();
                for (rid, labels, should_run) in runner_list {
                    if let Err(err_msg) = st
                        .daemons
                        .sync_daemon(&self.sdk, &runner_bin, &rid, &labels, should_run, &self.daemon_tx)
                        .await
                    {
                        if let Some(rec) = st.runners.get_mut(&rid) {
                            rec.daemon_state = "error".to_string();
                            rec.matrix_state = "offline".to_string();
                            rec.constrained_reason = Some("守护进程启动失败".to_string());
                            rec.last_error = Some(err_msg);
                            rec.updated_at = now.clone();
                            changed_ids.insert(rid);
                        }
                    }
                }
            } else {
                st.daemons.stop_all().await;
            }

            for rid in &changed_ids {
                if let Some(rec) = st.runners.get(rid) {
                    self.sdk
                        .storage_insert(&format!("runner:{rid}"), "runner", json!(rec), true)
                        .await
                        .map_err(|e| fail("storage_error", e.to_string(), true))?;
                }
            }
            let total = st.runners.len();
            let online = st
                .runners
                .values()
                .filter(|r| matches!(r.matrix_state.as_str(), "idle" | "busy"))
                .count();
            let mut changed_vec: Vec<String> = changed_ids.into_iter().collect();
            changed_vec.sort();
            (changed_vec, removed_ids, hard_stop_allocations, total, online, admin_tok)
        };

        // Immediately release in-flight compute allocations for runners that hit a provider `hard_limit`.
        for (rid, alloc_id) in &hard_stop_allocations {
            self.force_release_hard_stop_allocation(rid, alloc_id).await;
        }

        // Clean up remote Gitea runner records & local `.runner` files for permanently scaled-down runners
        for rid in &removed_ids {
            match cleanup_permanent_runner_identity(&gitea_url, &admin_token_for_cleanup, rid).await {
                Ok(Some(gid)) => {
                    let _ = self
                        .sdk
                        .log("INFO", &format!("Removed scaled-down runner {rid} from Gitea (id={gid})"), json!({}))
                        .await;
                }
                Ok(None) => {}
                Err(e) => {
                    let _ = self
                        .sdk
                        .log("WARN", &format!("Remote Gitea cleanup for {rid} failed: {e}"), json!({}))
                        .await;
                }
            }
        }

        if !changed_vec.is_empty() || !removed_ids.is_empty() {
            self.notify_changed("runner", None).await;
        }

        Ok(json!({
            "reconciled": true,
            "total_runners": total,
            "online_runners": online,
            "changed_runners": changed_vec,
            "observed_at": now,
        }))
    }

    async fn get_config(&self) -> Value {
        let st = self.state.lock().await;
        json!({ "values": redacted_config_json(&st.config) })
    }

    async fn lookup_op_dedup_locked(&self, st: &mut ClusterState, op_id: &str) -> Option<Value> {
        if op_id.is_empty() {
            return None;
        }
        if let Some(cached) = st.op_dedup.get(op_id) {
            return Some(cached.clone());
        }
        let res = self
            .sdk
            .storage_query(json!({ "record_id": format!("op:{op_id}"), "limit": 1 }))
            .await
            .ok()?;
        let row = extract_rows(&res).into_iter().next()?;
        let result = row.get("result")?.clone();
        st.op_dedup.insert(op_id.to_string(), result.clone());
        Some(result)
    }

    async fn set_config(&self, data: Value) -> Result<Value, DomainExecutionFailed> {
        let op_id = data.get("operation_id").and_then(Value::as_str).unwrap_or("").to_string();
        let values = data.get("values").unwrap_or(&data);

        let (result, mode_changed) = {
            let mut st = self.state.lock().await;
            if let Some(cached) = self.lookup_op_dedup_locked(&mut st, &op_id).await {
                return Ok(cached);
            }
            let prev_mode = st.config.runner_mode.clone();
            let next_cfg = validate_config_update(&st.config, values)
                .map_err(|e| fail("invalid_request", e, false))?;
            let mode_changed = prev_mode != next_cfg.runner_mode;
            st.config = next_cfg;
            self.sdk
                .storage_insert("global", "config", json!(st.config), true)
                .await
                .map_err(|e| fail("storage_error", e.to_string(), true))?;
            self.persist_meta_locked(&st).await?;

            let out = json!({ "updated": true, "values": redacted_config_json(&st.config) });
            if !op_id.is_empty() {
                st.op_dedup.insert(op_id.clone(), out.clone());
                let _ = self
                    .sdk
                    .storage_insert(
                        &format!("op:{op_id}"),
                        "op_dedup",
                        json!({ "operation_id": op_id, "action": "set_config", "result": out, "updated_at": now_iso() }),
                        true,
                    )
                    .await;
            }
            (out, mode_changed)
        };

        if mode_changed {
            let _ = self.run_reconcile().await;
        }
        self.notify_changed("cluster_meta", Some("state")).await;
        Ok(result)
    }

    async fn register_runner(&self, data: Value) -> Result<Value, DomainExecutionFailed> {
        let op_id = data.get("operation_id").and_then(Value::as_str).unwrap_or("").trim().to_string();
        let provider_id = data.get("provider_id").and_then(Value::as_str).unwrap_or("").trim().to_string();
        let spec_id = data.get("spec_id").and_then(Value::as_str).unwrap_or("").trim().to_string();
        let explicit_token = data
            .get("registration_token")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string();

        if !provider_id.starts_with("provider_") || spec_id.is_empty() {
            return Err(fail("invalid_request", "必须指定合法的 provider_id 与 spec_id", false));
        }

        // Verify target spec exists in authoritative store_provider_<id>
        let spec_check = self
            .sdk
            .storage_query(json!({ "domain": provider_id, "record_id": format!("spec:{spec_id}") }))
            .await
            .map_err(|e| fail("provider_unavailable", e.to_string(), true))?;
        if extract_rows(&spec_check).is_empty() {
            return Err(fail(
                "not_found",
                format!("厂商 '{provider_id}' 中不存在规格 '{spec_id}'"),
                false,
            ));
        }

        let labels: Vec<String> = data
            .get("labels")
            .and_then(Value::as_array)
            .map(|a| {
                a.iter()
                    .filter_map(Value::as_str)
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .collect()
            })
            .unwrap_or_default();
        if labels.is_empty() {
            return Err(fail("invalid_request", "至少需要提供一个 Gitea 标签", false));
        }

        let raw_runners = data
            .get("runners")
            .and_then(Value::as_array)
            .ok_or_else(|| fail("invalid_request", "runners 必须为非空数组", false))?;
        if raw_runners.is_empty() {
            return Err(fail("invalid_request", "runners 不能为空", false));
        }
        let admin_enabled = data.get("admin_enabled").and_then(Value::as_bool).unwrap_or(true);

        let created_ids = {
            let mut st = self.state.lock().await;
            if let Some(cached) = self.lookup_op_dedup_locked(&mut st, &op_id).await {
                return Ok(cached);
            }

            let acquire_timeout = data
                .get("acquire_timeout_seconds")
                .and_then(Value::as_u64)
                .unwrap_or(st.config.default_acquire_timeout_seconds);
            let max_exec = data
                .get("max_exec_seconds")
                .and_then(Value::as_u64)
                .unwrap_or(st.config.default_max_exec_seconds);

            let mut to_insert = Vec::new();
            for item in raw_runners {
                let rid = item
                    .get("runner_id")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .trim()
                    .to_string();
                if rid.is_empty() {
                    return Err(fail("invalid_request", "每个 runner 必须包含非空 runner_id", false));
                }
                if st.runners.contains_key(&rid) {
                    return Err(fail("conflict", format!("逻辑 Runner '{rid}' 已存在"), false));
                }
                let display_name = item
                    .get("display_name")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .unwrap_or(&rid)
                    .to_string();
                to_insert.push(RunnerRecord {
                    runner_id: rid.clone(),
                    provider_id: provider_id.clone(),
                    spec_id: spec_id.clone(),
                    display_name,
                    gitea_runner_name: format!("rm-{rid}"),
                    labels: labels.clone(),
                    admin_enabled,
                    registration_state: "registered".to_string(),
                    daemon_state: "offline".to_string(),
                    matrix_state: "offline".to_string(),
                    constrained_reason: None,
                    os: normalize_os("", &spec_id),
                    arch: normalize_arch("", &spec_id),
                    index: parse_runner_index(&rid).unwrap_or(1),
                    pool_id: None,
                    managed: true,
                    acquire_timeout_seconds: acquire_timeout,
                    max_exec_seconds: max_exec,
                    active_allocation_id: None,
                    last_error: None,
                    updated_at: now_iso(),
                });
            }

            let native_mode = st.config.runner_mode == "native";
            let runner_bin = st.config.runner_binary.clone();
            let gitea_url = st.config.gitea_url.clone();
            let effective_token = if !explicit_token.is_empty() {
                explicit_token.clone()
            } else {
                st.config.default_registration_token.clone()
            };
            if native_mode && effective_token.is_empty() {
                return Err(fail(
                    "invalid_request",
                    "native 模式需要提供 Gitea Runner 注册令牌（可在注册弹窗填写，或在 cluster 设置中配置默认注册令牌）",
                    false,
                ));
            }

            let mut ids = Vec::new();
            for rec in to_insert {
                if native_mode {
                    st.daemons
                        .register_native(
                            &self.sdk,
                            &runner_bin,
                            &gitea_url,
                            &rec.runner_id,
                            &rec.gitea_runner_name,
                            &rec.labels,
                            &effective_token,
                        )
                        .await
                        .map_err(|e| fail("provider_error", e, false))?;
                }
                self.sdk
                    .storage_insert(&format!("runner:{}", rec.runner_id), "runner", json!(rec), true)
                    .await
                    .map_err(|e| fail("storage_error", e.to_string(), true))?;
                ids.push(rec.runner_id.clone());
                st.runners.insert(rec.runner_id.clone(), rec);
            }

            let out = json!({ "registered": true, "runner_ids": ids });
            if !op_id.is_empty() {
                st.op_dedup.insert(op_id.clone(), out.clone());
                let _ = self
                    .sdk
                    .storage_insert(
                        &format!("op:{op_id}"),
                        "op_dedup",
                        json!({ "operation_id": op_id, "action": "register_runner", "result": out, "updated_at": now_iso() }),
                        true,
                    )
                    .await;
            }
            ids
        };

        let _ = self.run_reconcile().await;
        self.notify_changed("runner", None).await;
        Ok(json!({ "registered": true, "runner_ids": created_ids }))
    }

    async fn update_runner(&self, data: Value) -> Result<Value, DomainExecutionFailed> {
        let rid = data.get("runner_id").and_then(Value::as_str).unwrap_or("").trim().to_string();
        if rid.is_empty() {
            return Err(fail("invalid_request", "update_runner 必须提供 runner_id", false));
        }
        if data.get("provider_id").is_some() || data.get("spec_id").is_some() {
            return Err(fail("invalid_request", "逻辑 Runner 的 (provider_id, spec_id) 静态绑定不可更改", false));
        }

        let updated = {
            let mut st = self.state.lock().await;
            let rec = st
                .runners
                .get_mut(&rid)
                .ok_or_else(|| fail("not_found", format!("未找到逻辑 Runner '{rid}'"), false))?;

            if let Some(name) = data.get("display_name").and_then(Value::as_str).map(str::trim) {
                if !name.is_empty() {
                    rec.display_name = name.to_string();
                }
            }
            if let Some(arr) = data.get("labels").and_then(Value::as_array) {
                let labels: Vec<String> = arr
                    .iter()
                    .filter_map(Value::as_str)
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .collect();
                if labels.is_empty() {
                    return Err(fail("invalid_request", "labels 不能为空", false));
                }
                rec.labels = labels;
            }
            if let Some(t) = data.get("acquire_timeout_seconds").and_then(Value::as_u64) {
                rec.acquire_timeout_seconds = t;
            }
            if let Some(t) = data.get("max_exec_seconds").and_then(Value::as_u64) {
                rec.max_exec_seconds = t;
            }
            rec.updated_at = now_iso();
            let snapshot = rec.clone();
            self.sdk
                .storage_insert(&format!("runner:{rid}"), "runner", json!(snapshot), true)
                .await
                .map_err(|e| fail("storage_error", e.to_string(), true))?;
            snapshot
        };

        self.notify_changed("runner", Some(&format!("runner:{rid}"))).await;
        Ok(json!({ "updated": true, "runner": updated }))
    }

    async fn remove_runner(&self, data: Value) -> Result<Value, DomainExecutionFailed> {
        let rid = data.get("runner_id").and_then(Value::as_str).unwrap_or("").trim().to_string();
        if rid.is_empty() {
            return Err(fail("invalid_request", "remove_runner 必须提供 runner_id", false));
        }

        {
            let mut st = self.state.lock().await;
            let rec = st
                .runners
                .get(&rid)
                .ok_or_else(|| fail("not_found", format!("未找到逻辑 Runner '{rid}'"), false))?;
            if !matches!(rec.daemon_state.as_str(), "offline" | "offline_supply" | "error")
                || rec.active_allocation_id.is_some()
            {
                return Err(fail(
                    "conflict",
                    format!("逻辑 Runner '{rid}' 当前处于 {}，请先停用排空后再移除", rec.daemon_state),
                    false,
                ));
            }
            st.daemons.stop_daemon(&rid).await;
            self.sdk
                .storage_delete(json!({ "record_id": format!("runner:{rid}") }))
                .await
                .map_err(|e| fail("storage_error", e.to_string(), true))?;
            st.runners.remove(&rid);
        }

        self.notify_changed("runner", Some(&format!("runner:{rid}"))).await;
        Ok(json!({ "removed": true, "runner_id": rid }))
    }

    async fn set_runner_enabled(&self, data: Value) -> Result<Value, DomainExecutionFailed> {
        let Some(enabled) = data.get("enabled").and_then(Value::as_bool) else {
            return Err(fail("invalid_request", "enabled 必须为布尔值", false));
        };
        let rid_opt = data.get("runner_id").and_then(Value::as_str).map(str::trim).filter(|s| !s.is_empty());
        let pid_opt = data.get("provider_id").and_then(Value::as_str).map(str::trim).filter(|s| !s.is_empty());
        let sid_opt = data.get("spec_id").and_then(Value::as_str).map(str::trim).filter(|s| !s.is_empty());

        if rid_opt.is_none() && pid_opt.is_none() {
            return Err(fail("invalid_request", "必须指定 runner_id 或 provider_id", false));
        }

        let matched = {
            let mut st = self.state.lock().await;
            let mut targets = Vec::new();
            for rec in st.runners.values_mut() {
                let hit = if let Some(rid) = rid_opt {
                    rec.runner_id == rid
                } else {
                    let pid_match = pid_opt.map(|p| rec.provider_id == p).unwrap_or(true);
                    let sid_match = sid_opt.map(|s| rec.spec_id == s).unwrap_or(true);
                    pid_match && sid_match
                };
                if hit {
                    rec.admin_enabled = enabled;
                    rec.updated_at = now_iso();
                    targets.push(rec.clone());
                }
            }
            if targets.is_empty() {
                return Err(fail("not_found", "未找到匹配的逻辑 Runner", false));
            }
            for rec in &targets {
                self.sdk
                    .storage_insert(&format!("runner:{}", rec.runner_id), "runner", json!(rec), true)
                    .await
                    .map_err(|e| fail("storage_error", e.to_string(), true))?;
            }
            targets.into_iter().map(|r| r.runner_id).collect::<Vec<_>>()
        };

        let _ = self.run_reconcile().await;
        self.notify_changed("runner", None).await;
        Ok(json!({ "updated": true, "enabled": enabled, "runner_ids": matched }))
    }

    /// Invoked when a native `act_runner` picks up a Gitea Actions job.
    /// Executes the on-demand compute session flow: write-ahead allocation ->
    /// `provider.create_resource` -> wait `ready` -> `provider.acquire_access`.
    async fn handle_task_started(&self, runner_id: &str, trigger_line: &str) {
        let (alloc, provider_id, spec_id, acquire_timeout) = {
            let mut st = self.state.lock().await;
            let Some(rec) = st.runners.get_mut(runner_id) else {
                return;
            };
            if rec.active_allocation_id.is_some() {
                return;
            }
            let alloc_id = format!("alloc-{}", &Uuid::new_v4().to_string()[..8]);
            let create_op_id = format!("op-cr-{alloc_id}");
            let alloc = AllocationRecord {
                allocation_id: alloc_id.clone(),
                runner_id: runner_id.to_string(),
                provider_id: rec.provider_id.clone(),
                spec_id: rec.spec_id.clone(),
                resource_id: None,
                gitea_job_id: None,
                gitea_runner_name: None,
                assigned_gitea_job_id: None,
                create_op_id,
                release_op_id: None,
                session_phase: "requesting".to_string(),
                started_at: now_iso(),
                finished_at: None,
            };
            let pid = rec.provider_id.clone();
            let sid = rec.spec_id.clone();
            let acq_timeout = rec.acquire_timeout_seconds.max(30);

            if !self.persist_allocation(&alloc).await {
                let _ = self
                    .sdk
                    .log(
                        "ERROR",
                        &format!("[{runner_id}] Aborting create_resource: failed to persist allocation {alloc_id}"),
                        json!({}),
                    )
                    .await;
                return;
            }
            rec.daemon_state = "online_busy".to_string();
            rec.matrix_state = "busy".to_string();
            rec.constrained_reason = None;
            rec.active_allocation_id = Some(alloc_id.clone());
            rec.updated_at = now_iso();
            let rec_snap = rec.clone();
            st.allocations.insert(alloc_id.clone(), alloc.clone());

            let _ = self
                .sdk
                .storage_insert(&format!("runner:{runner_id}"), "runner", json!(rec_snap), true)
                .await;
            (alloc, pid, sid, acq_timeout)
        };

        let _ = self
            .sdk
            .log(
                "INFO",
                &format!("[{runner_id}] Gitea dispatched job ({trigger_line}); requesting {provider_id}/{spec_id} ({})", alloc.allocation_id),
                json!({}),
            )
            .await;
        self.notify_changed("runner", Some(&format!("runner:{runner_id}"))).await;
        // Immediately reconcile sibling runners in any shared concurrency pool so they stop accepting new jobs
        let _ = self.run_reconcile().await;

        // Safe-wait loop for shared-pool / capacity contention windows
        let deadline = tokio::time::Instant::now() + Duration::from_secs(acquire_timeout);
        let mut resource_id: Option<String> = None;
        let mut create_uncertain = false;
        loop {
            {
                let st = self.state.lock().await;
                if let Some(a) = st.allocations.get(&alloc.allocation_id) {
                    if matches!(a.session_phase.as_str(), "releasing" | "uncertain" | "closed") {
                        return;
                    }
                }
            }

            let create_res = self
                .sdk
                .request(
                    &format!("{provider_id}.create_resource"),
                    "CreateResource",
                    json!({}),
                    json!({
                        "operation_id": alloc.create_op_id,
                        "client_ref": alloc.allocation_id,
                        "spec_id": spec_id,
                    }),
                    Some(Duration::from_secs(15)),
                )
                .await;

            match create_res {
                Ok(resp) => {
                    resource_id = resp
                        .data
                        .get("resource_id")
                        .and_then(Value::as_str)
                        .map(ToString::to_string);
                    break;
                }
                Err(e) => {
                    let err_text = e.to_string();
                    let is_capacity_wait = err_text.contains("capacity_unavailable");
                    if is_capacity_wait && tokio::time::Instant::now() < deadline {
                        {
                            let mut st = self.state.lock().await;
                            if let Some(a) = st.allocations.get_mut(&alloc.allocation_id) {
                                if !matches!(
                                    a.session_phase.as_str(),
                                    "waiting_capacity" | "releasing" | "uncertain" | "closed"
                                ) {
                                    a.session_phase = "waiting_capacity".to_string();
                                    let _ = self.persist_allocation(a).await;
                                }
                            }
                        }
                        self.notify_changed("allocation", Some(&format!("alloc:{}", alloc.allocation_id)))
                            .await;
                        tokio::time::sleep(Duration::from_secs(2)).await;
                        continue;
                    }
                    create_uncertain = is_uncertain_create_error(&e);
                    let _ = self
                        .sdk
                        .log("WARN", &format!("[{runner_id}] create_resource failed: {err_text}"), json!({}))
                        .await;
                    break;
                }
            }
        }

        let Some(res_id) = resource_id else {
            if create_uncertain {
                self.handle_uncertain_create_failure(
                    runner_id,
                    &alloc.allocation_id,
                    "create_resource timed out or returned uncertain error",
                )
                .await;
            } else {
                self.handle_task_finished(runner_id, Some(&alloc.allocation_id), "create_resource failed")
                    .await;
            }
            return;
        };

        if !self.bind_created_resource(&alloc.allocation_id, &res_id, None).await {
            return;
        }

        // Poll store_provider_<id> until resource reaches `ready`
        for _ in 0..40 {
            {
                let st = self.state.lock().await;
                if let Some(a) = st.allocations.get(&alloc.allocation_id) {
                    if a.session_phase == "releasing" || a.session_phase == "closed" {
                        break;
                    }
                }
            }
            if let Ok(q) = self
                .sdk
                .storage_query(json!({ "domain": provider_id, "record_id": format!("res:{res_id}") }))
                .await
            {
                let state = extract_rows(&q)
                    .first()
                    .and_then(|r| r.get("state"))
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                if state == "ready" {
                    let _ = self
                        .sdk
                        .request(
                            &format!("{provider_id}.acquire_access"),
                            "AcquireResourceAccess",
                            json!({}),
                            json!({ "resource_id": res_id }),
                            Some(Duration::from_secs(10)),
                        )
                        .await;
                    let mut st = self.state.lock().await;
                    if let Some(a) = st.allocations.get_mut(&alloc.allocation_id) {
                        if a.session_phase == "requesting" {
                            a.session_phase = "executing".to_string();
                            let _ = self
                                .sdk
                                .storage_insert(&format!("alloc:{}", a.allocation_id), "allocation", json!(a), true)
                                .await;
                        }
                    }
                    let _ = self
                        .sdk
                        .log(
                            "INFO",
                            &format!("[{runner_id}] Resource {res_id} ready & access acquired; executing job"),
                            json!({}),
                        )
                        .await;
                    self.notify_changed("allocation", Some(&format!("alloc:{}", alloc.allocation_id)))
                        .await;
                    break;
                }
                if state == "failed" || state == "released" {
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }

    /// Invoked when a native `act_runner` completes a Gitea Actions job.
    async fn persist_allocation(&self, allocation: &AllocationRecord) -> bool {
        match self
            .sdk
            .storage_insert(
                &format!("alloc:{}", allocation.allocation_id),
                "allocation",
                json!(allocation),
                true,
            )
            .await
        {
            Ok(_) => true,
            Err(err) => {
                let _ = self
                    .sdk
                    .log(
                        "WARN",
                        &format!("Could not persist allocation {}: {err}", allocation.allocation_id),
                        json!({}),
                    )
                    .await;
                false
            }
        }
    }

    /// Called under the state lock so a late create receipt and job completion agree on who releases.
    async fn prepare_allocation_release(
        &self,
        allocation: &mut AllocationRecord,
        resource_id: Option<&str>,
    ) -> Option<AllocationRecord> {
        let mut next = allocation.clone();
        if let Some(resource_id) = resource_id {
            next.resource_id = Some(resource_id.to_string());
        }
        next.release_op_id.get_or_insert_with(|| format!("op-rel-{}", next.allocation_id));
        let has_resource = next.resource_id.is_some();
        if has_resource {
            next.session_phase = "releasing".to_string();
            next.finished_at = None;
        } else {
            next.session_phase = "closed".to_string();
            next.finished_at = Some(now_iso());
        }
        if !self.persist_allocation(&next).await {
            return None;
        }
        *allocation = next.clone();
        has_resource.then_some(next)
    }

    async fn release_allocation_resource(&self, allocation: AllocationRecord) {
        let result = self
            .sdk
            .request(
                &format!("{}.release_resource", allocation.provider_id),
                "ReleaseResource",
                json!({}),
                json!({ "operation_id": allocation.release_op_id, "resource_id": allocation.resource_id }),
                Some(Duration::from_secs(15)),
            )
            .await;
        match result {
            Ok(receipt) if receipt.data.get("state").and_then(Value::as_str) == Some("released") => {
                let mut st = self.state.lock().await;
                if let Some(current) = st.allocations.get_mut(&allocation.allocation_id) {
                    let mut closed = current.clone();
                    closed.session_phase = "closed".to_string();
                    closed.finished_at = Some(now_iso());
                    if self.persist_allocation(&closed).await {
                        *current = closed;
                    }
                }
            }
            result => {
                let reason = match result {
                    Ok(receipt) => format!("provider returned state {}", receipt.data["state"]),
                    Err(err) => err.to_string(),
                };
                let _ = self
                    .sdk
                    .log(
                        "WARN",
                        &format!("Allocation {} still releasing: {reason}", allocation.allocation_id),
                        json!({}),
                    )
                    .await;
            }
        }
        self.notify_changed("allocation", Some(&format!("alloc:{}", allocation.allocation_id))).await;
    }

    /// Binds a create receipt, or hands it to release if the job ended while the request was in flight.
    async fn bind_created_resource(&self, allocation_id: &str, resource_id: &str, phase: Option<&str>) -> bool {
        let pending_release = {
            let mut st = self.state.lock().await;
            let Some(allocation) = st.allocations.get_mut(allocation_id) else {
                return false;
            };
            if matches!(allocation.session_phase.as_str(), "releasing" | "uncertain" | "closed") {
                self.prepare_allocation_release(allocation, Some(resource_id)).await
            } else {
                let mut next = allocation.clone();
                next.resource_id = Some(resource_id.to_string());
                if let Some(phase) = phase {
                    next.session_phase = phase.to_string();
                }
                if !self.persist_allocation(&next).await {
                    return false;
                }
                *allocation = next;
                return true;
            }
        };
        if let Some(allocation) = pending_release {
            self.release_allocation_resource(allocation).await;
        }
        false
    }

    /// Transitions an allocation whose `create_resource` timed out / dropped into `uncertain`
    /// (or straight into `releasing` if the provider already persisted a resource), releasing the
    /// logical runner slot while guaranteeing background recovery will track down any late-created resource.
    async fn handle_uncertain_create_failure(&self, runner_id: &str, allocation_id: &str, reason: &str) {
        let pending_release = {
            let mut st = self.state.lock().await;
            if let Some(runner) = st.runners.get_mut(runner_id) {
                self.detach_runner_allocation(runner, allocation_id).await;
            }
            let Some(allocation) = st.allocations.get_mut(allocation_id) else {
                return;
            };
            if matches!(allocation.session_phase.as_str(), "releasing" | "closed") {
                return;
            }
            match self.find_created_resource(allocation).await {
                Ok(Some(resource)) => {
                    let recovered_id = resource.get("resource_id").and_then(Value::as_str);
                    if let Some(rid) = recovered_id {
                        self.prepare_allocation_release(allocation, Some(rid)).await
                    } else {
                        let mut next = allocation.clone();
                        next.session_phase = "uncertain".to_string();
                        next.finished_at = None;
                        if self.persist_allocation(&next).await {
                            *allocation = next;
                        }
                        None
                    }
                }
                Ok(None) | Err(_) => {
                    let mut next = allocation.clone();
                    next.session_phase = "uncertain".to_string();
                    next.finished_at = None;
                    if self.persist_allocation(&next).await {
                        *allocation = next;
                    }
                    None
                }
            }
        };

        if let Some(allocation) = pending_release {
            let _ = self
                .sdk
                .log(
                    "WARN",
                    &format!(
                        "[{runner_id}] {reason}; found created resource {:?}, releasing allocation {}",
                        allocation.resource_id, allocation.allocation_id
                    ),
                    json!({}),
                )
                .await;
            self.release_allocation_resource(allocation).await;
        } else {
            let _ = self
                .sdk
                .log(
                    "WARN",
                    &format!(
                        "[{runner_id}] {reason}; marking allocation {allocation_id} as uncertain for background recovery"
                    ),
                    json!({}),
                )
                .await;
            self.notify_changed("allocation", Some(&format!("alloc:{allocation_id}"))).await;
        }

        let _ = self.run_reconcile().await;
        self.notify_changed("runner", Some(&format!("runner:{runner_id}"))).await;
    }

    /// Periodically retries allocations stuck in `releasing` (preserving the same `release_op_id`)
    /// and reconciles `uncertain` creations against `store_provider_*` until a terminal state is proven.
    async fn retry_pending_releases_and_uncertain(&self) {
        let pending: Vec<AllocationRecord> = {
            let st = self.state.lock().await;
            st.allocations
                .values()
                .filter(|a| matches!(a.session_phase.as_str(), "releasing" | "uncertain"))
                .cloned()
                .collect()
        };
        if pending.is_empty() {
            return;
        }

        let now = Utc::now();
        for alloc in pending {
            if alloc.session_phase == "releasing" {
                if alloc.resource_id.is_some() {
                    self.release_allocation_resource(alloc).await;
                    continue;
                }
                let recovered = match self.find_created_resource(&alloc).await {
                    Ok(resource) => resource,
                    Err(_) => continue,
                };
                let recovered_id = recovered.as_ref().and_then(|r| r.get("resource_id")).and_then(Value::as_str);
                let pending_release = {
                    let mut st = self.state.lock().await;
                    match st.allocations.get_mut(&alloc.allocation_id) {
                        Some(current) if current.session_phase == "releasing" => {
                            self.prepare_allocation_release(current, recovered_id).await
                        }
                        _ => None,
                    }
                };
                if let Some(to_release) = pending_release {
                    self.release_allocation_resource(to_release).await;
                }
            } else if alloc.session_phase == "uncertain" {
                let recovered = match self.find_created_resource(&alloc).await {
                    Ok(resource) => resource,
                    Err(_) => continue,
                };
                if let Some(rid) = recovered.as_ref().and_then(|r| r.get("resource_id")).and_then(Value::as_str) {
                    let pending_release = {
                        let mut st = self.state.lock().await;
                        if let Some(runner) = st.runners.get_mut(&alloc.runner_id) {
                            self.detach_runner_allocation(runner, &alloc.allocation_id).await;
                        }
                        match st.allocations.get_mut(&alloc.allocation_id) {
                            Some(current) if current.session_phase == "uncertain" => {
                                self.prepare_allocation_release(current, Some(rid)).await
                            }
                            _ => None,
                        }
                    };
                    if let Some(to_release) = pending_release {
                        let _ = self
                            .sdk
                            .log(
                                "WARN",
                                &format!(
                                    "Recovered late-created resource {rid} for uncertain allocation {}; releasing",
                                    to_release.allocation_id
                                ),
                                json!({}),
                            )
                            .await;
                        self.release_allocation_resource(to_release).await;
                    }
                } else if alloc.is_uncertain_expired(now, UNCERTAIN_CREATE_GRACE_SECS) {
                    let closed_id = {
                        let mut st = self.state.lock().await;
                        if let Some(current) = st.allocations.get_mut(&alloc.allocation_id) {
                            if current.session_phase == "uncertain" {
                                let mut closed = current.clone();
                                closed.session_phase = "closed".to_string();
                                closed.finished_at = Some(now_iso());
                                if self.persist_allocation(&closed).await {
                                    *current = closed;
                                    Some(alloc.allocation_id.clone())
                                } else {
                                    None
                                }
                            } else {
                                None
                            }
                        } else {
                            None
                        }
                    };
                    if let Some(aid) = closed_id {
                        let _ = self
                            .sdk
                            .log(
                                "INFO",
                                &format!(
                                    "Uncertain allocation {aid} expired after {UNCERTAIN_CREATE_GRACE_SECS}s with no provider resource; closed"
                                ),
                                json!({}),
                            )
                            .await;
                        self.notify_changed("allocation", Some(&format!("alloc:{aid}"))).await;
                    }
                }
            }
        }
    }

    async fn detach_runner_allocation(&self, runner: &mut RunnerRecord, allocation_id: &str) {
        if runner.active_allocation_id.as_deref() == Some(allocation_id) {
            runner.active_allocation_id = None;
            runner.daemon_state = "online_idle".to_string();
            runner.updated_at = now_iso();
            let _ = self
                .sdk
                .storage_insert(&format!("runner:{}", runner.runner_id), "runner", json!(runner), true)
                .await;
        }
    }

    async fn find_created_resource(&self, allocation: &AllocationRecord) -> Result<Option<Value>, DomainRequestError> {
        let result = self.sdk.storage_query(json!({
            "domain": allocation.provider_id,
            "category": "resource",
            "filter": { "client_ref": allocation.allocation_id },
        })).await;
        match result {
            Ok(rows) => Ok(extract_rows(&rows).pop()),
            Err(err) => {
                let _ = self.sdk.log(
                    "WARN", &format!("Could not recover resource for {}: {err}", allocation.allocation_id), json!({}),
                ).await;
                Err(err)
            }
        }
    }

    /// Releases the bound compute resource and reconciles runner back to idle/offline.
    async fn handle_task_finished(&self, runner_id: &str, allocation_id: Option<&str>, trigger_line: &str) {
        let release_ctx = {
            let mut st = self.state.lock().await;
            let Some(rec) = st.runners.get_mut(runner_id) else {
                return;
            };
            let Some(alloc_id) = rec.active_allocation_id.clone() else {
                return;
            };
            if allocation_id.is_some_and(|expected| expected != alloc_id) {
                return;
            }
            self.detach_runner_allocation(rec, &alloc_id).await;

            if let Some(allocation) = st.allocations.get_mut(&alloc_id) {
                let recovered = if allocation.resource_id.is_none() && allocation.gitea_job_id.is_some() {
                    self.find_created_resource(allocation).await
                } else {
                    Ok(None)
                };
                match recovered {
                    Ok(resource) => {
                        let recovered_id = resource.as_ref()
                            .and_then(|row| row.get("resource_id"))
                            .and_then(Value::as_str);
                        self.prepare_allocation_release(allocation, recovered_id).await
                    }
                    Err(_) => None,
                }
            } else {
                None
            }
        };

        if let Some(allocation) = release_ctx {
            let _ = self
                .sdk
                .log(
                    "INFO",
                    &format!("[{runner_id}] Gitea job finished ({trigger_line}); releasing allocation {}", allocation.allocation_id),
                    json!({}),
                )
                .await;
            self.release_allocation_resource(allocation).await;
        }

        let _ = self.run_reconcile().await;
        self.notify_changed("runner", Some(&format!("runner:{runner_id}"))).await;
    }

    /// Immediately detaches and releases an active allocation when its provider/spec reaches `hard_limit`.
    /// Preserves the runner's `offline_supply`/`offline` state and does NOT re-enter `run_reconcile`.
    async fn force_release_hard_stop_allocation(&self, runner_id: &str, allocation_id: &str) {
        let pending_release = {
            let mut st = self.state.lock().await;
            if let Some(runner) = st.runners.get_mut(runner_id) {
                if runner.active_allocation_id.as_deref() == Some(allocation_id) {
                    runner.active_allocation_id = None;
                    runner.updated_at = now_iso();
                    let snap = runner.clone();
                    let _ = self
                        .sdk
                        .storage_insert(&format!("runner:{runner_id}"), "runner", json!(snap), true)
                        .await;
                }
            }
            let Some(allocation) = st.allocations.get_mut(allocation_id) else {
                return;
            };
            if matches!(allocation.session_phase.as_str(), "releasing" | "closed") {
                return;
            }
            if allocation.resource_id.is_some() {
                self.prepare_allocation_release(allocation, None).await
            } else {
                match self.find_created_resource(allocation).await {
                    Ok(Some(resource)) => {
                        let recovered_id = resource.get("resource_id").and_then(Value::as_str);
                        if let Some(rid) = recovered_id {
                            self.prepare_allocation_release(allocation, Some(rid)).await
                        } else {
                            let mut next = allocation.clone();
                            next.session_phase = "uncertain".to_string();
                            next.finished_at = None;
                            if self.persist_allocation(&next).await {
                                *allocation = next;
                            }
                            None
                        }
                    }
                    Ok(None) if matches!(allocation.session_phase.as_str(), "requesting" | "waiting_capacity") => {
                        let mut next = allocation.clone();
                        next.session_phase = "uncertain".to_string();
                        next.finished_at = None;
                        if self.persist_allocation(&next).await {
                            *allocation = next;
                        }
                        None
                    }
                    Ok(None) => self.prepare_allocation_release(allocation, None).await,
                    Err(_) => {
                        let mut next = allocation.clone();
                        next.session_phase = "uncertain".to_string();
                        next.finished_at = None;
                        if self.persist_allocation(&next).await {
                            *allocation = next;
                        }
                        None
                    }
                }
            }
        };

        if let Some(allocation) = pending_release {
            let _ = self
                .sdk
                .log(
                    "WARN",
                    &format!(
                        "[{runner_id}] Provider reached hard_limit; immediately releasing allocation {} (resource={:?})",
                        allocation.allocation_id, allocation.resource_id
                    ),
                    json!({}),
                )
                .await;
            self.release_allocation_resource(allocation).await;
        } else {
            let _ = self
                .sdk
                .log(
                    "WARN",
                    &format!(
                        "[{runner_id}] Provider reached hard_limit; detached allocation {allocation_id} (marked uncertain/closed pending recovery)"
                    ),
                    json!({}),
                )
                .await;
            self.notify_changed("allocation", Some(&format!("alloc:{allocation_id}"))).await;
        }
        self.notify_changed("runner", Some(&format!("runner:{runner_id}"))).await;
    }

    /// Read the authoritative `state` field of a provider resource from `store_<provider_id>`.
    async fn read_provider_resource_state(&self, provider_id: &str, resource_id: &str) -> Option<String> {
        let res = self
            .sdk
            .storage_query(json!({
                "domain": provider_id,
                "record_id": format!("res:{resource_id}"),
                "limit": 1
            }))
            .await
            .ok()?;
        let row = extract_rows(&res).into_iter().next()?;
        row.get("state")
            .and_then(Value::as_str)
            .map(|s| s.trim().to_ascii_lowercase())
    }

    /// Record Gitea's assignment for one-shot runners before using it for recovery or release.
    async fn observe_gitea_assignments(&self, jobs: &[GiteaActionJob]) -> bool {
        let names: HashMap<_, _> = jobs.iter()
            .filter_map(|job| Some((job.runner_name.as_deref()?, job.id)))
            .collect();
        if names.is_empty() {
            return true;
        }
        let mut st = self.state.lock().await;
        let assignments: Vec<_> = st.allocations.values()
            .filter(|alloc| {
                alloc.gitea_job_id.is_some() && alloc.assigned_gitea_job_id.is_none()
                    && !matches!(alloc.session_phase.as_str(), "releasing" | "closed")
            })
            .filter_map(|alloc| {
                let name = alloc.registered_runner_name(st.runners.get(&alloc.runner_id))?;
                Some((alloc.allocation_id.clone(), *names.get(name.as_str())?))
            })
            .collect();
        for (id, job_id) in assignments {
            let allocation = st.allocations.get_mut(&id).expect("allocation under state lock");
            let mut next = allocation.clone();
            next.assigned_gitea_job_id = Some(job_id);
            if !self.persist_allocation(&next).await {
                return false;
            }
            *allocation = next;
        }
        true
    }

    /// Recover explicit releases at startup, then recover cloud runners from Gitea's assignments.
    async fn recover_inflight_cloud_allocations(&self, running_job_ids: Option<&HashSet<u64>>) {
        let unclosed = {
            let st = self.state.lock().await;
            st
                .allocations
                .values()
                .filter(|a| {
                    if a.session_phase == "uncertain" {
                        return false;
                    }
                    let releasing = a.session_phase == "releasing";
                    let needs_job_snapshot = !releasing && a.gitea_job_id.is_some();
                    (releasing || a.provider_id != "provider_local")
                        && a.session_phase != "closed"
                        && needs_job_snapshot == running_job_ids.is_some()
                })
                .cloned()
                .collect::<Vec<_>>()
        };

        for alloc in unclosed {
            // An unobserved assignment may still be booting or already running.
            let job_live = running_job_ids.is_some_and(|ids| alloc.finished_assignment(ids).is_none());
            // A provider can commit its resource before the create receipt reaches Cluster.
            let recovered_resource = if alloc.resource_id.is_none() {
                match self.find_created_resource(&alloc).await {
                    Ok(resource) => resource,
                    Err(_) => continue,
                }
            } else {
                None
            };
            let recovered_id = recovered_resource.as_ref()
                .and_then(|resource| resource.get("resource_id"))
                .and_then(Value::as_str);
            let res_state = if job_live {
                match alloc.resource_id.as_deref() {
                    Some(rid) => self.read_provider_resource_state(&alloc.provider_id, rid).await,
                    None => recovered_resource.as_ref()
                        .and_then(|resource| resource.get("state"))
                        .and_then(Value::as_str)
                        .map(str::to_string),
                }
            } else {
                None
            };
            if job_live {
                if let Some(resource_id) = recovered_id {
                    if !self.bind_created_resource(&alloc.allocation_id, resource_id, Some("executing")).await {
                        continue;
                    }
                }
            }
            if matches!(res_state.as_deref(), Some("creating") | Some("ready")) {
                let mut st = self.state.lock().await;
                if let Some(rec) = st.runners.get_mut(&alloc.runner_id) {
                    rec.active_allocation_id = Some(alloc.allocation_id.clone());
                    rec.daemon_state = "online_busy".to_string();
                    rec.matrix_state = "busy".to_string();
                    rec.updated_at = now_iso();
                    let snap = rec.clone();
                    let _ = self
                        .sdk
                        .storage_insert(&format!("runner:{}", alloc.runner_id), "runner", json!(snap), true)
                        .await;
                }
                continue;
            }
            if job_live && (alloc.resource_id.is_some() || recovered_id.is_some())
                && matches!(res_state.as_deref(), None | Some("uncertain"))
            {
                continue;
            }
            let pending_release = {
                let mut st = self.state.lock().await;
                if let Some(runner) = st.runners.get_mut(&alloc.runner_id) {
                    self.detach_runner_allocation(runner, &alloc.allocation_id).await;
                }
                match st.allocations.get_mut(&alloc.allocation_id) {
                    Some(current) => self.prepare_allocation_release(current, recovered_id).await,
                    None => None,
                }
            };
            if let Some(pending_release) = pending_release {
                self.release_allocation_resource(pending_release).await;
            }
        }
    }

    async fn cleanup_retired_cloud_runners(&self) -> Result<(), String> {
        let (url, token) = {
            let st = self.state.lock().await;
            (st.config.gitea_url.clone(), st.config.admin_api_token.clone())
        };
        if token.trim().is_empty() || url.trim().is_empty() {
            return Ok(());
        }
        let mut retired = Vec::new();
        for runner in list_gitea_runners(&url, &token).await? {
            if runner.status != "offline" || runner.busy {
                continue;
            }
            // The suffix only locates the record. The stored full name proves ownership.
            let Some((_, suffix)) = runner.name.rsplit_once("-alloc-") else {
                continue;
            };
            let result = self.sdk.storage_query(json!({
                "record_id": format!("alloc:alloc-{suffix}"),
                "category": "allocation",
                "limit": 1,
            })).await.map_err(|error| error.to_string())?;
            let Some(row) = extract_rows(&result).pop() else {
                continue;
            };
            let allocation: AllocationRecord = serde_json::from_value(row).map_err(|error| error.to_string())?;
            if !allocation.owns_retired_runner(&runner) {
                continue;
            }
            let Some(resource) = allocation.resource_id.as_deref() else {
                continue;
            };
            if self.read_provider_resource_state(&allocation.provider_id, resource).await.as_deref() == Some("released") {
                retired.push((runner, allocation));
            }
        }
        if retired.is_empty() {
            return Ok(());
        }
        let jobs = list_gitea_actions_jobs(&url, &token, Some("in_progress")).await?;
        if jobs.iter().any(|job| job.runner_name.is_none()) {
            return Err("在途 Gitea 作业缺少 runner 身份，跳过启动清理".into());
        }
        for (runner, allocation) in retired {
            if jobs.iter().any(|job| {
                job.runner_name.as_deref() == Some(runner.name.as_str())
                    || Some(job.id) == allocation.gitea_job_id
                    || Some(job.id) == allocation.assigned_gitea_job_id
            }) {
                continue;
            }
            match delete_gitea_runner(&url, &token, runner.id).await {
                Ok(()) => {
                    let _ = self.sdk.log("INFO", &format!("已清理临时 Gitea runner #{} ({})", runner.id, runner.name), json!({})).await;
                }
                Err(error) => {
                    let _ = self.sdk.log("WARN", &format!("清理临时 Gitea runner #{} 失败: {error}", runner.id), json!({})).await;
                }
            }
        }
        Ok(())
    }

    async fn release_idle_cloud_runners(
        &self,
        gitea_url: &str,
        admin_token: &str,
        candidates: Vec<(AllocationRecord, String, bool)>,
    ) {
        let runners = match list_gitea_runners(gitea_url, admin_token).await {
            Ok(runners) => runners,
            Err(error) => {
                let _ = self.sdk.log("WARN", &error, json!({})).await;
                return;
            }
        };
        let runners_by_name: HashMap<_, _> = runners.iter().map(|runner| (runner.name.as_str(), runner)).collect();
        let mut idle = Vec::new();
        for (allocation, name, timed_out) in candidates {
            if let Some(runner) = runners_by_name.get(name.as_str()) {
                if runner.busy {
                    continue;
                }
                if let Err(error) = pause_gitea_runner(gitea_url, admin_token, runner).await {
                    let _ = self.sdk.log("WARN", &error, json!({})).await;
                    continue;
                }
            }
            idle.push((allocation, name, timed_out));
        }
        if idle.is_empty() {
            return;
        }

        // A runner may have accepted a job before the pause reached Gitea.
        let jobs = match list_gitea_actions_jobs(gitea_url, admin_token, Some("in_progress")).await {
            Ok(jobs) => jobs,
            Err(error) => {
                let _ = self.sdk.log("WARN", &error, json!({})).await;
                return;
            }
        };
        if !self.observe_gitea_assignments(&jobs).await {
            return;
        }
        let Some(running): Option<HashSet<_>> = jobs.iter().map(|job| job.runner_name.as_deref()).collect() else {
            return;
        };
        for (allocation, name, timed_out) in idle {
            if running.contains(name.as_str()) {
                continue;
            }
            let job_id = allocation.gitea_job_id.expect("cloud demand job");
            let reason = if timed_out {
                self.state.lock().await.failed_job_cooldowns.insert(
                    (job_id, allocation.provider_id.clone()),
                    tokio::time::Instant::now() + Duration::from_secs(600),
                );
                format!("cloud runner received no Gitea assignment for demand #{job_id} within 20m")
            } else {
                format!("Gitea demand #{job_id} is gone and the cloud runner has no assignment")
            };
            self.handle_task_finished(&allocation.runner_id, Some(&allocation.allocation_id), &reason).await;
        }
    }

    /// Poll Gitea global Actions job queue (`GET /api/v1/admin/actions/jobs`) every 5s:
    /// 1. Release cloud allocations after their actual assignment finishes, local demand
    ///    disappears, or the cloud resource ends or times out.
    /// 2. Provision an ephemeral cloud `act_runner --ephemeral` via `provider.create_resource`
    ///    for each `queued` job that matches an `idle` cloud logical runner.
    async fn poll_gitea_cloud_demand(self: &Arc<Self>, recover_jobs: &mut bool) {
        let (gitea_url, admin_tok, reg_tok, native_mode) = {
            let st = self.state.lock().await;
            (
                st.config.gitea_url.clone(),
                st.config.admin_api_token.clone(),
                st.config.default_registration_token.clone(),
                st.config.runner_mode == "native",
            )
        };
        let can_dispatch = native_mode && !reg_tok.trim().is_empty();
        if admin_tok.trim().is_empty() || (!can_dispatch && !*recover_jobs) {
            return;
        }

        let Ok(queued_jobs) = list_gitea_actions_jobs(&gitea_url, &admin_tok, Some("queued")).await else {
            return;
        };
        let Ok(in_progress_jobs) = list_gitea_actions_jobs(&gitea_url, &admin_tok, Some("in_progress")).await else {
            return;
        };
        if !self.observe_gitea_assignments(&in_progress_jobs).await {
            return;
        }
        let running_job_ids: HashSet<_> = in_progress_jobs.iter().map(|job| job.id).collect();

        if *recover_jobs {
            self.recover_inflight_cloud_allocations(Some(&running_job_ids)).await;
            *recover_jobs = false;
            let _ = self.run_reconcile().await;
        }
        if !can_dispatch {
            return;
        }

        // 1. Detect completed cloud jobs OR dead/timed-out cloud resources while job is still queued
        let active_cloud_runners = {
            let st = self.state.lock().await;
            let mut out = Vec::new();
            for r in st.runners.values() {
                if r.provider_id == "provider_local" {
                    continue;
                }
                let Some(ref alloc_id) = r.active_allocation_id else {
                    continue;
                };
                let Some(alloc) = st.allocations.get(alloc_id) else {
                    continue;
                };
                if alloc.gitea_job_id.is_some() {
                    out.push((alloc.clone(), alloc.registered_runner_name(Some(r)), r.labels.clone()));
                }
            }
            out
        };

        let now_utc = Utc::now();
        let mut finished_candidates: Vec<(AllocationRecord, Option<String>, u64)> = Vec::new();
        let mut unobserved_active: Vec<(AllocationRecord, String)> = Vec::new();
        let mut idle_candidates = Vec::new();
        for (alloc, registered_name, labels) in active_cloud_runners {
            let rid = &alloc.runner_id;
            let pid = &alloc.provider_id;
            if let Some(job_id) = alloc.finished_assignment(&running_job_ids) {
                finished_candidates.push((alloc, registered_name, job_id));
                continue;
            }
            // Before Gitea assigns a job, provider terminal state or the idle timeout ends the lease.
            if alloc.assigned_gitea_job_id.is_none() && alloc.session_phase == "executing" {
                let jid = alloc.gitea_job_id.expect("cloud demand job");
                let mut failover_reason: Option<String> = None;
                if let Some(ref res_id) = alloc.resource_id {
                    if let Some(res_state) = self.read_provider_resource_state(pid, res_id).await {
                        if matches!(res_state.as_str(), "failed" | "released") {
                            failover_reason = Some(format!(
                                "cloud resource {res_id} ended with '{res_state}' before an assignment was observed"
                            ));
                        }
                    }
                }
                if let Some(reason) = failover_reason {
                    {
                        let mut st = self.state.lock().await;
                        st.failed_job_cooldowns.insert(
                            (jid, pid.clone()),
                            tokio::time::Instant::now() + Duration::from_secs(600),
                        );
                    }
                    let _ = self
                        .sdk
                        .log("WARN", &format!("[{rid}] {reason}; releasing for failover"), json!({}))
                        .await;
                    self.handle_task_finished(rid, Some(&alloc.allocation_id), &reason).await;
                } else if let Some(name) = registered_name {
                    let timed_out = chrono::DateTime::parse_from_rfc3339(&alloc.started_at)
                        .is_ok_and(|started| (now_utc - started.with_timezone(&Utc)).num_seconds() > 1200);
                    let demand_exists = queued_jobs.iter()
                        .any(|job| job.id == jid || job.matches_runner(&labels));
                    if timed_out || !demand_exists {
                        idle_candidates.push((alloc, name, timed_out));
                    } else {
                        unobserved_active.push((alloc, name));
                    }
                }
            }
        }

        if !finished_candidates.is_empty() || !unobserved_active.is_empty() {
            match list_gitea_runners(&gitea_url, &admin_tok).await {
                Ok(runners) => {
                    let runners_by_name: HashMap<_, _> =
                        runners.iter().map(|runner| (runner.name.as_str(), runner)).collect();
                    for (alloc, registered_name, job_id) in finished_candidates {
                        if runner_confirms_job_still_busy(registered_name.as_deref(), &runners_by_name) {
                            let _ = self
                                .sdk
                                .log(
                                    "WARN",
                                    &format!(
                                        "[{}] Gitea job #{job_id} absent from paginated in_progress list, but runner {:?} is still busy; skipping release",
                                        alloc.runner_id, registered_name
                                    ),
                                    json!({}),
                                )
                                .await;
                            continue;
                        }
                        self.handle_task_finished(
                            &alloc.runner_id,
                            Some(&alloc.allocation_id),
                            &format!("gitea job #{job_id} completed"),
                        )
                        .await;
                    }
                    for (alloc, name) in unobserved_active {
                        if ephemeral_runner_already_retired(&name, &runners_by_name) {
                            idle_candidates.push((alloc, name, false));
                        }
                    }
                }
                Err(error) => {
                    let _ = self
                        .sdk
                        .log(
                            "WARN",
                            &format!("Could not verify Gitea runner busy states before release: {error}"),
                            json!({}),
                        )
                        .await;
                }
            }
        }

        if !idle_candidates.is_empty() {
            self.release_idle_cloud_runners(&gitea_url, &admin_tok, idle_candidates).await;
        }

        // 2. Match queued jobs to idle cloud logical runners
        if queued_jobs.is_empty() {
            return;
        }
        let waiting_jobs = queued_jobs;

        let provider_priority = |pid: &str| match pid {
            "provider_cnb" => 0,
            "provider_circleci" => 2,
            "provider_azure_pipelines" => 4,
            _ => 9,
        };

        let mut to_dispatch: Vec<(String, GiteaActionJob)> = Vec::new();
        {
            let mut st = self.state.lock().await;
            let now_inst = tokio::time::Instant::now();
            st.failed_job_cooldowns.retain(|_, exp| *exp > now_inst);

            let active_job_ids: HashSet<u64> = st
                .allocations
                .values()
                .filter(|a| !matches!(a.session_phase.as_str(), "releasing" | "uncertain" | "closed"))
                .filter_map(|a| a.assigned_gitea_job_id.or(a.gitea_job_id))
                .collect();
            let mut claimed_runners: HashSet<String> = HashSet::new();

            for job in waiting_jobs {
                if active_job_ids.contains(&job.id) {
                    continue;
                }
                let mut candidates: Vec<&RunnerRecord> = st
                    .runners
                    .values()
                    .filter(|r| {
                        r.provider_id != "provider_local"
                            && r.matrix_state == "idle"
                            && r.active_allocation_id.is_none()
                            && !claimed_runners.contains(&r.runner_id)
                            && !st
                                .failed_job_cooldowns
                                .contains_key(&(job.id, r.provider_id.clone()))
                            && job.matches_runner(&r.labels)
                    })
                    .collect();
                candidates.sort_by(|a, b| {
                    provider_priority(&a.provider_id)
                        .cmp(&provider_priority(&b.provider_id))
                        .then_with(|| a.index.cmp(&b.index))
                        .then_with(|| a.runner_id.cmp(&b.runner_id))
                });
                if let Some(chosen) = candidates.first() {
                    claimed_runners.insert(chosen.runner_id.clone());
                    to_dispatch.push((chosen.runner_id.clone(), job));
                }
            }
        }

        for (rid, job) in to_dispatch {
            let s = self.clone();
            tokio::spawn(async move {
                s.dispatch_cloud_job(&rid, job).await;
            });
        }
    }

    /// Provision an ephemeral cloud compute instance running `act_runner --ephemeral`
    /// for a waiting Gitea job.
    async fn dispatch_cloud_job(&self, runner_id: &str, job: GiteaActionJob) {
        let (alloc, provider_id, spec_id, os, arch, labels, gitea_url, reg_tok, gitea_name, acquire_timeout) = {
            let mut st = self.state.lock().await;
            let gurl = st.config.gitea_url.clone();
            let rtok = st.config.default_registration_token.clone();
            let Some(rec) = st.runners.get_mut(runner_id) else {
                return;
            };
            if rec.active_allocation_id.is_some() || rec.matrix_state != "idle" {
                return;
            }
            let alloc_id = format!("alloc-{}", &Uuid::new_v4().to_string()[..8]);
            let create_op_id = format!("op-cr-{alloc_id}");
            let gname = format!("{}-j{}-{alloc_id}", rec.gitea_runner_name, job.id);
            let alloc = AllocationRecord {
                allocation_id: alloc_id.clone(),
                runner_id: runner_id.to_string(),
                provider_id: rec.provider_id.clone(),
                spec_id: rec.spec_id.clone(),
                resource_id: None,
                gitea_job_id: Some(job.id),
                gitea_runner_name: Some(gname.clone()),
                assigned_gitea_job_id: None,
                create_op_id,
                release_op_id: None,
                session_phase: "requesting".to_string(),
                started_at: now_iso(),
                finished_at: None,
            };
            let pid = rec.provider_id.clone();
            let sid = rec.spec_id.clone();
            let os = rec.os.clone();
            let arch = rec.arch.clone();
            let labels = rec.labels.clone();
            let acq_timeout = rec.acquire_timeout_seconds.max(60);

            if !self.persist_allocation(&alloc).await {
                let _ = self
                    .sdk
                    .log(
                        "ERROR",
                        &format!(
                            "[{runner_id}] Aborting cloud create_resource for job #{}: failed to persist allocation {alloc_id}",
                            job.id
                        ),
                        json!({}),
                    )
                    .await;
                return;
            }
            rec.daemon_state = "online_busy".to_string();
            rec.matrix_state = "busy".to_string();
            rec.constrained_reason = None;
            rec.active_allocation_id = Some(alloc_id.clone());
            rec.updated_at = now_iso();
            let rec_snap = rec.clone();
            st.allocations.insert(alloc_id.clone(), alloc.clone());

            let _ = self
                .sdk
                .storage_insert(&format!("runner:{runner_id}"), "runner", json!(rec_snap), true)
                .await;
            (alloc, pid, sid, os, arch, labels, gurl, rtok, gname, acq_timeout)
        };

        let _ = self
            .sdk
            .log(
                "INFO",
                &format!(
                    "[{runner_id}] Waiting Gitea job #{} ({}) matched; provisioning ephemeral cloud runner on {provider_id}/{spec_id}",
                    job.id, job.name
                ),
                json!({}),
            )
            .await;
        self.notify_changed("runner", Some(&format!("runner:{runner_id}"))).await;
        let _ = self.run_reconcile().await;

        let startup_script = build_ephemeral_bootstrap_script(&os, &arch);
        let startup_env = json!({
            "RM_ENDPOINT": gitea_url,
            "RM_TOKEN": reg_tok,
            "RM_LABELS": labels.join(","),
            "RM_INSTANCE_NAME": gitea_name,
        });

        let deadline = tokio::time::Instant::now() + Duration::from_secs(acquire_timeout);
        let (resource_id, cooldown, create_uncertain) = loop {
            {
                let st = self.state.lock().await;
                if let Some(a) = st.allocations.get(&alloc.allocation_id) {
                    if matches!(a.session_phase.as_str(), "releasing" | "uncertain" | "closed") {
                        return;
                    }
                }
            }
            let create_res = self
                .sdk
                .request(
                    &format!("{provider_id}.create_resource"),
                    "CreateResource",
                    json!({}),
                    json!({
                        "operation_id": alloc.create_op_id,
                        "client_ref": alloc.allocation_id,
                        "spec_id": spec_id,
                        "startup_script": startup_script,
                        "startup_env": startup_env,
                    }),
                    Some(Duration::from_secs(20)),
                )
                .await;
            match create_res {
                Ok(resp) => {
                    let resource_id = resp
                        .data
                        .get("resource_id")
                        .and_then(Value::as_str)
                        .map(ToString::to_string);
                    break (resource_id, Duration::from_secs(600), false);
                }
                Err(e) => {
                    let err_text = e.to_string();
                    if err_text.contains("capacity_unavailable") && tokio::time::Instant::now() < deadline {
                        {
                            let mut st = self.state.lock().await;
                            if let Some(a) = st.allocations.get_mut(&alloc.allocation_id) {
                                if matches!(a.session_phase.as_str(), "releasing" | "uncertain" | "closed") {
                                    return;
                                }
                                a.session_phase = "waiting_capacity".to_string();
                                let _ = self.persist_allocation(a).await;
                            }
                        }
                        tokio::time::sleep(Duration::from_secs(2)).await;
                        continue;
                    }
                    let cooldown = create_failure_cooldown(&e);
                    let uncertain = is_uncertain_create_error(&e);
                    let _ = self.sdk.log(
                        "WARN",
                        &format!(
                            "[{runner_id}] cloud create_resource failed for job #{}: {err_text}; provider cooldown {}s (uncertain={uncertain})",
                            job.id, cooldown.as_secs()
                        ),
                        json!({}),
                    ).await;
                    break (None, cooldown, uncertain);
                }
            }
        };

        let Some(res_id) = resource_id else {
            {
                let mut st = self.state.lock().await;
                st.failed_job_cooldowns.insert(
                    (job.id, provider_id.clone()),
                    tokio::time::Instant::now() + cooldown,
                );
            }
            if create_uncertain {
                self.handle_uncertain_create_failure(
                    runner_id,
                    &alloc.allocation_id,
                    "cloud create_resource timed out or returned uncertain error",
                )
                .await;
            } else {
                self.handle_task_finished(runner_id, Some(&alloc.allocation_id), "cloud create_resource failed").await;
            }
            return;
        };

        if self.bind_created_resource(&alloc.allocation_id, &res_id, Some("executing")).await {
            self.notify_changed("allocation", Some(&format!("alloc:{}", alloc.allocation_id))).await;
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let domain = AtelierDomain::new("cluster");
    let (svc_raw, mut daemon_rx) = ClusterService::new(domain.clone());
    let svc = Arc::new(svc_raw);

    // Spawn daemon stdout/stderr event consumer for Gitea job lifecycle tracking
    {
        let s = svc.clone();
        let d = domain.clone();
        tokio::spawn(async move {
            while let Some(ev) = daemon_rx.recv().await {
                match ev {
                    DaemonEvent::TaskStarted { runner_id, line } => {
                        let s2 = s.clone();
                        tokio::spawn(async move {
                            s2.handle_task_started(&runner_id, &line).await;
                        });
                    }
                    DaemonEvent::TaskFinished { runner_id, line } => {
                        let s2 = s.clone();
                        tokio::spawn(async move {
                            s2.handle_task_finished(&runner_id, None, &line).await;
                        });
                    }
                    DaemonEvent::LogLine { runner_id, line } => {
                        let _ = d.log("INFO", &format!("[{runner_id}] {line}"), json!({})).await;
                    }
                }
            }
        });
    }

    {
        domain.handler("get_config_schema", "Return cluster declarative settings schema", |_msg| async {
            Ok(build_settings_schema())
        });
    }
    {
        let s = svc.clone();
        domain.handler("get_config", "Return redacted cluster configuration", move |_msg| {
            let s = s.clone();
            async move { Ok(s.get_config().await) }
        });
    }
    {
        let s = svc.clone();
        domain.handler("set_config", "Validate and persist cluster configuration", move |msg| {
            let s = s.clone();
            async move { s.set_config(msg.data).await }
        });
    }
    {
        let s = svc.clone();
        domain.handler("register_runner", "Register 1..N logical runners bound to (provider_id, spec_id)", move |msg| {
            let s = s.clone();
            async move { s.register_runner(msg.data).await }
        });
    }
    {
        let s = svc.clone();
        domain.handler("update_runner", "Update logical runner metadata or labels", move |msg| {
            let s = s.clone();
            async move { s.update_runner(msg.data).await }
        });
    }
    {
        let s = svc.clone();
        domain.handler("remove_runner", "Remove an offline logical runner", move |msg| {
            let s = s.clone();
            async move { s.remove_runner(msg.data).await }
        });
    }
    {
        let s = svc.clone();
        domain.handler("set_runner_enabled", "Update runner.admin_enabled and trigger reconciliation", move |msg| {
            let s = s.clone();
            async move { s.set_runner_enabled(msg.data).await }
        });
    }
    {
        let s = svc.clone();
        domain.handler("reconcile", "Reconcile runner availability directly from store_provider_*", move |_msg| {
            let s = s.clone();
            async move { s.run_reconcile().await }
        });
    }

    // React to provider StateChanged notifications by re-reading authoritative tables
    {
        let s = svc.clone();
        domain.on_notify(move |payload| {
            let text = payload.to_string();
            if text.contains("StateChanged") || text.contains("provider_") {
                let s = s.clone();
                tokio::spawn(async move {
                    let _ = s.run_reconcile().await;
                });
            }
        });
    }

    let svc_start = svc.clone();
    let svc_close = svc.clone();
    let d_start = domain.clone();
    domain
        .run_with(
            move || async move {
                svc_start.bootstrap().await?;
                let s_bg = svc_start.clone();
                let d_bg = d_start.clone();
                tokio::spawn(async move {
                    let _ = d_bg.subscribe_notify().await;
                    s_bg.register_settings_with_ui().await;
                    let mut recover_jobs = s_bg.state.lock().await.allocations.values().any(|allocation| {
                        allocation.provider_id != "provider_local"
                            && !matches!(allocation.session_phase.as_str(), "releasing" | "uncertain")
                            && allocation.gitea_job_id.is_some()
                    });
                    s_bg.recover_inflight_cloud_allocations(None).await;
                    s_bg.retry_pending_releases_and_uncertain().await;
                    if let Err(error) = s_bg.cleanup_retired_cloud_runners().await {
                        let _ = d_bg.log("WARN", &format!("启动清理临时 Gitea runner 失败: {error}"), json!({})).await;
                    }
                    let _ = s_bg.run_reconcile().await;
                    loop {
                        s_bg.retry_pending_releases_and_uncertain().await;
                        s_bg.poll_gitea_cloud_demand(&mut recover_jobs).await;
                        tokio::time::sleep(Duration::from_secs(5)).await;
                    }
                });
                Ok(())
            },
            move || async move {
                let mut st = svc_close.state.lock().await;
                st.daemons.stop_all().await;
                Ok(())
            },
        )
        .await?;

    Ok(())
}
