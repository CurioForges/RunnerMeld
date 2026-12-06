//! RunnerMeld `cluster` domain (Rust + packaged `atelier-sdk` 0.0.4).
//!
//! Owns logical Runner registration records, daemon availability states, and
//! execution session allocation ledgers in `store_cluster`. Reads provider specs
//! directly from `store_provider_*` via `kernel.storage` — zero state replicas
//! and zero secondary scheduling.

mod allocation;
mod capacity_solver;
mod cloud_dispatch;
mod daemon_manager;
mod gitea_client;
mod management;
mod peer_watcher;
mod reconcile_service;
mod reconciler;
mod service;

use atelier_sdk::AtelierDomain;
use daemon_manager::DaemonEvent;
use reconciler::build_settings_schema;
use serde_json::json;
use service::ClusterService;
use std::{sync::Arc, time::Duration};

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
            async move { s.get_config().await }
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
    {
        let s = svc.clone();
        domain.handler("register_provider", "Accept provider domain registration on startup or restart", move |msg| {
            let s = s.clone();
            async move { s.register_provider(msg.data).await }
        });
    }
    {
        let s = svc.clone();
        domain.handler("notify_provider_changed", "Reconcile supply on reliable provider state/quota change messages", move |msg| {
            let s = s.clone();
            async move { s.notify_provider_changed(msg.data).await }
        });
    }
    {
        let s = svc.clone();
        domain.handler("handle_gitea_webhook", "Verify Gitea System Webhook signature and wake reconcile worker (A01)", move |msg| {
            let s = s.clone();
            async move { s.handle_gitea_webhook(msg.data).await }
        });
    }

    // Watch KernelObserver domain lifecycle events serially through a bounded/unbounded channel
    // so stream_id + revision ordering is strictly preserved (fixes R05).
    {
        let (obs_tx, mut obs_rx) = tokio::sync::mpsc::unbounded_channel();
        let s = svc.clone();
        tokio::spawn(async move {
            while let Some(payload) = obs_rx.recv().await {
                s.handle_observer_event(payload).await;
            }
        });
        domain.on_observation(move |payload| {
            let _ = obs_tx.send(payload);
        });
    }

    // Pure event-driven serial reconcile worker (wakes only on Notify, zero polling; fixes R04).
    {
        let s = svc.clone();
        tokio::spawn(async move {
            s.run_reconcile_worker().await;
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
                    let _ = s_bg.ensure_observer_subscribed().await;
                    let _ = s_bg.register_settings_with_ui(None).await;
                    // A01: Startup recovery for in-flight allocations, pending releases, uncertain
                    // resources, and retired cloud runners.
                    s_bg.recover_inflight_cloud_allocations(None).await;
                    s_bg.retry_pending_releases_and_uncertain().await;
                    if let Err(error) = s_bg.cleanup_retired_cloud_runners().await {
                        let _ = d_bg
                            .log("WARN", &format!("启动清理临时 Gitea runner 失败: {error}"), json!({}))
                            .await;
                    }
                    // Route initial startup convergence through `reconcile_worker` so transient
                    // startup failures are retried and never silently dropped (R13/A01).
                    s_bg.request_reconcile();
                    // A01: Pure event-driven capacity discovery — NO periodic Gitea queue polling!
                    // This loop ONLY retries already-known in-flight release/uncertain obligations
                    // and wakes `reconcile_worker` if a previous pass ended unconverged.
                    let mut slow_recovery_ticks = 0u64;
                    loop {
                        s_bg.retry_pending_releases_and_uncertain().await;
                        slow_recovery_ticks += 1;
                        if s_bg.reconcile_unconverged.load(std::sync::atomic::Ordering::Acquire)
                            && slow_recovery_ticks % 6 == 0
                        {
                            s_bg.reconcile_wakeup.notify_one();
                        }
                        tokio::time::sleep(Duration::from_secs(5)).await;
                    }
                });
                Ok(())
            },
            move || async move {
                let mut rt = svc_close.runtime.lock().await;
                rt.daemons.stop_all().await;
                Ok(())
            },
        )
        .await?;

    Ok(())
}
