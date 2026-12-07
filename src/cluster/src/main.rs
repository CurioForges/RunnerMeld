//! RunnerMeld `cluster` domain (Rust + packaged `atelier-sdk` 0.0.4).
//!
//! Owns logical Runner registration records, daemon availability states, and
//! execution session allocation ledgers in `store_cluster`. Reads provider specs
//! directly from `store_provider_*` via `kernel.storage` — zero state replicas
//! and zero secondary scheduling.

mod allocation;
mod authority;
mod capacity_solver;
mod one_shot;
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
use std::sync::Arc;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args_os().skip(1);
    if args.next().as_deref() == Some(std::ffi::OsStr::new("--supervise-local")) {
        let id = args.next().and_then(|a| a.into_string().ok()).ok_or("missing allocation identity")?;
        // The internal mode never accepts arbitrary working-directory names.
        if !id.strip_prefix("local-alloc-").is_some_and(|s| uuid::Uuid::parse_str(s).is_ok()) {
            return Err("invalid Local allocation identity".into());
        }
        let bin = args.next().ok_or("missing runner binary")?;
        let config = args.next().ok_or("missing runner config")?;
        daemon_manager::supervise_local_runner(&id, bin, config).await?;
        return Ok(());
    }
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
                    DaemonEvent::Wake => {
                        s.request_reconcile();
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
        domain.handler("reconcile", "Reconcile runner availability directly from store_provider_*", move |_msg| {
            let s = s.clone();
            async move { s.request_reconcile_result().await }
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

    let svc_start = svc.clone();
    domain
        .run_with(
            move || async move {
                svc_start.bootstrap().await?;
                let worker = svc_start.clone();
                tokio::spawn(async move { worker.run_reconcile_worker().await; });
                let s_bg = svc_start.clone();
                tokio::spawn(async move {
                    let _ = s_bg.ensure_observer_subscribed().await;
                    let _ = s_bg.register_settings_with_ui(None).await;
                    // Route initial startup convergence through `reconcile_worker` so transient
                    // startup failures are retried and never silently dropped (R13/A01).
                    s_bg.request_reconcile();
                });
                Ok(())
            },
            || async { Ok(()) },
        )
        .await?;

    Ok(())
}
