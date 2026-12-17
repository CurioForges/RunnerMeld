//! RunnerMeld `cluster` domain (Rust + packaged `atelier-sdk` 0.0.7).
//!
//! Owns durable one-shot supply requests and allocation ledgers in `store_cluster`.
//! Reads authoritative supply from the owning Provider and leaves dispatch to Gitea.

mod allocation;
mod gitea_client;
mod management;
mod peer_watcher;
mod reconcile_service;
mod runner_matrix;
mod resource_jobs;
mod reconciler;
mod service;
mod supply_tasks;
mod web_view;

use atelier_sdk::AtelierDomain;
use reconciler::build_settings_schema;
use service::ClusterService;
use std::sync::Arc;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let domain = AtelierDomain::new("cluster");
    let svc = Arc::new(ClusterService::new(domain.clone()));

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
        domain.handler("reconcile", "Advance persisted supply requests and reconcile existing allocations", move |_msg| {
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
            async move { s.notify_provider_changed(&msg.source_domain, msg.data).await }
        });
    }
    {
        let s = svc.clone();
        domain.handler("handle_gitea_webhook", "Verify Gitea System Webhook and durably enqueue a queued job", move |msg| {
            let s = s.clone();
            async move { s.handle_gitea_webhook(msg.data).await }
        });
    }

    {
        let s = svc.clone();
        domain.handler("get_runner_matrix", "Read Cluster runner slot states without scheduling", move |msg| {
            let s = s.clone();
            async move { s.get_runner_matrix(msg.data).await }
        });
    }

    {
        let s = svc.clone();
        domain.handler("get_resource_jobs", "Read observed Gitea jobs for compute resources", move |msg| {
            let s = s.clone();
            async move { s.get_resource_jobs(msg.data).await }
        });
    }

    {
        let s = svc.clone();
        domain.handler("get_web_view", "Read Cluster dashboard snapshot", move |msg| {
            let s = s.clone();
            async move { s.get_web_view(&msg.source_domain).await }
        });
    }
    {
        let s = svc.clone();
        domain.handler("get_web_history", "Read a page of completed tasks owned by Cluster", move |msg| {
            let s = s.clone();
            async move { s.get_web_history(msg.data).await }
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
                let web = svc_start.clone();
                tokio::spawn(async move { web.push_web_views().await; });
                let s_bg = svc_start.clone();
                tokio::spawn(async move {
                    let _ = s_bg.ensure_observer_subscribed().await;
                    let _ = s_bg.register_settings_with_ui(None).await;
                    let _ = s_bg.resume_gitea_setup().await;
                    s_bg.request_reconcile();
                });
                Ok(())
            },
            || async { Ok(()) },
        )
        .await?;

    Ok(())
}
