//! Owner projections and addressed deliveries; no Web-owned business state.
use crate::service::{extract_rows_strict, fail, now_iso, ClusterService};
use atelier_sdk::DomainExecutionFailed;
use serde_json::{json, Value};
use std::{sync::atomic::Ordering, time::Duration};

impl ClusterService {
    pub(crate) async fn get_web_view(&self, source: &str) -> Result<Value, DomainExecutionFailed> {
        if source == "web" { self.web_enabled.store(true, Ordering::Release); }
        let mut revision = self.web_revision.lock().await;
        let meta = self.sdk.storage_query(json!({"record_id":"state","limit":2})).await
            .map_err(|err| fail("storage_error", err.to_string(), true))?;
        let rows = extract_rows_strict(&meta,"cluster display status",true)
            .map_err(|err| fail("storage_error",err,true))?;
        let state = rows.first().unwrap_or(&Value::Null);
        let mut view = self.get_runner_matrix(json!({"web_view":true})).await?;
        if view["history_unavailable"] == true {
            return Err(fail("task_facts_unavailable", "Retain the last confirmed Cluster view", true));
        }
        for key in ["cluster_status", "gitea_url", "gitea_setup", "updated_at"] {
            view[key] = state[key].clone();
        }
        view["online"] = json!(true);
        view["domain_id"] = json!("cluster");
        view["observed_at"] = json!(now_iso());
        *revision = (*revision + 1).max(chrono::Utc::now().timestamp_micros());
        Ok(json!({"version":1, "revision":*revision, "view":view}))
    }

    pub(crate) async fn push_web_views(&self) {
        loop {
            self.web_dirty.notified().await;
            tokio::time::sleep(Duration::from_millis(120)).await;
            let patches = std::mem::take(&mut *self.web_task_patch.lock().await);
            for key in patches {
                if let Ok(Some(job)) = self.web_history_patch(&key).await {
                    let _ = self.sdk.request("web.accept_history", "PushHistoryTask",
                        json!({}), json!({"version":1,"job":job}), Some(Duration::from_secs(2))).await;
                }
            }
            if let Ok(view) = self.get_web_view("web").await {
                let _ = self.sdk.request("web.accept_view", "PushDashboardView",
                    json!({}), view, Some(Duration::from_secs(3))).await;
            }
        }
    }
}
