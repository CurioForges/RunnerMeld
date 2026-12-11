//! Owner projections and addressed deliveries; no Web-owned business state.
use crate::service::{extract_rows_strict, fail, now_iso, ClusterService};
use atelier_sdk::DomainExecutionFailed;
use serde_json::{json, Value};
use std::{collections::BTreeSet, sync::atomic::Ordering, time::Duration};

const PATCH_LIMIT: usize = 128;

pub(crate) enum HistoryDelivery {
    Patches(BTreeSet<String>),
    Reload,
}

impl Default for HistoryDelivery {
    fn default() -> Self { Self::Patches(BTreeSet::new()) }
}

impl HistoryDelivery {
    pub(crate) fn insert(&mut self, key: String) {
        if let Self::Patches(keys) = self {
            keys.insert(key);
            if keys.len() > PATCH_LIMIT {
                *self = Self::Reload;
            }
        }
    }

    fn is_empty(&self) -> bool {
        matches!(self, Self::Patches(keys) if keys.is_empty())
    }

    fn restore(&mut self, pending: Self) {
        match pending {
            Self::Patches(keys) => {
                for key in keys { self.insert(key); }
            }
            Self::Reload => *self = Self::Reload,
        }
    }
}

impl ClusterService {
    pub(crate) fn mark_web_view_pending(&self) {
        self.web_view_pending.store(true, Ordering::Release);
        self.web_dirty.notify_one();
    }

    pub(crate) async fn get_web_view(&self, source: &str) -> Result<Value, DomainExecutionFailed> {
        if source == "web" {
            self.web_enabled.store(true, Ordering::Release);
            if self.web_view_pending.load(Ordering::Acquire) || !self.web_task_patch.lock().await.is_empty() {
                self.web_dirty.notify_one();
            }
        }
        self.build_web_view().await
    }

    async fn build_web_view(&self) -> Result<Value, DomainExecutionFailed> {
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

    async fn send_history(&self, data: Value) -> bool {
        self.sdk.request("web.accept_history", "PushHistoryTask", json!({}), data,
            Some(Duration::from_secs(2))).await.is_ok_and(|receipt| receipt.data["accepted"] == true)
    }

    async fn deliver_history(&self, pending: &mut HistoryDelivery) -> bool {
        match pending {
            HistoryDelivery::Reload => self.send_history(json!({"version":1,"reload":true})).await,
            HistoryDelivery::Patches(keys) => {
                while let Some(key) = keys.first() {
                    match self.web_history_patch(key).await {
                        Ok(Some(job)) => {
                            if !self.send_history(json!({"version":1,"job":job})).await { return false; }
                        }
                        // A provisional completed event can precede allocation
                        // identity binding. A reload reads the canonical page.
                        Ok(None) => {
                            *pending = HistoryDelivery::Reload;
                            return self.send_history(json!({"version":1,"reload":true})).await;
                        }
                        Err(_) => return false,
                    }
                    keys.pop_first();
                }
                true
            }
        }
    }

    pub(crate) async fn push_web_views(&self) {
        loop {
            self.web_dirty.notified().await;
            let mut view_pending = false;
            let mut pending = HistoryDelivery::default();
            // Retry only delivery already triggered by an owner change.
            for delay in [120, 250, 1_000, 4_000] {
                tokio::time::sleep(Duration::from_millis(delay)).await;
                view_pending |= self.web_view_pending.swap(false, Ordering::AcqRel);
                pending.restore(std::mem::take(&mut *self.web_task_patch.lock().await));
                if view_pending {
                    if let Ok(view) = self.build_web_view().await {
                        view_pending = !self.sdk.request("web.accept_view", "PushDashboardView",
                            json!({}), view, Some(Duration::from_secs(3))).await
                            .is_ok_and(|receipt| receipt.data["accepted"] == true);
                    }
                }
                if self.deliver_history(&mut pending).await {
                    pending = HistoryDelivery::default();
                    if !view_pending { break; }
                }
            }
            if view_pending {
                self.web_view_pending.store(true, Ordering::Release);
            }
            self.web_task_patch.lock().await.restore(pending);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn queue_overflow_retains_a_history_reload_through_retry() {
        let mut current = HistoryDelivery::default();
        for id in 0..=PATCH_LIMIT {
            current.insert(format!("resource-job:{id}"));
        }
        assert!(matches!(current, HistoryDelivery::Reload));
        let pending = std::mem::take(&mut current);
        current.insert("resource-job:new".into());
        current.restore(pending);
        assert!(matches!(current, HistoryDelivery::Reload));
    }
}
