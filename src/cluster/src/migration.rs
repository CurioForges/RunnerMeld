//! Monotonic migration of open Local records. Never guess an external instance
//! for legacy cloud work; preserve the ledger and block new side effects.
use crate::{
    allocation::AllocationRecord,
    daemon_manager::{inspect_local_runner_identity, normalize_gitea_url, LocalRunnerIdentity},
    gitea_client::{list_gitea_runners, GiteaRunner},
    reconciler::RunnerRecord,
    service::{fail, ClusterService},
};
use atelier_sdk::DomainExecutionFailed;

fn local_adoption(
    a: &AllocationRecord,
    r: &RunnerRecord,
    local: &LocalRunnerIdentity,
    remote: &[GiteaRunner],
    url: &str,
) -> Option<AllocationRecord> {
    if a.gitea_url.is_some()
        || a.provider_id != "provider_local"
        || a.runner_id != r.runner_id
        || a.spec_id != r.spec_id
        || a.provider_id != r.provider_id
        || a.gitea_runner_name
            .as_ref()
            .is_some_and(|name| name != &r.gitea_runner_name)
        || !local.matches_target(url, &r.gitea_runner_name)
    {
        return None;
    }
    let mut matching = remote
        .iter()
        .filter(|runner| runner.id == local.id || runner.name == local.name);
    let candidate = matching.next()?;
    if matching.next().is_some()
        || candidate.id != local.id
        || candidate.name != local.name
        || candidate.ephemeral
    {
        return None;
    }
    let mut adopted = a.clone();
    adopted.gitea_url = Some(normalize_gitea_url(url));
    adopted.gitea_runner_name = Some(local.name.clone());
    Some(adopted)
}

/// Historical identities only guard adoption; they never contribute capacity.
pub(crate) async fn legacy_local_capacity_unverified(
    service: &ClusterService, open: &[AllocationRecord], remote: &[GiteaRunner],
) -> Result<bool, DomainExecutionFailed> {
    if open.iter().any(|a| a.provider_id == "provider_local" && !a.is_one_shot_local()) {
        return Ok(true);
    }
    let known_allocations: std::collections::HashSet<_> = open.iter()
        .filter_map(|a| a.gitea_runner_name.as_deref()).collect();
    let visible_legacy: std::collections::HashSet<_> = remote.iter()
        .filter(|r| (r.busy || r.status == "online") && !known_allocations.contains(r.name.as_str()))
        .map(|r| r.name.as_str()).collect();
    if visible_legacy.is_empty() {
        return Ok(false);
    }
    Ok(service.load_all_runners().await?.values().any(|r|
        r.provider_id == "provider_local" && visible_legacy.contains(r.gitea_runner_name.as_str())
    ))
}

/// Target switching keeps the previous safety rule until historical Local
/// registrations can be migrated or retired with exact external evidence.
pub(crate) async fn legacy_runner_blocks_target_change(
    service: &ClusterService, current_url: &str,
) -> Result<bool, DomainExecutionFailed> {
    Ok(service.load_all_runners().await?.values().any(|r|
        r.provider_id == "provider_local"
            && (r.registration_state == "registered" || !current_url.trim().is_empty()
                || inspect_local_runner_identity(&r.runner_id).is_some())
    ))
}

impl ClusterService {
    pub(crate) async fn migrate_open_local_ownership(&self) -> Result<(), DomainExecutionFailed> {
        let open = self.load_open_allocations().await?;
        if !open.iter().any(|a| {
            a.gitea_url
                .as_deref()
                .is_none_or(|url| url.trim().is_empty())
        }) {
            return Ok(());
        }
        let cfg = self.load_config().await?;
        let unknown = || {
            fail(
                "legacy_ownership_unverified",
                "历史开放分配缺少可证明的 Gitea 实例；保留原义务并阻止创建新容量",
                false,
            )
        };
        if cfg.gitea_url.trim().is_empty() || cfg.admin_api_token.trim().is_empty() {
            return Err(unknown());
        }
        let remote = list_gitea_runners(&cfg.gitea_url, &cfg.admin_api_token)
            .await
            .map_err(|_| unknown())?;
        let _guard = self.state_lock.lock().await;
        if self.load_config().await? != cfg {
            return Err(unknown());
        }
        let runners = self.load_all_runners().await?;
        let mut blocked = false;
        for mut a in self.load_open_allocations().await? {
            if a.gitea_url
                .as_deref()
                .is_some_and(|url| !url.trim().is_empty())
            {
                continue;
            }
            if a.provider_id != "provider_local" {
                blocked = true;
                continue;
            }
            a.gitea_url = None;
            let Some(adopted) = runners.get(&a.runner_id).and_then(|r| {
                let local = inspect_local_runner_identity(&a.runner_id)?;
                local_adoption(&a, r, &local, &remote, &cfg.gitea_url)
            }) else {
                blocked = true;
                continue;
            };
            if !self.persist_allocation(&adopted).await {
                return Err(fail(
                    "legacy_adoption_failed",
                    "不能持久化已验证的历史归属",
                    true,
                ));
            }
        }
        if blocked {
            Err(unknown())
        } else {
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn migration_is_monotonic_and_does_not_rewrite_allocation_identity() {
        let a: AllocationRecord = serde_json::from_value(json!({
            "allocation_id":"alloc-old","runner_id":"local","provider_id":"provider_local","spec_id":"win",
            "resource_id":"res-old","gitea_job_id":999,"create_op_id":"create-old","release_op_id":"release-old",
            "session_phase":"unresolved_uncertain","started_at":"2026-01-01T00:00:00Z"
        })).unwrap();
        let r: RunnerRecord = serde_json::from_value(json!({
            "runner_id":"local","provider_id":"provider_local","spec_id":"win","display_name":"legacy",
            "gitea_runner_name":"rm-local","labels":[],"admin_enabled":true,"registration_state":"registered",
            "daemon_state":"offline","acquire_timeout_seconds":300,"updated_at":"2026-01-01T00:00:00Z"
        })).unwrap();
        let local = LocalRunnerIdentity {
            id: 7,
            name: "rm-local".into(),
            address: "https://old.example/".into(),
        };
        let valid = GiteaRunner {
            id: 7,
            name: "rm-local".into(),
            busy: false,
            status: "offline".into(),
            disabled: false,
            ephemeral: false,
        };
        let only = std::slice::from_ref(&valid);
        assert!(local_adoption(&a, &r, &local, only, "https://wrong.example").is_none());
        let other = GiteaRunner {
            id: 8,
            ..valid.clone()
        };
        assert!(local_adoption(&a, &r, &local, &[other], &local.address).is_none());
        let adopted = local_adoption(&a, &r, &local, only, &local.address).unwrap();
        assert_eq!(adopted.gitea_url.as_deref(), Some("https://old.example"));
        assert_eq!(adopted.resource_id, a.resource_id);
        assert_eq!(adopted.create_op_id, a.create_op_id);
        assert_eq!(adopted.release_op_id, a.release_op_id);
        assert_eq!(adopted.gitea_job_id, a.gitea_job_id);
        assert_eq!(adopted.session_phase, a.session_phase);
        assert!(local_adoption(&adopted, &r, &local, only, &local.address).is_none());
    }
}
