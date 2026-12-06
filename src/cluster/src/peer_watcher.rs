//! Generic cross-domain peer lifecycle tracker powered by `KernelObserver`
//! (`DomainStatusChanged` / `DomainStateSnapshot` with monotonic `generation`).
//!
//! Replaces best-effort `kernel.notify` subscriptions for business coordination:
//! - On startup, attempts registration with each target domain.
//! - If a target is offline or restarts (new `generation`), automatically re-registers
//!   as soon as the kernel reports the target `active`.

use serde_json::Value;
use std::collections::HashMap;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObservedDomainState {
    pub domain_id: String,
    pub generation: u64,
    pub status: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PeerTransition {
    /// Target is `active` at a generation we have not yet registered with (initial online or restart).
    NeedsRegister { generation: u64 },
    /// Target transitioned out of `active` (stopped/offline).
    WentOffline,
}

/// Extract normalized domain state records from a `KernelObserver` event payload
/// (`DomainStatusChanged` or `DomainStateSnapshot`) or a `query_runtime` response.
pub fn extract_observed_domain_states(payload: &Value) -> Vec<ObservedDomainState> {
    let event = payload
        .get("data")
        .filter(|v| v.is_object())
        .unwrap_or(payload);
    let details = event
        .get("details")
        .filter(|v| v.is_object())
        .unwrap_or(event);

    let mut out = Vec::new();
    if let Some(arr) = details.get("domains").and_then(Value::as_array) {
        for item in arr {
            if let Some(st) = parse_single_domain_state(item) {
                out.push(st);
            }
        }
    } else if let Some(obj) = details.get("domains").and_then(Value::as_object) {
        for (did, item) in obj {
            if let Some(mut st) = parse_single_domain_state(item) {
                if st.domain_id.is_empty() {
                    st.domain_id = did.clone();
                }
                out.push(st);
            }
        }
    } else if let Some(st) = parse_single_domain_state(details) {
        out.push(st);
    }
    out
}

fn parse_single_domain_state(item: &Value) -> Option<ObservedDomainState> {
    let domain_id = item
        .get("domain_id")
        .or_else(|| item.get("domain"))
        .and_then(Value::as_str)?
        .trim()
        .to_string();
    if domain_id.is_empty() {
        return None;
    }
    let status = item
        .get("status")
        .or_else(|| item.get("state"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    let generation = item
        .get("generation")
        .or_else(|| item.get("instance_id"))
        .and_then(Value::as_u64)
        .unwrap_or(0);
    Some(ObservedDomainState {
        domain_id,
        generation,
        status,
    })
}

/// Tracks the last successfully registered `generation` per target domain so that
/// initial startup races, target restarts, and transient failures always converge.
#[derive(Default)]
pub struct PeerRegistrationTracker {
    registered_generations: HashMap<String, u64>,
    last_seen_active: HashMap<String, u64>,
}

impl PeerRegistrationTracker {
    pub fn new() -> Self {
        Self::default()
    }

    /// Apply a domain state observation for a tracked target domain.
    pub fn observe(&mut self, state: &ObservedDomainState) -> Option<PeerTransition> {
        if state.status == "active" {
            self.last_seen_active.insert(state.domain_id.clone(), state.generation);
            if self.registered_generations.get(&state.domain_id) == Some(&state.generation) {
                None
            } else {
                Some(PeerTransition::NeedsRegister {
                    generation: state.generation,
                })
            }
        } else {
            let was_known = self.registered_generations.remove(&state.domain_id).is_some()
                || self.last_seen_active.remove(&state.domain_id).is_some();
            was_known.then_some(PeerTransition::WentOffline)
        }
    }

    pub fn mark_registered(&mut self, domain_id: &str, generation: u64) {
        self.registered_generations.insert(domain_id.to_string(), generation);
        self.last_seen_active.insert(domain_id.to_string(), generation);
    }

    pub fn mark_unregistered(&mut self, domain_id: &str) {
        self.registered_generations.remove(domain_id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parses_both_single_status_change_and_full_snapshot() {
        let single = json!({
            "message_type": "DomainStatusChanged",
            "details": {
                "domain_id": "web",
                "generation": 3,
                "status": "active"
            }
        });
        assert_eq!(
            extract_observed_domain_states(&single),
            vec![ObservedDomainState {
                domain_id: "web".into(),
                generation: 3,
                status: "active".into(),
            }]
        );

        let snapshot = json!({
            "message_type": "DomainStateSnapshot",
            "details": {
                "revision": 7,
                "domains": [
                    {"domain_id": "web", "instance_id": 2, "status": "active"},
                    {"domain_id": "provider_cnb", "generation": 5, "status": "stopped"}
                ]
            }
        });
        assert_eq!(
            extract_observed_domain_states(&snapshot),
            vec![
                ObservedDomainState {
                    domain_id: "web".into(),
                    generation: 2,
                    status: "active".into(),
                },
                ObservedDomainState {
                    domain_id: "provider_cnb".into(),
                    generation: 5,
                    status: "stopped".into(),
                },
            ]
        );
    }

    #[test]
    fn tracker_handles_offline_wait_online_dedup_and_restart_reregistration() {
        let mut tracker = PeerRegistrationTracker::new();

        // 1. Target offline initially -> no transition
        assert_eq!(
            tracker.observe(&ObservedDomainState {
                domain_id: "web".into(),
                generation: 1,
                status: "starting".into(),
            }),
            None
        );

        // 2. Target comes online at generation 1 -> triggers registration
        assert_eq!(
            tracker.observe(&ObservedDomainState {
                domain_id: "web".into(),
                generation: 1,
                status: "active".into(),
            }),
            Some(PeerTransition::NeedsRegister { generation: 1 })
        );

        // 3. Registration fails (not marked registered) -> subsequent snapshot still retries
        assert_eq!(
            tracker.observe(&ObservedDomainState {
                domain_id: "web".into(),
                generation: 1,
                status: "active".into(),
            }),
            Some(PeerTransition::NeedsRegister { generation: 1 })
        );

        // 4. Registration succeeds -> duplicate active snapshots for gen 1 are deduplicated
        tracker.mark_registered("web", 1);
        assert_eq!(
            tracker.observe(&ObservedDomainState {
                domain_id: "web".into(),
                generation: 1,
                status: "active".into(),
            }),
            None
        );

        // 5. Target goes offline -> clears registration and reports WentOffline
        assert_eq!(
            tracker.observe(&ObservedDomainState {
                domain_id: "web".into(),
                generation: 1,
                status: "stopped".into(),
            }),
            Some(PeerTransition::WentOffline)
        );

        // 6. Target restarts at generation 2 -> triggers re-registration
        assert_eq!(
            tracker.observe(&ObservedDomainState {
                domain_id: "web".into(),
                generation: 2,
                status: "active".into(),
            }),
            Some(PeerTransition::NeedsRegister { generation: 2 })
        );
        tracker.mark_registered("web", 2);

        // 7. Even if offline event was missed and snapshot jumps directly gen 2 -> gen 3, still re-registers!
        assert_eq!(
            tracker.observe(&ObservedDomainState {
                domain_id: "web".into(),
                generation: 3,
                status: "active".into(),
            }),
            Some(PeerTransition::NeedsRegister { generation: 3 })
        );
    }
}
