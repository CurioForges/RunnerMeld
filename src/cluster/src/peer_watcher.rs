//! Generic cross-domain peer lifecycle tracker powered by `KernelObserver`
//! (`DomainStatusChanged` / `DomainStateSnapshot` with `stream_id`, `revision`, and `generation`).
//!
//! Strictly follows Kernel's domain-state-observation contract:
//! - Same `stream_id`: ignore stale `revision < last_revision`.
//! - New `stream_id`: replace stream baseline and reset `last_revision`.
//! - Registration completion verifies the target generation is still current so a late RPC
//!   can never overwrite a newer generation or offline transition.

use serde_json::Value;
use std::collections::HashMap;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObservedDomainState {
    pub domain_id: String,
    pub generation: u64,
    pub status: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObservationEnvelope {
    pub stream_id: Option<String>,
    pub revision: Option<u64>,
    pub is_snapshot: bool,
    pub states: Vec<ObservedDomainState>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PeerTransition {
    /// Target is `active` at a generation we have not yet registered with (initial online or restart).
    NeedsRegister { generation: u64 },
    /// Target transitioned out of `active` (stopped/offline).
    WentOffline,
}

/// Extract normalized domain state envelope (`stream_id`, `revision`, `states`) from a
/// `KernelObserver` event (`DomainStatusChanged` / `DomainStateSnapshot`) or `query_runtime`.
pub fn extract_observation_envelope(payload: &Value) -> ObservationEnvelope {
    let event = payload
        .get("data")
        .filter(|v| v.is_object())
        .unwrap_or(payload);
    let details = event
        .get("details")
        .filter(|v| v.is_object())
        .unwrap_or(event);
    let msg_type = event
        .get("message_type")
        .or_else(|| event.get("event_type"))
        .and_then(Value::as_str)
        .unwrap_or("");
    let stream_id = details
        .get("stream_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string);
    let revision = details.get("revision").and_then(Value::as_u64);
    let is_snapshot = msg_type == "DomainStateSnapshot" || details.get("domains").is_some();

    let mut states = Vec::new();
    if let Some(arr) = details.get("domains").and_then(Value::as_array) {
        for item in arr {
            if let Some(st) = parse_single_domain_state(item) {
                states.push(st);
            }
        }
    } else if let Some(obj) = details.get("domains").and_then(Value::as_object) {
        for (did, item) in obj {
            if let Some(mut st) = parse_single_domain_state(item) {
                if st.domain_id.is_empty() {
                    st.domain_id = did.clone();
                }
                states.push(st);
            }
        }
    } else if let Some(st) = parse_single_domain_state(details) {
        states.push(st);
    }

    ObservationEnvelope {
        stream_id,
        revision,
        is_snapshot,
        states,
    }
}

pub fn extract_observed_domain_states(payload: &Value) -> Vec<ObservedDomainState> {
    extract_observation_envelope(payload).states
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

/// Tracks stream identity, monotonic revision, and registered `generation` per target domain.
#[derive(Default)]
pub struct PeerRegistrationTracker {
    stream_id: Option<String>,
    last_revision: u64,
    registered_generations: HashMap<String, u64>,
    last_seen_active: HashMap<String, u64>,
}

impl PeerRegistrationTracker {
    pub fn new() -> Self {
        Self::default()
    }

    /// Validates `stream_id` and `revision` before applying an observation envelope.
    /// Returns `false` if the envelope is stale and must be ignored.
    /// On a new `stream_id`, replaces the entire generation/registration baseline so
    /// lower or reused generations on the new stream are never blocked by old-stream state (R15).
    pub fn accept_envelope(&mut self, env: &ObservationEnvelope) -> bool {
        if let Some(ref sid) = env.stream_id {
            if self.stream_id.as_deref() != Some(sid.as_str()) {
                self.stream_id = Some(sid.clone());
                self.last_revision = env.revision.unwrap_or(0);
                self.last_seen_active.clear();
                self.registered_generations.clear();
                return true;
            }
        }
        if let Some(rev) = env.revision {
            if rev < self.last_revision {
                return false;
            }
            self.last_revision = rev;
        }
        true
    }

    pub fn current_stream_id(&self) -> Option<String> {
        self.stream_id.clone()
    }

    /// Removes tracked domains that are absent from a full `DomainStateSnapshot` (e.g. detached).
    pub fn prune_missing_from_snapshot(&mut self, present_domains: &std::collections::HashSet<&str>) -> Vec<String> {
        let missing: Vec<String> = self
            .last_seen_active
            .keys()
            .filter(|id| !present_domains.contains(id.as_str()))
            .cloned()
            .collect();
        for id in &missing {
            self.last_seen_active.remove(id);
            self.registered_generations.remove(id);
        }
        missing
    }

    /// Apply a domain state observation for a tracked target domain.
    pub fn observe(&mut self, state: &ObservedDomainState) -> Option<PeerTransition> {
        if state.status == "active" {
            // Reject stale older generation for the same domain when a newer generation is already known.
            if let Some(&known_gen) = self.last_seen_active.get(&state.domain_id) {
                if state.generation > 0 && state.generation < known_gen {
                    return None;
                }
            }
            self.last_seen_active.insert(state.domain_id.clone(), state.generation);
            if self.registered_generations.get(&state.domain_id) == Some(&state.generation) {
                None
            } else {
                Some(PeerTransition::NeedsRegister {
                    generation: state.generation,
                })
            }
        } else {
            // Ignore an offline event belonging to an older generation than the currently active one.
            if let Some(&known_gen) = self.last_seen_active.get(&state.domain_id) {
                if state.generation > 0 && state.generation < known_gen {
                    return None;
                }
            }
            let was_known = self.registered_generations.remove(&state.domain_id).is_some()
                || self.last_seen_active.remove(&state.domain_id).is_some();
            was_known.then_some(PeerTransition::WentOffline)
        }
    }

    /// Marks `domain_id` registered at `generation` ONLY if that generation is still the latest
    /// active generation (prevents a late RPC completion from overwriting a newer generation/offline state).
    pub fn mark_registered_if_current(&mut self, domain_id: &str, generation: u64) -> bool {
        match self.last_seen_active.get(domain_id).copied() {
            Some(current) if current == generation => {
                self.registered_generations.insert(domain_id.to_string(), generation);
                true
            }
            None if generation == 0 => {
                self.registered_generations.insert(domain_id.to_string(), 0);
                true
            }
            _ => false,
        }
    }

    pub fn current_active_generation(&self, domain_id: &str) -> Option<u64> {
        self.last_seen_active.get(domain_id).copied()
    }

    pub fn is_registered(&self, domain_id: &str, generation: u64) -> bool {
        self.registered_generations.get(domain_id) == Some(&generation)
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
                "domain_id": "runnermeld_web",
                "generation": 3,
                "revision": 9,
                "status": "active"
            }
        });
        let env = extract_observation_envelope(&single);
        assert_eq!(env.revision, Some(9));
        assert_eq!(
            env.states,
            vec![ObservedDomainState {
                domain_id: "runnermeld_web".into(),
                generation: 3,
                status: "active".into(),
            }]
        );

        let snapshot = json!({
            "message_type": "DomainStateSnapshot",
            "details": {
                "stream_id": "stream-a",
                "revision": 7,
                "domains": [
                    {"domain_id": "runnermeld_web", "instance_id": 2, "status": "active"},
                    {"domain_id": "provider_cnb", "generation": 5, "status": "stopped"}
                ]
            }
        });
        let senv = extract_observation_envelope(&snapshot);
        assert_eq!(senv.stream_id.as_deref(), Some("stream-a"));
        assert_eq!(senv.revision, Some(7));
        assert!(senv.is_snapshot);
        assert_eq!(senv.states.len(), 2);
    }

    #[test]
    fn fi07_ignores_stale_revision_stale_offline_late_rpc_and_resets_on_stream_change() {
        let mut tracker = PeerRegistrationTracker::new();

        // Stream A, revision 10: web active at gen 2
        let env10 = extract_observation_envelope(&json!({
            "message_type": "DomainStateSnapshot",
            "details": {
                "stream_id": "stream-a",
                "revision": 10,
                "domains": [{"domain_id": "runnermeld_web", "generation": 2, "status": "active"}]
            }
        }));
        assert!(tracker.accept_envelope(&env10));
        assert_eq!(tracker.observe(&env10.states[0]), Some(PeerTransition::NeedsRegister { generation: 2 }));

        // Stale revision 8 on same stream-a must be rejected
        let env8 = extract_observation_envelope(&json!({
            "message_type": "DomainStateSnapshot",
            "details": {
                "stream_id": "stream-a",
                "revision": 8,
                "domains": [{"domain_id": "runnermeld_web", "generation": 1, "status": "stopped"}]
            }
        }));
        assert!(!tracker.accept_envelope(&env8));

        // Stale offline event from older gen 1 after gen 2 is active must be ignored
        assert_eq!(
            tracker.observe(&ObservedDomainState {
                domain_id: "runnermeld_web".into(),
                generation: 1,
                status: "stopped".into(),
            }),
            None
        );

        // Late RPC completion for gen 1 cannot overwrite gen 2
        assert!(!tracker.mark_registered_if_current("runnermeld_web", 1));
        assert!(tracker.mark_registered_if_current("runnermeld_web", 2));
        assert!(tracker.is_registered("runnermeld_web", 2));

        // New stream-b replaces baseline completely: even lower generation (1 < 2) triggers re-register (R15/FI-20)
        let env_new_stream = extract_observation_envelope(&json!({
            "message_type": "DomainStateSnapshot",
            "details": {
                "stream_id": "stream-b",
                "revision": 1,
                "domains": [{"domain_id": "runnermeld_web", "generation": 1, "status": "active"}]
            }
        }));
        assert!(tracker.accept_envelope(&env_new_stream));
        assert_eq!(tracker.current_stream_id().as_deref(), Some("stream-b"));
        assert_eq!(
            tracker.observe(&env_new_stream.states[0]),
            Some(PeerTransition::NeedsRegister { generation: 1 })
        );
        assert!(tracker.mark_registered_if_current("runnermeld_web", 1));

        // Full snapshot omitting a previously active domain prunes it (e.g., after detach)
        let empty: std::collections::HashSet<&str> = std::collections::HashSet::new();
        assert_eq!(tracker.prune_missing_from_snapshot(&empty), vec!["runnermeld_web".to_string()]);
        assert_eq!(tracker.current_active_generation("runnermeld_web"), None);
    }
}
