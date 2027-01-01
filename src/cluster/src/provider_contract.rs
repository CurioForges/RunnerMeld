use serde_json::Value;

pub(crate) fn notify_provider_changed_registration() -> Value {
    let contract: Value =
        serde_json::from_str(include_str!("../../../docs/cluster-provider-v1.json"))
            .expect("frozen Cluster/Provider contract must be valid JSON");
    contract
        .get("cluster")
        .and_then(|cluster| cluster.get("notify_provider_changed"))
        .expect("frozen contract must declare cluster.notify_provider_changed")
        .clone()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_the_entire_frozen_notify_provider_changed_registration() {
        let contract: Value =
            serde_json::from_str(include_str!("../../../docs/cluster-provider-v1.json")).unwrap();
        let registration = notify_provider_changed_registration();

        assert_eq!(registration, contract["cluster"]["notify_provider_changed"]);
        assert_eq!(registration["version"], 1);
        assert_eq!(
            registration["messages"][0]["message_type"],
            "NotifyProviderChanged"
        );
    }
}
