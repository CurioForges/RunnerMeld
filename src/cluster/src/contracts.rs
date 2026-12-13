//! Published Kernel v0.0.8 contracts for the Cluster domain.
use crate::reconciler::{build_settings_schema, redacted_config_json, ClusterConfig};
use serde_json::{json, Value};

const TIME: &str = "2026-01-01T00:00:00Z";

fn record(required: Value, optional: Value) -> Value {
    let required = required.as_object().expect("required properties");
    let mut properties = required.clone();
    properties.extend(optional.as_object().expect("optional properties").clone());
    json!({"type":"object", "required":required.keys().collect::<Vec<_>>(), "properties":properties})
}

fn object(required: Value) -> Value {
    record(required, json!({}))
}

fn array(items: Value) -> Value {
    json!({"type":"array", "items":items})
}

fn string() -> Value {
    json!({"type":"string"})
}

fn nullable_string() -> Value {
    json!({"type":["string","null"]})
}

fn id() -> Value {
    json!({"type":"string", "minLength":1})
}

fn count() -> Value {
    json!({"type":"integer", "minimum":0})
}

fn boolean() -> Value {
    json!({"type":"boolean"})
}

fn empty() -> Value {
    json!({"const":{}})
}

fn contract(
    purpose: &str,
    message: &str,
    input: Value,
    output: Value,
    data: Value,
    result: Value,
) -> Value {
    json!({
        "purpose":purpose, "version":1,
        "messages":[{
            "message_type":message, "params_schema":empty(), "data_schema":input, "result_schema":output,
            "example":{"params":{}, "data":data, "result":result}
        }]
    })
}

pub(crate) fn get_config_schema() -> Value {
    let fields = object(json!({"key":id(), "widget":id(), "label":id()}));
    let sections = object(json!({
        "section_id":id(), "title":id(),
        "fields":{"type":"array","minItems":1,"items":fields}
    }));
    contract(
        "Read Cluster's declarative settings fields",
        "GetConfigSchema",
        empty(),
        record(
            json!({"group_title":id(), "sections":{"type":"array","minItems":1,"items":sections}}),
            json!({"group_description":string(), "order":{"type":"integer"}}),
        ),
        json!({}),
        build_settings_schema(),
    )
}

fn config_values() -> Value {
    object(json!({
        "gitea_url":string(), "allow_instance_token_lookup":boolean(), "webhook_callback_url":string(),
        "default_registration_token":{"const":""}, "default_registration_token_configured":boolean(),
        "default_registration_token_hint":string(),
        "admin_api_token":{"const":""}, "admin_api_token_configured":boolean(), "admin_api_token_hint":string(),
        "webhook_secret":{"const":""}, "webhook_secret_configured":boolean(), "webhook_secret_hint":string(),
        "gitea_token_status":id(), "gitea_hook_status":id(), "gitea_setup_error":string(),
    }))
}

fn example_config() -> Value {
    redacted_config_json(&ClusterConfig {
        gitea_url: "http://127.0.0.1:1".into(),
        ..Default::default()
    })
}

pub(crate) fn get_config() -> Value {
    contract(
        "Read redacted Cluster settings",
        "GetConfig",
        empty(),
        object(json!({"values":config_values()})),
        json!({}),
        json!({"values":example_config()}),
    )
}

pub(crate) fn set_config() -> Value {
    let values = record(
        json!({}),
        json!({
            "gitea_url":string(), "webhook_callback_url":string(), "default_registration_token":string(),
            "admin_api_token":string(), "webhook_secret":string(), "allow_instance_token_lookup":boolean(),
        }),
    );
    contract(
        "Apply a partial Cluster settings update",
        "SetConfig",
        json!({
            "type":"object", "properties":{"operation_id":string()},
            "if":{"required":["values"]},
            "then":object(json!({"values":values})), "else":values,
        }),
        object(json!({"updated":{"const":true}, "values":config_values()})),
        json!({"values":{"gitea_url":"http://127.0.0.1:1"}}),
        json!({"updated":true, "values":example_config()}),
    )
}

pub(crate) fn reconcile() -> Value {
    let plan = object(json!({
        "matched_jobs":count(), "unfulfilled_demand":count(),
        "target_capacity":array(object(json!({"provider_id":id(),"spec_id":id(),"desired":count()}))),
    }));
    contract(
        "Reconcile runner availability from current Provider and Gitea facts",
        "ReconcileCluster",
        empty(),
        object(json!({
            "status":{"enum":["converged","unknown","progressing","blocked"]},
            "reconciled":boolean(), "partial_convergence":boolean(), "incomplete_actions":array(id()),
            "capacity_plan":{"anyOf":[{"type":"null"},plan]}, "total_runners":count(), "online_runners":count(),
            "changed_runners":array(id()), "observed_at":id(),
        })),
        json!({}),
        json!({
            "status":"converged", "reconciled":true, "partial_convergence":false,
            "incomplete_actions":[], "capacity_plan":{"matched_jobs":0,"unfulfilled_demand":0,"target_capacity":[]},
            "total_runners":0, "online_runners":0, "changed_runners":[], "observed_at":TIME,
        }),
    )
}

fn provider_id() -> Value {
    json!({"type":"string", "pattern":"^provider_"})
}

pub(crate) fn register_provider() -> Value {
    contract(
        "Accept startup registration from a Provider",
        "RegisterProvider",
        object(json!({"provider_id":provider_id()})),
        object(json!({
            "accepted":{"const":true}, "registered":{"const":true},
            "reconcile_queued":{"const":true}, "provider_id":provider_id(),
        })),
        json!({"provider_id":"provider_fixture"}),
        json!({"accepted":true, "registered":true, "reconcile_queued":true, "provider_id":"provider_fixture"}),
    )
}

pub(crate) fn notify_provider_changed() -> Value {
    let fact = record(
        json!({"version":count(), "allocation_id":id(), "resource_id":id(), "state":id()}),
        json!({"release_confirmed_at":string(), "compute_usage":object(json!({"duration_ms":count(),"source":id()}))}),
    );
    let input = record(
        json!({"provider_id":provider_id()}),
        json!({"category":string(), "record_id":nullable_string(), "resource_fact":fact}),
    );
    contract(
        "Queue reconciliation after Provider changes and retain any owned resource fact",
        "NotifyProviderChanged",
        input,
        object(json!({
            "accepted":{"const":true}, "acknowledged":{"const":true}, "reconcile_queued":{"const":true},
            "provider_id":provider_id(), "resource_fact_status":nullable_string(),
        })),
        json!({"provider_id":"provider_fixture", "category":"quota", "record_id":"current"}),
        json!({
            "accepted":true, "acknowledged":true, "reconcile_queued":true, "provider_id":"provider_fixture",
            "resource_fact_status":null,
        }),
    )
}

pub(crate) fn handle_gitea_webhook() -> Value {
    contract(
        "Verify a Gitea System Webhook and queue reconciliation for Actions events",
        "HandleGiteaWebhook",
        record(
            json!({
                "event":string(), "delivery_id":string(), "signature":string(), "raw_body":string(),
            }),
            json!({"hook_owner":string()}),
        ),
        object(json!({
            "accepted":boolean(), "ignored":boolean(), "event":string(), "delivery_id":string(),
        })),
        json!({
            "event":"ping", "delivery_id":"fixture-delivery", "raw_body":r#"{"repository":{"full_name":"fixture/runner-meld"},"zen":"fixture"}"#,
            "signature":"b916396ea24c1b3bc4d78a8a958fce0efc12d7c096fe49af2cd34baae3c1a5d7",
        }),
        json!({"accepted":false, "ignored":true, "event":"ping", "delivery_id":"fixture-delivery"}),
    )
}

fn resource_refs() -> Value {
    json!({"type":"array", "maxItems":50, "items":object(json!({
        "provider_id":id(), "resource_id":id(), "allocation_id":id(),
    }))})
}

fn job() -> Value {
    record(
        json!({"allocation_id":id(), "provider_id":id(), "resource_id":id(), "job_id":count()}),
        json!({
            "runner_id":count(), "spec_id":id(), "name":nullable_string(), "url":nullable_string(),
            "runner_name":nullable_string(), "status":string(), "conclusion":nullable_string(),
            "phase":string(), "started_at_ms":{"type":["integer","null"]},
            "duration_ms":{"type":["integer","null"]}, "completed_at_ms":{"type":["integer","null"]},
            "resource_state":nullable_string(), "release_confirmed_at":nullable_string(),
        }),
    )
}

fn matrix_fields() -> Value {
    let slot = record(
        json!({"runner_id":id(), "spec_id":id(), "provider_id":id(), "matrix_state":id(), "index":count()}),
        json!({"os":nullable_string(), "arch":nullable_string(), "pool_id":nullable_string()}),
    );
    json!({
        "runners":array(slot.clone()), "matrix_slots":array(slot), "resource_jobs":array(job()),
        "history_unavailable":boolean(), "unavailable_supply":array(id()),
    })
}

fn example_matrix() -> Value {
    json!({
        "runners":[], "matrix_slots":[], "resource_jobs":[], "history_unavailable":false, "unavailable_supply":[],
    })
}

pub(crate) fn get_runner_matrix() -> Value {
    contract(
        "Read runner slots and the job facts for the requested resources",
        "GetRunnerMatrix",
        record(
            json!({}),
            json!({"resources":resource_refs(), "web_view":boolean()}),
        ),
        object(matrix_fields()),
        json!({}),
        example_matrix(),
    )
}

pub(crate) fn get_resource_jobs() -> Value {
    contract(
        "Read observed jobs for the requested resource identities",
        "GetResourceJobs",
        object(json!({"resources":resource_refs()})),
        object(json!({"jobs":array(job())})),
        json!({"resources":[]}),
        json!({"jobs":[]}),
    )
}

pub(crate) fn get_web_view() -> Value {
    let mut view = matrix_fields();
    let fields = view.as_object_mut().expect("matrix properties");
    fields.extend(json!({
        "domain_id":{"const":"cluster"}, "online":{"const":true}, "observed_at":id(),
        "active_tasks":array(object(json!({"allocation_id":id(),"provider_id":id(),"spec_id":id(),"phase":id()}))),
        "active_task_counts":object(json!({"creating":count(),"busy":count(),"releasing":count()})),
        "runner_spec_labels":array(object(json!({"provider_id":id(),"spec_id":id(),"labels":array(id())}))),
        "cluster_status":nullable_string(), "gitea_url":nullable_string(), "updated_at":nullable_string(),
        "gitea_setup":{"anyOf":[{"type":"null"},object(json!({"registration":id(),"webhook":id(),"diagnostic":string()}))]},
    }).as_object().expect("dashboard properties").clone());
    let mut example = example_matrix();
    example.as_object_mut().expect("empty matrix").extend(json!({
        "domain_id":"cluster", "online":true, "observed_at":TIME, "active_tasks":[],
        "active_task_counts":{"creating":0,"busy":0,"releasing":0}, "runner_spec_labels":[],
        "cluster_status":"ready", "gitea_url":"http://127.0.0.1:1", "updated_at":TIME,
        "gitea_setup":{"registration":"not_configured","webhook":"not_configured","diagnostic":""},
    }).as_object().expect("example dashboard").clone());
    contract(
        "Read the Cluster dashboard projection",
        "GetDashboardView",
        empty(),
        object(json!({"version":{"const":1},"revision":count(),"view":object(view)})),
        json!({}),
        json!({"version":1,"revision":1,"view":example}),
    )
}

pub(crate) fn get_web_history() -> Value {
    let history_item = json!({"allOf":[job(), object(json!({
        "allocation_started_at":id(), "status":{"const":"completed"},
    }))]});
    contract(
        "Read a page of completed tasks from Cluster's history",
        "GetWebHistory",
        record(
            json!({}),
            json!({"cursor":nullable_string(),"limit":count()}),
        ),
        object(json!({"jobs":array(history_item),"next_cursor":nullable_string()})),
        json!({"limit":20,"cursor":null}),
        json!({"jobs":[],"next_cursor":null}),
    )
}
