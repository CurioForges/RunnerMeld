use atelier_sdk::{AtelierDomain, DomainExecutionFailed};
use serde::Deserialize;
use serde_json::{json, Value};
use url::Url;

#[derive(Deserialize)]
struct StoredConfig {
    gitea_url: Url,
    #[serde(default)]
    allow_instance_token_lookup: bool,
    #[serde(default)]
    default_registration_token: String,
    #[serde(default)]
    admin_api_token: String,
    #[serde(default)]
    webhook_secret: String,
}

pub(crate) fn register(domain: &AtelierDomain) {
    let schema = json!({
        "group_title": "Runner Cluster",
        "group_description": "查看已保存的 Gitea 接入设置和凭据配置状态。",
        "order": 5,
        "sections": [{
            "section_id": "gitea",
            "title": "Gitea 接入配置",
            "fields": [
                {"key": "gitea_url", "widget": "text", "label": "Gitea 实例地址", "readonly": true},
                {"key": "allow_instance_token_lookup", "widget": "toggle", "label": "允许查找实例注册令牌", "readonly": true},
                {"key": "default_registration_token_configured", "widget": "toggle", "label": "已配置默认注册令牌", "readonly": true},
                {"key": "admin_api_token_configured", "widget": "toggle", "label": "已配置管理员令牌", "readonly": true},
                {"key": "webhook_secret_configured", "widget": "toggle", "label": "已配置 Webhook 密钥", "readonly": true}
            ]
        }]
    });
    domain.handler(
        "get_config_schema",
        read_contract(
            "Describe the read-only Cluster configuration fields",
            "GetConfigSchema",
            json!({"const": schema}),
            schema.clone(),
        ),
        move |_| {
            let schema = schema.clone();
            async move { Ok(schema) }
        },
    );

    let reader = domain.clone();
    domain.handler(
        "get_config",
        read_contract(
            "Return saved Cluster settings and credential presence",
            "GetConfig",
            json!({
                "type": "object",
                "required": ["values"],
                "additionalProperties": false,
                "properties": {"values": {
                    "type": "object",
                    "required": ["gitea_url", "allow_instance_token_lookup",
                        "default_registration_token_configured", "admin_api_token_configured",
                        "webhook_secret_configured"],
                    "additionalProperties": false,
                    "properties": {
                        "gitea_url": {"type": "string"},
                        "allow_instance_token_lookup": {"type": "boolean"},
                        "default_registration_token_configured": {"type": "boolean"},
                        "admin_api_token_configured": {"type": "boolean"},
                        "webhook_secret_configured": {"type": "boolean"}
                    }
                }}
            }),
            json!({"values": {
                "gitea_url": "https://gitea.example.invalid",
                "allow_instance_token_lookup": false,
                "default_registration_token_configured": false,
                "admin_api_token_configured": false,
                "webhook_secret_configured": false
            }}),
        ),
        move |_| {
            let reader = reader.clone();
            async move {
                let saved = reader
                    .storage_query(json!({"record_id": "global", "category": "config", "limit": 1}))
                    .await
                    .map_err(|_| {
                        failure(
                            "storage_error",
                            "Unable to read saved Cluster configuration",
                            true,
                        )
                    })?;
                config_view(&saved)
            }
        },
    );
}

fn read_contract(purpose: &str, message_type: &str, result_schema: Value, example: Value) -> Value {
    json!({
        "purpose": purpose,
        "version": 1,
        "messages": [{
            "message_type": message_type,
            "params_schema": {"const": {}},
            "data_schema": {"const": {}},
            "result_schema": result_schema,
            "example": {"params": {}, "data": {}, "result": example}
        }]
    })
}

fn config_view(saved: &Value) -> Result<Value, DomainExecutionFailed> {
    let invalid_record = || {
        failure(
            "storage_error",
            "Saved Cluster configuration is unreadable",
            false,
        )
    };
    let records = saved["items"].as_array().ok_or_else(invalid_record)?;
    let record = records.first().ok_or_else(|| {
        failure(
            "not_configured",
            "Cluster configuration has not been saved",
            false,
        )
    })?;
    let mut config = StoredConfig::deserialize(&record["data"]).map_err(|_| invalid_record())?;
    if !matches!(config.gitea_url.scheme(), "http" | "https") {
        return Err(invalid_record());
    }
    // Legacy URL values can contain user info, query parameters or a fragment.
    config
        .gitea_url
        .set_username("")
        .map_err(|_| invalid_record())?;
    config
        .gitea_url
        .set_password(None)
        .map_err(|_| invalid_record())?;
    config.gitea_url.set_query(None);
    config.gitea_url.set_fragment(None);
    Ok(json!({"values": {
        "gitea_url": config.gitea_url.as_str().trim_end_matches('/'),
        "allow_instance_token_lookup": config.allow_instance_token_lookup,
        "default_registration_token_configured": !config.default_registration_token.is_empty(),
        "admin_api_token_configured": !config.admin_api_token.is_empty(),
        "webhook_secret_configured": !config.webhook_secret.is_empty()
    }}))
}

fn failure(code: &str, message: &str, retryable: bool) -> DomainExecutionFailed {
    DomainExecutionFailed(json!({
        "code": code, "message": message, "retryable": retryable, "details": {}
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn distinguishes_missing_config_from_an_unreadable_storage_response() {
        assert_eq!(
            config_view(&json!({"items": []})).unwrap_err().0["code"],
            "not_configured"
        );
        assert_eq!(
            config_view(&json!({})).unwrap_err().0["code"],
            "storage_error"
        );
    }

    #[test]
    fn projects_old_minimal_records_and_removes_url_credentials() {
        let saved = json!({"items": [{"data": {
            "gitea_url": "https://user:password@gitea.example.invalid/site?token=secret#secret"
        }}]});
        assert_eq!(
            config_view(&saved).unwrap(),
            json!({"values": {
                "gitea_url": "https://gitea.example.invalid/site",
                "allow_instance_token_lookup": false,
                "default_registration_token_configured": false,
                "admin_api_token_configured": false,
                "webhook_secret_configured": false
            }})
        );
    }
}
