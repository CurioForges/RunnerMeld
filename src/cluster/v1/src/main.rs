use atelier_sdk::{AtelierDomain, DomainExecutionFailed, DomainRequestError};
use hmac::{Hmac, Mac};
use http_body_util::{Full, Limited};
use hyper::body::{Bytes, Incoming};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use serde::Deserialize;
use serde_json::json;
use sha2::Sha256;
use std::sync::Arc;
use tokio::net::TcpListener;
use url::Url;

mod config;

#[path = "../../src/provider_contract.rs"]
mod provider_contract;

type Reply = Response<Full<Bytes>>;
const INTENT_CATEGORY: &str = "v1_request_intent";

#[derive(Deserialize)]
struct WebhookConfig {
    gitea_url: Url,
    webhook_secret: String,
}

#[derive(Deserialize)]
struct WorkflowJobEvent {
    action: String,
    workflow_job: WorkflowJob,
}

#[derive(Deserialize)]
struct WorkflowJob {
    id: u64,
    labels: Option<Vec<String>>,
}

#[tokio::main]
async fn main() -> Result<(), DomainRequestError> {
    let domain = AtelierDomain::new("cluster");
    config::register(&domain);
    domain.handler(
        "notify_provider_changed",
        provider_contract::notify_provider_changed_registration(),
        |_| async {
            Err(DomainExecutionFailed(json!({
                "code": "not_implemented",
                "message": "Provider fact consumption is not implemented",
                "retryable": false,
                "details": {}
            })))
        },
    );

    let ingress = domain.clone();
    domain
        .run_with(move || start_webhook(ingress), || async { Ok(()) })
        .await
}

async fn start_webhook(domain: AtelierDomain) -> Result<(), DomainRequestError> {
    let bindings = domain.bindings();
    let host = bindings["webhook"]["host"]
        .as_str()
        .ok_or_else(|| startup_failed("Missing managed webhook binding"))?;
    let port = bindings["webhook"]["port"]
        .as_u64()
        .and_then(|port| u16::try_from(port).ok())
        .ok_or_else(|| startup_failed("Invalid managed webhook port"))?;
    let saved = domain
        .storage_query(json!({"record_id": "global", "category": "config", "limit": 1}))
        .await?;
    let mut config: WebhookConfig = serde_json::from_value(saved["items"][0]["data"].clone())
        .map_err(|_| startup_failed("Stored Gitea URL and webhook secret are required"))?;
    if config.webhook_secret.is_empty()
        || !matches!(config.gitea_url.scheme(), "http" | "https")
        || !config.gitea_url.username().is_empty()
        || config.gitea_url.password().is_some()
    {
        return Err(startup_failed("Invalid Gitea webhook configuration"));
    }
    config.gitea_url.set_query(None);
    config.gitea_url.set_fragment(None);
    let config = Arc::new(config);

    let listener = TcpListener::bind((host, port))
        .await
        .map_err(|_| startup_failed("Cannot bind managed webhook endpoint"))?;
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let domain = domain.clone();
            let config = config.clone();
            tokio::spawn(async move {
                let service = service_fn(move |request| {
                    let domain = domain.clone();
                    let config = config.clone();
                    async move {
                        Ok::<_, std::convert::Infallible>(
                            receive_webhook(&domain, &config, request).await,
                        )
                    }
                });
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            });
        }
    });
    Ok(())
}

fn startup_failed(reason: &str) -> DomainRequestError {
    DomainRequestError {
        status: "startup_failed".into(),
        data: json!({"reason": reason}),
        message_id: None,
    }
}

async fn receive_webhook(
    domain: &AtelierDomain,
    config: &WebhookConfig,
    request: Request<Incoming>,
) -> Reply {
    if request.uri().path() != "/gitea/webhook" {
        return reply(StatusCode::NOT_FOUND, "unknown_path");
    }
    if request.method() != Method::POST {
        return reply(StatusCode::METHOD_NOT_ALLOWED, "post_required");
    }
    let (parts, body) = request.into_parts();
    let signature = parts
        .headers
        .get("x-gitea-signature")
        .and_then(|value| hex::decode(value.as_bytes()).ok());
    let Some(signature) = signature else {
        return reply(StatusCode::UNAUTHORIZED, "invalid_signature");
    };
    let Ok(body) = http_body_util::BodyExt::collect(Limited::new(body, 2 * 1024 * 1024)).await
    else {
        return reply(StatusCode::PAYLOAD_TOO_LARGE, "unreadable_body");
    };
    let body = body.to_bytes();
    let mut mac = Hmac::<Sha256>::new_from_slice(config.webhook_secret.as_bytes())
        .expect("HMAC accepts any key size");
    mac.update(&body);
    if mac.verify_slice(&signature).is_err() {
        return reply(StatusCode::UNAUTHORIZED, "invalid_signature");
    }
    if parts
        .headers
        .get("x-gitea-event")
        .and_then(|header| header.to_str().ok())
        != Some("workflow_job")
    {
        return reply(StatusCode::NOT_IMPLEMENTED, "event_not_implemented");
    }
    let Ok(event) = serde_json::from_slice::<WorkflowJobEvent>(&body) else {
        return reply(StatusCode::BAD_REQUEST, "invalid_workflow_job");
    };
    if event.action != "queued" {
        return reply(StatusCode::NOT_IMPLEMENTED, "action_not_implemented");
    }
    if event.workflow_job.id == 0 {
        return reply(StatusCode::BAD_REQUEST, "invalid_workflow_job_id");
    }

    let gitea_url = config.gitea_url.as_str().trim_end_matches('/');
    let job_id = event.workflow_job.id;
    let request_id = format!("v1:queued:{job_id}:{gitea_url}");
    let intent = json!({
        "request_id": request_id,
        "gitea_url": gitea_url,
        "source_job_id": job_id,
        "labels": event.workflow_job.labels
    });
    // The Kernel owns the unique key. A replay cannot overwrite or advance the intent.
    match domain
        .storage_insert(&request_id, INTENT_CATEGORY, intent, false)
        .await
    {
        Ok(_) => reply(StatusCode::ACCEPTED, "intent_recorded"),
        Err(_) => {
            // A failed receipt may follow a committed write. Confirm only this identity.
            let existing = domain
                .storage_query(json!({
                    "record_id": request_id,
                    "category": INTENT_CATEGORY,
                    "limit": 1
                }))
                .await;
            match existing {
                Ok(rows)
                    if rows["items"]
                        .as_array()
                        .is_some_and(|items| !items.is_empty()) =>
                {
                    reply(StatusCode::OK, "intent_already_recorded")
                }
                _ => reply(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "intent_storage_unavailable",
                ),
            }
        }
    }
}

fn reply(status: StatusCode, code: &'static str) -> Reply {
    Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .body(Full::new(Bytes::from(json!({"code": code}).to_string())))
        .expect("valid webhook response")
}
