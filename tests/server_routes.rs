//! Ported from `tests/test_server_routes.py`: proxy and rotator HTTP routes.

use axum::body::Body;
use axum::http::{header, Request, StatusCode};
use axum::response::Response;
use axum::Router;
use http_body_util::BodyExt;
use serde_json::{json, Value};
use tempfile::{tempdir, TempDir};
use tower::ServiceExt;

use opencode_ip_rotator::config::Config;
use opencode_ip_rotator::context::{AppCtx, SharedCtx};
use opencode_ip_rotator::routes::chat::MAX_BODY_BYTES;
use opencode_ip_rotator::server::{proxy_router, rotator_router};

async fn setup() -> (TempDir, SharedCtx) {
    let dir = tempdir().expect("tempdir");
    let config = Config::for_tests(dir.path());
    let ctx = AppCtx::new(config).await.expect("app context");
    (dir, ctx)
}

async fn send(router: &Router, request: Request<Body>) -> Response {
    router
        .clone()
        .oneshot(request)
        .await
        .expect("router response")
}

async fn json_body(response: Response) -> Value {
    let bytes = response
        .into_body()
        .collect()
        .await
        .expect("body collect")
        .to_bytes();
    serde_json::from_slice(&bytes).expect("JSON body")
}

async fn text_body(response: Response) -> String {
    let bytes = response
        .into_body()
        .collect()
        .await
        .expect("body collect")
        .to_bytes();
    String::from_utf8(bytes.to_vec()).expect("UTF-8 body")
}

fn post(path: &str, headers: &[(&str, &str)], body: impl Into<Body>) -> Request<Body> {
    let mut builder = Request::builder().method("POST").uri(path);
    for (name, value) in headers {
        builder = builder.header(*name, *value);
    }
    builder.body(body.into()).expect("request")
}

#[tokio::test]
async fn health_check_and_status() {
    let (_dir, ctx) = setup().await;
    let router = proxy_router(ctx);
    for path in ["/health", "/status"] {
        let response = send(
            &router,
            Request::builder().uri(path).body(Body::empty()).unwrap(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let body = json_body(response).await;
        assert_eq!(body["status"], json!("healthy"));
        assert!(body["timestamp"].as_u64().is_some());
        assert!(body["uptime_seconds"].as_u64().is_some());
        assert_eq!(body["discovered_models_count"], json!(0));
    }
}

#[tokio::test]
async fn list_models_format() {
    let (_dir, ctx) = setup().await;
    let router = proxy_router(ctx);
    let response = send(
        &router,
        Request::builder()
            .uri("/v1/models")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let data = json_body(response).await;
    assert_eq!(data["object"], json!("list"));
    assert!(data["data"].as_array().is_some());
}

#[tokio::test]
async fn list_models_returns_all_upstream_model_fields() {
    let (_dir, ctx) = setup().await;
    let model = json!({
        "id": "big-pickle",
        "object": "model",
        "created": 1793661778,
        "owned_by": "opencode",
        "name": "Big Pickle",
        "type": "chat",
        "limit": {"context": 200000, "output": 32000},
        "capabilities": {"tools": {"supported": true}}
    });
    ctx.discovery.set_models(vec![model.clone()]);

    let response = send(
        &proxy_router(ctx),
        Request::builder()
            .uri("/v1/models")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        json_body(response).await,
        json!({"object": "list", "data": [model]})
    );
}

#[tokio::test]
async fn chat_endpoints_require_json() {
    let (_dir, ctx) = setup().await;
    let router = proxy_router(ctx);
    for path in ["/v1/chat/completions", "/v1/messages", "/v1/responses"] {
        let response = send(
            &router,
            post(path, &[("content-type", "application/json")], "not-json"),
        )
        .await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "path {path}");
        assert_eq!(
            json_body(response).await,
            json!({"detail": "Request body must contain valid JSON"}),
            "path {path}"
        );
    }
}

#[tokio::test]
async fn chat_endpoints_require_json_object() {
    let (_dir, ctx) = setup().await;
    let router = proxy_router(ctx);
    for path in ["/v1/chat/completions", "/v1/messages", "/v1/responses"] {
        for payload in ["[]", "\"text\"", "null", "42"] {
            let response = send(
                &router,
                post(path, &[("content-type", "application/json")], payload),
            )
            .await;
            assert_eq!(
                response.status(),
                StatusCode::BAD_REQUEST,
                "path {path} payload {payload}"
            );
            assert_eq!(
                json_body(response).await,
                json!({"detail": "Request body must be a JSON object"})
            );
        }
    }
}

#[tokio::test]
async fn content_length_over_limit_is_rejected() {
    let (_dir, ctx) = setup().await;
    let router = proxy_router(ctx);
    let response = send(
        &router,
        post(
            "/v1/chat/completions",
            &[
                ("content-type", "application/json"),
                ("content-length", &(MAX_BODY_BYTES + 1).to_string()),
            ],
            "{}",
        ),
    )
    .await;
    assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(
        json_body(response).await,
        json!({"detail": "Request body too large"})
    );
}

#[tokio::test]
async fn actual_body_over_limit_is_rejected() {
    let (_dir, ctx) = setup().await;
    let router = proxy_router(ctx);
    let oversized = "a".repeat(MAX_BODY_BYTES + 1);
    let response = send(
        &router,
        post(
            "/v1/chat/completions",
            &[("content-type", "application/json")],
            oversized,
        ),
    )
    .await;
    assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(
        json_body(response).await,
        json!({"detail": "Request body too large"})
    );
}

#[tokio::test]
async fn unknown_path_and_wrong_method_use_json_errors() {
    let (_dir, ctx) = setup().await;
    let router = proxy_router(ctx);

    let response = send(
        &router,
        Request::builder()
            .uri("/does-not-exist")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    assert_eq!(json_body(response).await, json!({"detail": "Not Found"}));

    let response = send(
        &router,
        Request::builder()
            .method("GET")
            .uri("/v1/chat/completions")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(
        json_body(response).await,
        json!({"detail": "Method Not Allowed"})
    );
}

#[tokio::test]
async fn dashboard_serves_embedded_html() {
    let (_dir, ctx) = setup().await;
    let response = send(
        &proxy_router(ctx),
        Request::builder()
            .uri("/dashboard")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let content_type = response
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("")
        .to_string();
    assert!(
        content_type.starts_with("text/html"),
        "content-type: {content_type}"
    );
    let body = text_body(response).await;
    assert!(body.contains("<title>OpenCode IP Rotator</title>"));
}

#[tokio::test]
async fn metrics_endpoint_serves_prometheus_text() {
    let (_dir, ctx) = setup().await;
    ctx.metrics
        .inc_request_total("big-pickle", "chat_completions");
    let router = proxy_router(ctx);
    for accept in ["text/plain", "application/openmetrics-text; version=1.0.0"] {
        let response = send(
            &router,
            Request::builder()
                .uri("/metrics")
                .header(header::ACCEPT, accept)
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response
                .headers()
                .get(header::CONTENT_TYPE)
                .and_then(|value| value.to_str().ok()),
            Some("text/plain; version=0.0.4; charset=utf-8")
        );
        let body = text_body(response).await;
        assert!(body.contains("proxy_requests_total"), "body: {body}");
        assert!(body.contains("proxy_active_flows"), "body: {body}");
    }
}

#[tokio::test]
async fn cors_headers_follow_configured_origins() {
    let dir = tempdir().unwrap();
    let mut config = Config::for_tests(dir.path());
    config.cors_allow_origins = vec!["http://allowed.example".to_string()];
    let ctx = AppCtx::new(config).await.expect("app context");
    let router = proxy_router(ctx);

    let response = send(
        &router,
        Request::builder()
            .uri("/health")
            .header(header::ORIGIN, "http://allowed.example")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
            .and_then(|value| value.to_str().ok()),
        Some("http://allowed.example")
    );

    let response = send(
        &router,
        Request::builder()
            .uri("/health")
            .header(header::ORIGIN, "http://disallowed.example")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert!(response
        .headers()
        .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
        .is_none());

    let response = send(
        &router,
        Request::builder()
            .method("OPTIONS")
            .uri("/v1/chat/completions")
            .header(header::ORIGIN, "http://allowed.example")
            .header(header::ACCESS_CONTROL_REQUEST_METHOD, "POST")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert!(
        response.status().is_success(),
        "status: {}",
        response.status()
    );
    assert_eq!(
        response
            .headers()
            .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
            .and_then(|value| value.to_str().ok()),
        Some("http://allowed.example")
    );
    assert!(response
        .headers()
        .get(header::ACCESS_CONTROL_ALLOW_METHODS)
        .is_some());
}

#[tokio::test]
async fn rotator_control_routes() {
    let dir = tempdir().unwrap();
    let mut config = Config::for_tests(dir.path());
    config.rotator_token = "secret".to_string();
    config.is_docker = true;
    config.warp_rotator_url = "http://127.0.0.1:1".to_string();
    let ctx = AppCtx::new(config).await.expect("app context");
    let router = rotator_router(ctx.clone());

    let response = send(
        &router,
        Request::builder()
            .uri("/health")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let health = json_body(response).await;
    assert_eq!(health["status"], json!("healthy"));
    assert_eq!(health["current_ip"], Value::Null);
    assert_eq!(health["rotations"], json!(0));

    ctx.rotator.set_current_ip(Some("203.0.113.7".to_string()));
    let response = send(
        &router,
        Request::builder()
            .uri("/status")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let status = json_body(response).await;
    assert_eq!(status["current_ip"], json!("203.0.113.7"));
    assert_eq!(status["rotations"], json!(0));
    assert!(status["history"].is_array());

    let response = send(&router, post("/rotate", &[], "")).await;
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    assert_eq!(json_body(response).await, json!({"status": "forbidden"}));

    let response = send(
        &router,
        post("/rotate", &[("x-rotator-token", "wrong")], ""),
    )
    .await;
    assert_eq!(response.status(), StatusCode::FORBIDDEN);

    // Routers stay isolated.
    let response = send(
        &router,
        Request::builder()
            .uri("/v1/models")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);

    let response = send(
        &proxy_router(ctx),
        Request::builder()
            .uri("/rotate")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}
