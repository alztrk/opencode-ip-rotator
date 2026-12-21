//! End-to-end proxy tests: axum router -> upstream transport -> wiremock
//! upstream, covering request shaping over the wire, SSE aggregation and
//! pass-through, and 429-triggered rotation retries.

use axum::body::Body;
use axum::http::{header, Request, StatusCode};
use axum::Router;
use http_body_util::BodyExt;
use serde_json::{json, Value};
use tempfile::TempDir;
use tower::ServiceExt;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

use opencode_ip_rotator::config::Config;
use opencode_ip_rotator::context::{AppCtx, SharedCtx};
use opencode_ip_rotator::server::proxy_router;

const CHAT_SSE: &str = concat!(
    "data: {\"id\":\"chatcmpl-1\",\"object\":\"chat.completion.chunk\",\"created\":123,",
    "\"model\":\"big-pickle\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",",
    "\"content\":\"Hello\"}}]}\n\n",
    "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\" world\"},",
    "\"finish_reason\":\"stop\"}]}\n\n",
    "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":7,\"completion_tokens\":2,",
    "\"total_tokens\":9}}\n\n",
    "data: [DONE]\n\n"
);

async fn setup(upstream_uri: &str, modify: impl FnOnce(&mut Config)) -> (TempDir, SharedCtx) {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut config = Config::for_tests(dir.path());
    config.chat_completions_url = format!("{upstream_uri}/upstream/chat");
    config.responses_url = format!("{upstream_uri}/upstream/responses");
    config.anthropic_messages_url = format!("{upstream_uri}/upstream/messages");
    config.models_url = format!("{upstream_uri}/upstream/models");
    config.is_docker = true;
    config.rotate_on_429 = true;
    config.rotate_on_429_cooldown = 30;
    config.warp_rotator_url = "http://127.0.0.1:1".to_string();
    config.rotator_token = String::new();
    modify(&mut config);
    let ctx = AppCtx::new(config).await.expect("app context");
    (dir, ctx)
}

async fn send_json(router: &Router, body: Value) -> axum::response::Response {
    router
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .expect("router response")
}

async fn body_bytes(response: axum::response::Response) -> axum::body::Bytes {
    response
        .into_body()
        .collect()
        .await
        .expect("body collect")
        .to_bytes()
}

fn sse_template() -> ResponseTemplate {
    ResponseTemplate::new(200)
        .insert_header("content-type", "text/event-stream")
        .set_body_string(CHAT_SSE)
}

#[tokio::test]
async fn non_streaming_chat_is_shaped_and_aggregated() {
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/upstream/chat"))
        .respond_with(sse_template())
        .expect(1)
        .mount(&upstream)
        .await;

    let (_dir, ctx) = setup(&upstream.uri(), |_| {}).await;
    let router = proxy_router(ctx.clone());

    let response = send_json(
        &router,
        json!({
            "model": "big-pickle",
            "messages": [{"role": "user", "content": "Say hi"}],
            "stream": false
        }),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let payload: Value = serde_json::from_slice(&body_bytes(response).await).unwrap();
    assert_eq!(payload["id"], json!("chatcmpl-1"));
    assert_eq!(
        payload["choices"][0]["message"]["content"],
        json!("Hello world")
    );
    assert_eq!(payload["choices"][0]["finish_reason"], json!("stop"));
    assert_eq!(payload["usage"]["total_tokens"], json!(9));

    // Upstream received a shaped, forced-streaming request with OpenCode headers.
    let requests = upstream.received_requests().await.expect("requests");
    assert_eq!(requests.len(), 1);
    let request = &requests[0];
    let upstream_body: Value = serde_json::from_slice(&request.body).expect("upstream body JSON");
    assert_eq!(upstream_body["stream"], json!(true));
    assert_eq!(upstream_body["model"], json!("big-pickle"));
    let tool_names: Vec<&str> = upstream_body["tools"]
        .as_array()
        .expect("tools array")
        .iter()
        .filter_map(|tool| tool["function"]["name"].as_str())
        .collect();
    for required in ["bash", "shell", "glob", "grep", "read"] {
        assert!(tool_names.contains(&required), "missing tool {required}");
    }
    let messages = upstream_body["messages"].as_array().expect("messages");
    assert!(messages.iter().any(|message| message["content"]
        .as_str()
        .is_some_and(|text| text.contains("<env>"))));
    let headers = &request.headers;
    assert_eq!(
        headers.get("accept").and_then(|value| value.to_str().ok()),
        Some("text/event-stream")
    );
    let user_agent = headers
        .get("user-agent")
        .and_then(|value| value.to_str().ok())
        .unwrap_or("");
    assert!(
        user_agent.starts_with("opencode/"),
        "user-agent: {user_agent}"
    );
    assert!(headers.get("x-opencode-session").is_some());
    assert!(headers.get("x-opencode-client").is_some());

    // Usage was persisted for the model.
    let usage = ctx.db.load_all_usage().await;
    let recorded = usage.get("big-pickle").expect("usage entry");
    assert_eq!(recorded.prompt_tokens, 7);
    assert_eq!(recorded.completion_tokens, 2);
    assert_eq!(recorded.total_tokens, 9);
    upstream.verify().await;
}

#[tokio::test]
async fn streaming_chat_is_passed_through_as_sse() {
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/upstream/chat"))
        .respond_with(sse_template())
        .expect(1)
        .mount(&upstream)
        .await;

    let (_dir, ctx) = setup(&upstream.uri(), |_| {}).await;
    let router = proxy_router(ctx);

    let response = send_json(
        &router,
        json!({
            "model": "big-pickle",
            "messages": [{"role": "user", "content": "Say hi"}],
            "stream": true
        }),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok()),
        Some("text/event-stream")
    );
    let body = String::from_utf8(body_bytes(response).await.to_vec()).unwrap();
    assert!(body.contains("Hello"), "body: {body}");
    assert!(body.contains("data: [DONE]"), "body: {body}");
    upstream.verify().await;
}

#[tokio::test]
async fn upstream_429_rotates_once_and_retries() {
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/upstream/chat"))
        .respond_with(
            ResponseTemplate::new(429)
                .insert_header("content-type", "application/json")
                .insert_header("retry-after", "120")
                .set_body_json(json!({
                    "error": {
                        "type": "FreeUsageLimitError",
                        "message": "Free usage limit reached."
                    }
                })),
        )
        .up_to_n_times(1)
        .mount(&upstream)
        .await;
    Mock::given(method("POST"))
        .and(path("/upstream/chat"))
        .respond_with(sse_template())
        .mount(&upstream)
        .await;

    let rotator = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/rotate"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "status": "success",
            "verified_ip": "203.0.113.7"
        })))
        .expect(1)
        .mount(&rotator)
        .await;

    let rotator_uri = rotator.uri();
    let (_dir, ctx) = setup(&upstream.uri(), move |config| {
        config.warp_rotator_url = rotator_uri;
    })
    .await;
    let router = proxy_router(ctx);

    let response = send_json(
        &router,
        json!({
            "model": "big-pickle",
            "messages": [{"role": "user", "content": "retry me"}],
            "stream": false
        }),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let payload: Value = serde_json::from_slice(&body_bytes(response).await).unwrap();
    assert_eq!(
        payload["choices"][0]["message"]["content"],
        json!("Hello world")
    );

    let upstream_requests = upstream.received_requests().await.expect("requests");
    assert_eq!(upstream_requests.len(), 2, "one failed attempt + one retry");
    rotator.verify().await;
}

#[tokio::test]
async fn upstream_429_without_rotation_returns_rate_limit_details() {
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/upstream/chat"))
        .respond_with(
            ResponseTemplate::new(429)
                .insert_header("content-type", "application/json")
                .insert_header("retry-after", "120")
                .set_body_json(json!({
                    "error": {
                        "type": "FreeUsageLimitError",
                        "message": "Free usage limit reached."
                    }
                })),
        )
        .expect(1)
        .mount(&upstream)
        .await;

    let rotator = MockServer::start().await;
    let rotator_uri = rotator.uri();
    let (_dir, ctx) = setup(&upstream.uri(), move |config| {
        config.warp_rotator_url = rotator_uri;
        config.rotate_on_429 = false;
    })
    .await;
    let router = proxy_router(ctx);

    let response = send_json(
        &router,
        json!({
            "model": "big-pickle",
            "messages": [{"role": "user", "content": "no rotation"}],
            "stream": false
        }),
    )
    .await;
    assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(
        response
            .headers()
            .get("retry-after")
            .and_then(|value| value.to_str().ok()),
        Some("120")
    );
    assert_eq!(
        response
            .headers()
            .get("x-rate-limit-reason")
            .and_then(|value| value.to_str().ok()),
        Some("quota")
    );
    let payload: Value = serde_json::from_slice(&body_bytes(response).await).unwrap();
    assert_eq!(payload["error"]["type"], json!("FreeUsageLimitError"));

    assert!(
        rotator
            .received_requests()
            .await
            .unwrap_or_default()
            .is_empty(),
        "rotation must not be triggered when ROTATE_ON_429 is disabled"
    );
    upstream.verify().await;
}
