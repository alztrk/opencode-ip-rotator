//! Ported from `tests/test_model_catalog.py`: free model detection, catalog
//! parsing and catalog fetching.

use std::path::Path;

use serde_json::{json, Value};
use wiremock::matchers::{header, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

use opencode_ip_rotator::client::ClientFactory;
use opencode_ip_rotator::config::Config;
use opencode_ip_rotator::discovery::{is_free_model, parse_free_models, Discovery};

fn free_model(model_id: &str) -> Value {
    json!({
        "id": model_id,
        "object": "model",
        "created": 1793661778,
        "owned_by": "opencode",
        "name": "Big Pickle",
        "type": "chat",
        "cost": {
            "text": {
                "input": {"price": 0, "cache": {"read": 0, "write": 0}},
                "output": {"price": 0}
            }
        },
        "api": {
            "chat-completions": {
                "base_url": "https://opencode.ai/inference/openai/v1"
            }
        }
    })
}

fn paid_model(model_id: &str) -> Value {
    let mut model = free_model(model_id);
    model["cost"]["text"]["input"]["price"] = json!(5);
    model["cost"]["text"]["output"]["price"] = json!(25);
    model
}

fn model_discovery() -> Discovery {
    let mut config = Config::for_tests(Path::new("unused-model-catalog-test-data"));
    config.opencode_version = "9.9.9".to_string();
    config.opencode_channel = "latest".to_string();
    config.opencode_client_name = "cli".to_string();
    Discovery::new(config, ClientFactory::new().expect("client factory"))
}

#[test]
fn model_without_free_suffix_is_detected_via_cost() {
    assert!(is_free_model(&free_model("big-pickle")));
}

#[test]
fn paid_model_is_not_free() {
    assert!(!is_free_model(&paid_model("claude-opus-5")));
}

#[test]
fn model_without_cost_metadata_is_not_free() {
    let mut model = free_model("big-pickle");
    model.as_object_mut().unwrap().remove("cost");
    assert!(!is_free_model(&model));
}

#[test]
fn zero_input_but_paid_output_is_not_free() {
    let mut model = free_model("big-pickle");
    model["cost"]["text"]["output"]["price"] = json!(1.2);
    assert!(!is_free_model(&model));
}

#[test]
fn boolean_price_is_not_treated_as_zero() {
    let mut model = free_model("big-pickle");
    model["cost"]["text"]["input"]["price"] = json!(false);
    assert!(!is_free_model(&model));
}

#[test]
fn only_free_chat_models_are_returned() {
    let payload = json!({
        "object": "list",
        "data": [
            free_model("big-pickle"),
            paid_model("claude-opus-5"),
            free_model("beam-free"),
        ]
    });
    let models = parse_free_models(&payload);
    let ids: Vec<&str> = models
        .iter()
        .filter_map(|model| model["id"].as_str())
        .collect();
    assert_eq!(ids, vec!["big-pickle", "beam-free"]);
}

#[test]
fn non_chat_models_are_excluded() {
    let mut embedding = free_model("embed-1");
    embedding["type"] = json!("embedding");
    let payload = json!({"data": [embedding, free_model("big-pickle")]});
    let models = parse_free_models(&payload);
    assert_eq!(models.len(), 1);
    assert_eq!(models[0]["id"], json!("big-pickle"));
}

#[test]
fn all_upstream_model_fields_are_preserved() {
    let mut source_model = free_model("big-pickle");
    source_model["description"] = json!("Reasoning model");
    source_model["limit"] = json!({"context": 200000, "output": 32000});
    source_model["capabilities"] = json!({"tools": {"supported": true}});
    let payload = json!({"data": [source_model.clone()]});
    let model = &parse_free_models(&payload)[0];
    assert_eq!(model, &source_model);
}

#[test]
fn duplicate_ids_are_removed() {
    let payload = json!({"data": [free_model("big-pickle"), free_model("big-pickle")]});
    assert_eq!(parse_free_models(&payload).len(), 1);
}

#[test]
fn invalid_payloads_return_empty_list() {
    for payload in [
        Value::Null,
        json!({}),
        json!({"data": "nope"}),
        json!({"data": [{"id": "missing-cost"}]}),
    ] {
        assert!(parse_free_models(&payload).is_empty(), "payload: {payload}");
    }
}

#[tokio::test]
async fn catalog_is_requested_with_public_credentials() {
    let server = MockServer::start().await;
    let payload = json!({"data": [free_model("big-pickle")]});
    Mock::given(method("GET"))
        .and(path("/inference/v1/models"))
        .and(header("authorization", "Bearer public"))
        .and(header("accept", "application/json"))
        .and(header("user-agent", "opencode/latest/9.9.9/cli"))
        .respond_with(ResponseTemplate::new(200).set_body_json(payload))
        .expect(1)
        .mount(&server)
        .await;

    let discovery = model_discovery();
    let url = format!("{}/inference/v1/models", server.uri());
    let models = discovery
        .fetch_free_models(&url)
        .await
        .expect("catalog response");
    let ids: Vec<&str> = models
        .iter()
        .filter_map(|model| model["id"].as_str())
        .collect();
    assert_eq!(ids, vec!["big-pickle"]);
    server.verify().await;
}

#[tokio::test]
async fn network_errors_propagate_to_caller() {
    let server = MockServer::start().await;
    let base = server.uri();
    drop(server);
    let discovery = model_discovery();
    let error = discovery
        .fetch_free_models(&format!("{base}/models"))
        .await
        .expect_err("connection should fail");
    assert!(!error.to_string().is_empty(), "error should carry context");
}

#[tokio::test]
async fn malformed_json_is_an_error() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/models"))
        .respond_with(ResponseTemplate::new(200).set_body_string("not json"))
        .mount(&server)
        .await;

    let discovery = model_discovery();
    let result = discovery
        .fetch_free_models(&format!("{}/models", server.uri()))
        .await;
    assert!(result.is_err(), "malformed JSON must not be accepted");
}

#[tokio::test]
async fn non_success_catalog_status_is_an_error() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/models"))
        .respond_with(ResponseTemplate::new(500).set_body_string("boom"))
        .mount(&server)
        .await;

    let discovery = model_discovery();
    let error = discovery
        .fetch_free_models(&format!("{}/models", server.uri()))
        .await
        .expect_err("HTTP 500 should be reported");
    assert!(
        error.to_string().contains("500"),
        "unexpected error: {error}"
    );
}
