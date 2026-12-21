//! Ported from `tests/test_rate_limits.py`: error classification, 429
//! classification, Retry-After parsing, status preservation, metrics atomics.

use std::sync::Arc;
use std::thread;

use axum::response::Response;
use http::{HeaderMap, StatusCode};
use http_body_util::BodyExt;
use serde_json::{json, Value};

use opencode_ip_rotator::metrics::Metrics;
use opencode_ip_rotator::upstream::{
    classify_error, classify_upstream_429, error_to_exception, parse_retry_after,
    upstream_status_response,
};

async fn response_json(response: Response) -> Value {
    let bytes = response
        .into_body()
        .collect()
        .await
        .expect("collect response body")
        .to_bytes();
    serde_json::from_slice(&bytes).expect("JSON body")
}

#[test]
fn free_tier_error_is_recognized() {
    let payload = json!({
        "type": "error",
        "error": {
            "type": "FreeTierError",
            "message": "OpenCode's free tier can only be used from within OpenCode",
        },
    });
    assert_eq!(classify_error(&payload), Some("free_tier"));
    let error = error_to_exception(&payload, None).expect("an upstream error");
    assert_eq!(error.status_code, 403);
    assert_eq!(error.kind, "free_tier");
}

#[test]
fn free_usage_limit_is_recognized() {
    let payload = json!({
        "error": {
            "type": "FreeUsageLimitError",
            "message": "Free usage limit reached.",
        }
    });
    assert_eq!(classify_error(&payload), Some("free_usage_limit"));
    let error = error_to_exception(&payload, Some(60)).expect("an upstream error");
    assert_eq!(error.status_code, 429);
    assert_eq!(error.kind, "free_usage_limit");
    assert_eq!(error.retry_after, Some(60));
}

#[test]
fn plain_message_is_recognized() {
    let value = json!("OpenCode's free tier can only be used from within OpenCode");
    assert_eq!(classify_error(&value), Some("free_tier"));
}

#[test]
fn normal_chunk_is_not_an_error() {
    let payload = json!({"choices": [{"delta": {"content": "hello"}}]});
    assert_eq!(classify_error(&payload), None);
    assert!(error_to_exception(&payload, None).is_none());
}

#[test]
fn quota_preserves_retry_after() {
    let payload = json!({"error": {"type": "FreeUsageLimitError", "message": "quota"}});
    let (category, retry_after, returned) = classify_upstream_429(payload.clone(), Some("3600"));
    assert_eq!(category, "quota");
    assert_eq!(retry_after, Some(3600));
    assert_eq!(returned["error"]["type"], json!("FreeUsageLimitError"));
}

#[test]
fn general_rate_limit_is_not_misclassified_as_ip_block() {
    let payload = json!({"error": {"type": "RateLimitError", "message": "slow down"}});
    let (category, retry_after, _) = classify_upstream_429(payload, Some("60"));
    assert_eq!(category, "rate_limit");
    assert_eq!(retry_after, Some(60));
}

#[test]
fn invalid_retry_after_is_ignored() {
    let payload = json!({"error": {"type": "RateLimitError"}});
    let (_, retry_after, _) = classify_upstream_429(payload, Some("not-a-number"));
    assert_eq!(retry_after, None);
}

#[test]
fn unknown_error_type_uses_generic_rate_limit_category() {
    let payload = json!({"error": {"type": "unknown_limit"}});
    let (category, _, _) = classify_upstream_429(payload, None);
    assert_eq!(category, "rate_limit");
}

#[test]
fn string_or_null_error_does_not_crash_classification() {
    for payload in [
        json!({"error": "plain string"}),
        json!({"error": null}),
        json!({"error": 42}),
    ] {
        let (category, _, returned) = classify_upstream_429(payload.clone(), None);
        assert_eq!(category, "rate_limit", "payload: {payload}");
        assert_eq!(returned, payload);
    }
}

#[test]
fn quota_codes_and_text_classify_as_quota() {
    for payload in [
        json!({"error": {"type": "insufficient_quota", "message": "x"}}),
        json!({"error": {"type": "RateLimitError", "message": "usage limit reached"}}),
        json!({"error": {"type": "BudgetLimitError", "message": "x"}}),
    ] {
        let (category, _, returned) = classify_upstream_429(payload.clone(), None);
        assert_eq!(category, "quota", "payload: {payload}");
        assert_eq!(returned, payload);
    }
    // token_quota_exceeded is a throttle, not an account cap.
    let payload = json!({"error": {"type": "RateLimitError", "message": "token_quota_exceeded"}});
    let (category, _, _) = classify_upstream_429(payload, None);
    assert_eq!(category, "rate_limit");
}

#[test]
fn retry_after_parsing_and_caps() {
    assert_eq!(parse_retry_after(Some("60")), Some(60));
    assert_eq!(parse_retry_after(Some("999999999")), Some(24 * 3600));
    assert_eq!(parse_retry_after(Some("not-a-date")), None);
    assert_eq!(parse_retry_after(None), None);
    // Past HTTP-dates clamp to zero rather than producing a negative delay.
    assert_eq!(
        parse_retry_after(Some("Wed, 21 Oct 2015 07:28:00 GMT")),
        Some(0)
    );
}

#[test]
fn inc_metric_is_thread_safe() {
    let metrics = Arc::new(Metrics::new());
    let before = metrics.total_requests();
    let mut handles = Vec::new();
    for _ in 0..8 {
        let metrics = Arc::clone(&metrics);
        handles.push(thread::spawn(move || {
            for _ in 0..500 {
                metrics.inc_total();
            }
        }));
    }
    for handle in handles {
        handle.join().expect("worker thread");
    }
    assert_eq!(metrics.total_requests() - before, 4000);
}

#[tokio::test]
async fn unknown_4xx_preserves_status_instead_of_502() {
    let body = br#"{"error":{"type":"invalid_request_error","message":"prompt is too long"}}"#;
    let response = upstream_status_response(
        StatusCode::BAD_REQUEST,
        &HeaderMap::new(),
        body,
        "big-pickle",
    );
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let payload = response_json(response).await;
    assert_eq!(payload["error"]["type"], json!("invalid_request_error"));
    assert_eq!(payload["error"]["message"], json!("prompt is too long"));
}

#[tokio::test]
async fn free_tier_upstream_error_gets_structured_response() {
    let payload = json!({
        "type": "error",
        "error": {
            "type": "FreeTierError",
            "message": "OpenCode's free tier can only be used from within OpenCode",
        },
    });
    let body = serde_json::to_vec(&payload).unwrap();
    let mut headers = HeaderMap::new();
    headers.insert("retry-after", "120".parse().unwrap());
    let response = upstream_status_response(StatusCode::FORBIDDEN, &headers, &body, "big-pickle");
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    assert_eq!(
        response
            .headers()
            .get("x-upstream-error")
            .and_then(|value| value.to_str().ok()),
        Some("free_tier")
    );
    let response_body = response_json(response).await;
    assert_eq!(
        response_body["error"]["type"],
        json!("free_tier_restricted")
    );
    assert_eq!(response_body["error"]["code"], json!(403));

    // Unknown/custom error types are passed through verbatim.
    let custom = json!({"error": {"type": "some_custom_error", "message": "nope"}});
    let response = upstream_status_response(
        StatusCode::BAD_REQUEST,
        &HeaderMap::new(),
        &serde_json::to_vec(&custom).unwrap(),
        "big-pickle",
    );
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert_eq!(response_json(response).await, custom);
}

#[tokio::test]
async fn non_json_upstream_error_body_is_wrapped() {
    let response = upstream_status_response(
        StatusCode::BAD_GATEWAY,
        &HeaderMap::new(),
        b"bad gateway html",
        "big-pickle",
    );
    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    let payload = response_json(response).await;
    assert_eq!(payload["error"]["type"], json!("upstream_error"));
    assert_eq!(payload["error"]["message"], json!("bad gateway html"));
}
