//! HTTP/1.1 upstream transport: forwarding, 429 rotation, SSE pass-through.

use std::time::{Duration, Instant};

use async_stream::stream;
use axum::body::Body;
use axum::response::{IntoResponse, Response};
use axum::Json;
use bytes::Bytes;
use http::header::{HeaderValue, ACCEPT, AUTHORIZATION, CONTENT_TYPE, USER_AGENT};
use http::{HeaderMap, StatusCode};
use serde_json::{json, Value};

use crate::context::SharedCtx;

use super::errors::{
    classify_upstream_429, error_to_exception, parse_retry_after, payload_from_body,
    UpstreamAPIError,
};
use super::protocol::{build_upstream_headers, bumped_user_agent};
use super::sse::{
    collect_anthropic_message, collect_chat_completion, collect_responses_api, CollectError,
    LineStream,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CollectorKind {
    Chat,
    AnthropicMessages,
    Responses,
}

fn json_response(status: StatusCode, body: Value) -> Response {
    (status, Json(body)).into_response()
}

fn error_json(status: StatusCode, message: &str, error_type: &str, code: u16) -> Response {
    json_response(
        status,
        json!({
            "error": {
                "message": message,
                "type": error_type,
                "code": code,
            }
        }),
    )
}

fn insert_header(headers: &mut HeaderMap, name: &'static str, value: &str) {
    if let Ok(header_value) = HeaderValue::from_str(value) {
        headers.insert(name, header_value);
    }
}

/// Convert an `UpstreamAPIError` into the client-facing error response.
pub fn upstream_error_response(error: &UpstreamAPIError) -> Response {
    let (status_code, error_type) = match error.kind.as_str() {
        "free_tier" => (403u16, "free_tier_restricted"),
        "free_usage_limit" => (429, "free_usage_limit"),
        "rate_limit" => (429, "rate_limit"),
        _ => (error.status_code, "upstream_error"),
    };
    let status = StatusCode::from_u16(status_code).unwrap_or(StatusCode::BAD_GATEWAY);
    let mut response = json_response(
        status,
        json!({
            "error": {
                "message": error.message,
                "type": error_type,
                "code": status_code,
            }
        }),
    );
    insert_header(response.headers_mut(), "x-upstream-error", &error.kind);
    if let Some(retry_after) = error.retry_after {
        insert_header(
            response.headers_mut(),
            "retry-after",
            &retry_after.to_string(),
        );
    }
    response
}

/// Convert a non-429 upstream error response verbatim when its shape is not
/// one of the known OpenCode error types.
pub fn upstream_status_response(
    status: StatusCode,
    headers: &HeaderMap,
    body: &[u8],
    model_name: &str,
) -> Response {
    let payload = payload_from_body(
        body,
        "upstream_error",
        &format!("Upstream returned HTTP {}.", status.as_u16()),
    );
    let retry_seconds = parse_retry_after(
        headers
            .get("retry-after")
            .and_then(|value| value.to_str().ok()),
    );
    if let Some(error) = error_to_exception(&payload, retry_seconds) {
        tracing::warn!(
            "Upstream error for model '{model_name}': kind={} status={} message={}",
            error.kind,
            status.as_u16(),
            error.message
        );
        if error.kind == "upstream_error" {
            return json_response(status, payload);
        }
        return upstream_error_response(&error);
    }
    json_response(status, payload)
}

fn truthy(value: Option<&Value>) -> bool {
    match value {
        None => false,
        Some(Value::Null) => false,
        Some(Value::Bool(value)) => *value,
        Some(Value::Number(number)) => number.as_f64() != Some(0.0),
        Some(Value::String(text)) => !text.is_empty(),
        Some(Value::Array(items)) => !items.is_empty(),
        Some(Value::Object(map)) => !map.is_empty(),
    }
}

fn rate_limit_response(category: &str, retry_seconds: Option<i64>, payload: Value) -> Response {
    let mut response = json_response(StatusCode::TOO_MANY_REQUESTS, payload);
    insert_header(response.headers_mut(), "x-rate-limit-reason", category);
    if let Some(seconds) = retry_seconds {
        insert_header(response.headers_mut(), "retry-after", &seconds.to_string());
    }
    response
}

/// Releases the flow lease and updates gauges when a stream ends (normally,
/// on error, or when the client disconnects).
struct FlowLeaseGuard {
    ctx: SharedCtx,
    lease_id: String,
    model_name: String,
    endpoint: &'static str,
    start_time: Instant,
    counted: bool,
}

impl FlowLeaseGuard {
    fn start(
        ctx: SharedCtx,
        lease_id: String,
        model_name: String,
        endpoint: &'static str,
        start_time: Instant,
    ) -> Self {
        ctx.rotator.flow_started();
        ctx.metrics.flow_started();
        Self {
            ctx,
            lease_id,
            model_name,
            endpoint,
            start_time,
            counted: true,
        }
    }
}

impl Drop for FlowLeaseGuard {
    fn drop(&mut self) {
        if !self.counted {
            return;
        }
        self.counted = false;
        self.ctx.rotator.flow_finished();
        self.ctx.metrics.flow_finished();
        self.ctx.metrics.observe_duration(
            &self.model_name,
            self.endpoint,
            self.start_time.elapsed().as_secs_f64(),
        );
        let db = self.ctx.db.clone();
        let lease_id = std::mem::take(&mut self.lease_id);
        if !lease_id.is_empty() {
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn(async move {
                    db.release_flow_lease(&lease_id).await;
                });
            }
        }
    }
}

/// Forward a request to the OpenCode upstream and return the client response.
pub async fn forward_upstream_request(
    ctx: SharedCtx,
    endpoint: &'static str,
    target_url: &str,
    payload: &mut Value,
    raw_headers: &HeaderMap,
    collector: CollectorKind,
    client_wants_stream: Option<bool>,
) -> Response {
    let start_time = Instant::now();
    ctx.metrics.inc_total();

    // Resolve the model: unknown/missing models fall back to the default.
    let raw_model = payload
        .get("model")
        .and_then(Value::as_str)
        .filter(|model| !model.is_empty())
        .map(ToOwned::to_owned);
    let discovered_ids: Vec<String> = ctx
        .discovery
        .get_models()
        .iter()
        .filter_map(|model| {
            model
                .get("id")
                .and_then(Value::as_str)
                .map(ToOwned::to_owned)
        })
        .collect();
    let model_name = match raw_model {
        Some(model) if discovered_ids.is_empty() || discovered_ids.contains(&model) => model,
        _ => ctx.discovery.default_model(),
    };
    payload["model"] = Value::String(model_name.clone());

    let client_wants_stream = client_wants_stream.unwrap_or_else(|| truthy(payload.get("stream")));
    ctx.metrics.inc_request_total(&model_name, endpoint);

    // The free tier always requires streaming upstream.
    payload["stream"] = Value::Bool(true);
    let mut headers = build_upstream_headers(&ctx.config, raw_headers, endpoint);
    // Content-Type is set below; silence unused import if headers lack it.
    let _ = CONTENT_TYPE;
    let _ = ACCEPT;
    let _ = AUTHORIZATION;

    let stream_timeout = Duration::from_secs(ctx.config.stream_timeout.max(1));
    let mut attempted_rotation = false;
    let mut attempted_version_bump = false;

    let response = loop {
        let pool = ctx.proxy_pool.clone();
        let proxies = tokio::task::spawn_blocking(move || pool.next_outbound())
            .await
            .unwrap_or(None);
        if proxies.is_none() && ctx.config.require_outbound_proxy {
            ctx.metrics.inc_failed();
            return error_json(
                StatusCode::BAD_GATEWAY,
                "No outbound proxy available (REQUIRE_OUTBOUND_PROXY=1).",
                "no_outbound_proxy",
                502,
            );
        }

        let client = match ctx
            .clients
            .build_streaming(proxies.as_deref(), stream_timeout)
        {
            Ok(client) => client,
            Err(error) => {
                ctx.metrics.inc_failed();
                tracing::error!("Failed creating upstream client for {target_url}: {error}");
                return error_json(
                    StatusCode::BAD_GATEWAY,
                    "Failed connecting to upstream.",
                    "upstream_connect_error",
                    502,
                );
            }
        };

        let response = client
            .post(target_url)
            .headers(headers.clone())
            .json(&*payload)
            .send()
            .await;
        let response = match response {
            Ok(response) => response,
            Err(error) => {
                ctx.metrics.inc_failed();
                tracing::error!("Failed connecting to upstream {target_url}: {error}");
                return error_json(
                    StatusCode::BAD_GATEWAY,
                    "Failed connecting to upstream.",
                    "upstream_connect_error",
                    502,
                );
            }
        };

        let status = response.status();

        if status.as_u16() == 426 && !attempted_version_bump {
            // Upstream raised its minimum client version: retry once with a
            // bumped minor version instead of failing every free request.
            attempted_version_bump = true;
            drop(response);
            let bumped = bumped_user_agent(&ctx.config);
            tracing::warn!("Upstream 426 (upgrade required); retrying once with {bumped}");
            if let Ok(value) = HeaderValue::from_str(&bumped) {
                headers.insert(USER_AGENT, value);
            }
            continue;
        }

        if status.as_u16() != 429 {
            break response;
        }

        let retry_header = response
            .headers()
            .get("retry-after")
            .and_then(|value| value.to_str().ok())
            .map(ToOwned::to_owned);
        let body_bytes = response.bytes().await.unwrap_or_default();
        let payload_value = payload_from_body(&body_bytes, "upstream_error", "");
        let (category, retry_seconds, error_payload) =
            classify_upstream_429(payload_value, retry_header.as_deref());

        if attempted_rotation || !ctx.config.rotate_on_429 {
            ctx.metrics.inc_rate_limited();
            ctx.metrics.inc_request_rate_limited(&model_name);
            return rate_limit_response(&category, retry_seconds, error_payload);
        }

        attempted_rotation = true;
        tracing::warn!(
            "Upstream 429 ({category}) for model '{model_name}'; triggering IP rotation and retrying once."
        );
        let rotated = ctx.rotator.trigger_ip_rotation().await;
        // Retrying on the same egress IP only helps if the proxy pool can
        // hand us a different one; otherwise return the 429 as-is.
        if !rotated && ctx.proxy_pool.size() <= 1 {
            tracing::warn!(
                "IP rotation not confirmed and no alternate proxy; returning 429 without retry. \
                 To rotate a quota-exhausted IP without Docker: install Cloudflare WARP \
                 (free, native Windows/macOS/Linux) and run this server from an \
                 Administrator terminal, or add proxies to proxies.txt. \
                 Note: public/free VPN exits are shared IPs whose daily quota is usually \
                 already exhausted by other users, so toggling a VPN rarely helps."
            );
            ctx.metrics.inc_rate_limited();
            ctx.metrics.inc_request_rate_limited(&model_name);
            return rate_limit_response(&category, retry_seconds, error_payload);
        }
    };

    let status = response.status();
    if status.as_u16() >= 400 {
        let response_headers = response.headers().clone();
        let body = response.bytes().await.unwrap_or_default();
        let result = upstream_status_response(status, &response_headers, &body, &model_name);
        ctx.metrics.inc_failed();
        return result;
    }

    // Success: record metrics.
    ctx.metrics.inc_successful();
    ctx.metrics.inc_request_success(&model_name);

    // Acquire the flow lease BEFORE reading the stream so a concurrent
    // rotation trigger cannot cut this flow mid-stream.
    let lease_id = uuid::Uuid::new_v4().simple().to_string();
    let lease_ttl = (ctx.config.stream_timeout + 60) as f64;
    if !ctx.db.acquire_flow_lease(&lease_id, lease_ttl).await {
        tracing::warn!("Could not acquire flow lease {lease_id}; stream proceeds unprotected.");
    }

    if client_wants_stream {
        let mut lines = LineStream::new(response);
        let first_line = loop {
            match lines.next_line().await {
                Ok(Some(line)) if line.is_empty() => continue,
                Ok(Some(line)) => break Some(line),
                Ok(None) => break None,
                Err(error) => {
                    ctx.db.release_flow_lease(&lease_id).await;
                    tracing::error!("Upstream stream error: {error}");
                    return error_json(
                        StatusCode::BAD_GATEWAY,
                        "Stream error from upstream.",
                        "upstream_stream_error",
                        502,
                    );
                }
            }
        };
        let Some(first_line) = first_line else {
            ctx.db.release_flow_lease(&lease_id).await;
            return error_json(
                StatusCode::BAD_GATEWAY,
                "Empty response from upstream.",
                "upstream_empty",
                502,
            );
        };

        let raw_text = String::from_utf8_lossy(&first_line).trim().to_string();
        if raw_text.starts_with('{')
            && (raw_text.contains("FreeUsageLimitError") || raw_text.contains("error"))
        {
            // Only treat it as an error when it parses and classifies as one.
            if let Ok(err_json) = serde_json::from_str::<Value>(&raw_text) {
                if err_json.is_object() && err_json.get("error").is_some() {
                    if let Some(err_exc) = error_to_exception(&err_json, None) {
                        ctx.db.release_flow_lease(&lease_id).await;
                        return upstream_error_response(&err_exc);
                    }
                }
            }
            tracing::debug!(
                "First stream chunk looks like an error but did not classify; passing through."
            );
        }

        let guard = FlowLeaseGuard::start(
            ctx.clone(),
            lease_id.clone(),
            model_name.clone(),
            endpoint,
            start_time,
        );
        let stream_ctx = ctx.clone();
        let stream = stream! {
            let _guard = guard;
            yield Ok::<Bytes, std::io::Error>(Bytes::from(
                [first_line.as_slice(), b"\n\n"].concat(),
            ));
            let mut last_lease_renewal = Instant::now();
            loop {
                match lines.next_line().await {
                    Ok(Some(line)) => {
                        if last_lease_renewal.elapsed() > Duration::from_secs(30) {
                            let _ = stream_ctx.db.acquire_flow_lease(&lease_id, lease_ttl).await;
                            last_lease_renewal = Instant::now();
                        }
                        if line.is_empty() {
                            yield Ok(Bytes::from_static(b"\n"));
                        } else {
                            let mut chunk = line;
                            chunk.extend_from_slice(b"\n\n");
                            yield Ok(Bytes::from(chunk));
                        }
                    }
                    Ok(None) => break,
                    Err(error) => {
                        tracing::warn!("Upstream stream read error: {error}");
                        break;
                    }
                }
            }
        };

        let mut response = Response::new(Body::from_stream(stream));
        *response.status_mut() = StatusCode::OK;
        let response_headers = response.headers_mut();
        insert_header(response_headers, "content-type", "text/event-stream");
        insert_header(response_headers, "cache-control", "no-cache");
        insert_header(response_headers, "x-accel-buffering", "no");
        insert_header(response_headers, "connection", "keep-alive");
        return response;
    }

    // Non-streaming request: assemble the upstream stream into final JSON.
    let mut lines = LineStream::new(response);
    let fallback_model = model_name.clone();
    let collect_future = async {
        match collector {
            CollectorKind::Chat => collect_chat_completion(&mut lines, &fallback_model).await,
            CollectorKind::AnthropicMessages => {
                collect_anthropic_message(&mut lines, &fallback_model).await
            }
            CollectorKind::Responses => collect_responses_api(&mut lines, &fallback_model).await,
        }
    };
    let collected = tokio::time::timeout(stream_timeout, collect_future).await;

    let assembled = match collected {
        Ok(Ok(assembled)) => assembled,
        Ok(Err(CollectError::Upstream(error))) => {
            ctx.db.release_flow_lease(&lease_id).await;
            return upstream_error_response(&error);
        }
        Ok(Err(CollectError::Stream(error))) => {
            ctx.db.release_flow_lease(&lease_id).await;
            tracing::error!("Failed assembling response for {model_name}: {error}");
            return error_json(
                StatusCode::BAD_GATEWAY,
                "Failed assembling response.",
                "upstream_error",
                502,
            );
        }
        Err(_) => {
            ctx.db.release_flow_lease(&lease_id).await;
            tracing::error!("Timed out assembling response for {model_name}");
            return error_json(
                StatusCode::BAD_GATEWAY,
                "Failed assembling response.",
                "upstream_error",
                502,
            );
        }
    };
    ctx.db.release_flow_lease(&lease_id).await;

    let duration = start_time.elapsed().as_secs_f64();
    ctx.metrics
        .observe_duration(&model_name, endpoint, duration);

    let usage = assembled.get("usage").and_then(Value::as_object);
    let get_usage = |keys: &[&str]| -> i64 {
        usage
            .and_then(|usage| keys.iter().find_map(|key| usage.get(*key)))
            .and_then(Value::as_i64)
            .unwrap_or(0)
    };
    let prompt_tokens = get_usage(&["prompt_tokens", "input_tokens"]);
    let completion_tokens = get_usage(&["completion_tokens", "output_tokens"]);
    ctx.db
        .record_usage(&model_name, prompt_tokens, completion_tokens, 0.0)
        .await;

    json_response(StatusCode::OK, assembled)
}
