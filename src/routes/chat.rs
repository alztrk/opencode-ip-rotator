//! `POST /v1/chat/completions`, `/v1/messages`, `/v1/responses`.

use axum::body::Body;
use axum::extract::State;
use axum::response::Response;
use axum::routing::post;
use axum::Router;
use http::header::CONTENT_LENGTH;
use http::{HeaderMap, StatusCode};
use serde_json::Value;

use crate::context::SharedCtx;
use crate::upstream::shape::apply_free_request_shape;
use crate::upstream::transport::{forward_upstream_request, CollectorKind};

use super::{detail_error, py_truthy};

pub const MAX_BODY_BYTES: usize = 2_000_000;

pub fn router() -> Router<SharedCtx> {
    Router::new()
        .route("/v1/chat/completions", post(chat_completions))
        .route("/v1/messages", post(messages))
        .route("/v1/responses", post(responses))
}

/// Mirror `_read_payload`: size-check, parse JSON, require an object.
async fn read_payload(headers: &HeaderMap, body: Body) -> Result<Value, Response> {
    if let Some(length) = headers
        .get(CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|text| text.trim().parse::<i64>().ok())
    {
        if length > MAX_BODY_BYTES as i64 {
            return Err(detail_error(
                StatusCode::PAYLOAD_TOO_LARGE,
                "Request body too large",
            ));
        }
    }
    let bytes = match axum::body::to_bytes(body, MAX_BODY_BYTES).await {
        Ok(bytes) => bytes,
        Err(_) => {
            return Err(detail_error(
                StatusCode::PAYLOAD_TOO_LARGE,
                "Request body too large",
            ))
        }
    };
    let payload: Value = match serde_json::from_slice(&bytes) {
        Ok(value) => value,
        Err(_) => {
            return Err(detail_error(
                StatusCode::BAD_REQUEST,
                "Request body must contain valid JSON",
            ))
        }
    };
    if !payload.is_object() {
        return Err(detail_error(
            StatusCode::BAD_REQUEST,
            "Request body must be a JSON object",
        ));
    }
    Ok(payload)
}

async fn chat_completions(
    State(ctx): State<SharedCtx>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    let mut payload = match read_payload(&headers, body).await {
        Ok(payload) => payload,
        Err(response) => return response,
    };
    let client_wants_stream = py_truthy(payload.get("stream"));
    apply_free_request_shape(&mut payload, "chat", &ctx.config, None);
    let target_url = ctx.config.chat_completions_url.clone();
    forward_upstream_request(
        ctx.clone(),
        "chat_completions",
        &target_url,
        &mut payload,
        &headers,
        CollectorKind::Chat,
        Some(client_wants_stream),
    )
    .await
}

async fn messages(State(ctx): State<SharedCtx>, headers: HeaderMap, body: Body) -> Response {
    let mut payload = match read_payload(&headers, body).await {
        Ok(payload) => payload,
        Err(response) => return response,
    };
    let client_wants_stream = py_truthy(payload.get("stream"));
    apply_free_request_shape(&mut payload, "messages", &ctx.config, None);
    let target_url = ctx.config.anthropic_messages_url.clone();
    forward_upstream_request(
        ctx.clone(),
        "anthropic_messages",
        &target_url,
        &mut payload,
        &headers,
        CollectorKind::AnthropicMessages,
        Some(client_wants_stream),
    )
    .await
}

async fn responses(State(ctx): State<SharedCtx>, headers: HeaderMap, body: Body) -> Response {
    let mut payload = match read_payload(&headers, body).await {
        Ok(payload) => payload,
        Err(response) => return response,
    };
    let client_wants_stream = py_truthy(payload.get("stream"));
    apply_free_request_shape(&mut payload, "responses", &ctx.config, None);
    let target_url = ctx.config.responses_url.clone();
    forward_upstream_request(
        ctx.clone(),
        "responses",
        &target_url,
        &mut payload,
        &headers,
        CollectorKind::Responses,
        Some(client_wants_stream),
    )
    .await
}
