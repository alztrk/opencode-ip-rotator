//! Lightweight rotator control listener (default port 8001).

use axum::extract::State;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use http::{HeaderMap, StatusCode};
use serde_json::{json, Value};

use crate::context::SharedCtx;

pub fn router() -> Router<SharedCtx> {
    Router::new()
        .route("/health", get(http_health))
        .route("/rotate", post(http_rotate))
        .route("/status", get(http_status))
}

async fn http_health(State(ctx): State<SharedCtx>) -> Response {
    Json(json!({
        "status": "healthy",
        "current_ip": ctx.rotator.current_ip(),
        "rotations": ctx.rotator.rotation_count(),
    }))
    .into_response()
}

async fn http_rotate(State(ctx): State<SharedCtx>, headers: HeaderMap) -> Response {
    let expected = ctx.config.rotator_token.trim();
    if !expected.is_empty() {
        let provided = headers
            .get("x-rotator-token")
            .and_then(|value| value.to_str().ok());
        if provided != Some(expected) {
            return (
                StatusCode::FORBIDDEN,
                Json(json!({ "status": "forbidden" })),
            )
                .into_response();
        }
    }
    let success = ctx
        .rotator
        .rotate_warp("Remote HTTP Dashboard Trigger")
        .await;
    let status = if success { "success" } else { "failed" };
    let verified_ip: Option<String> = ctx.rotator.current_ip();
    Json(json!({
        "status": status,
        "verified_ip": verified_ip,
    }))
    .into_response()
}

async fn http_status(State(ctx): State<SharedCtx>) -> Response {
    let current_ip: Option<String> = ctx.rotator.current_ip();
    let history = ctx.rotator.history();
    let body: Value = json!({
        "current_ip": current_ip,
        "rotations": ctx.rotator.rotation_count(),
        "history": history,
    });
    Json(body).into_response()
}
