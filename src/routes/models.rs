//! `GET /v1/models`: active free-model catalog discovered from upstream.

use axum::extract::State;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use serde_json::{json, Value};

use crate::context::SharedCtx;

pub fn router() -> Router<SharedCtx> {
    Router::new().route("/v1/models", get(list_models))
}

async fn list_models(State(ctx): State<SharedCtx>) -> Response {
    let models: Vec<Value> = ctx.discovery.get_models();
    Json(json!({
        "object": "list",
        "data": models,
    }))
    .into_response()
}
