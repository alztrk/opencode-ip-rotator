//! Axum routers and graceful-serving helpers.

use std::future::Future;

use axum::http::{HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::{Json, Router};
use serde_json::json;
use tokio::net::TcpListener;
use tower_http::cors::{AllowOrigin, Any, CorsLayer};

use crate::context::SharedCtx;
use crate::routes::{chat, models, rotator_http, system};

async fn not_found() -> Response {
    (
        StatusCode::NOT_FOUND,
        Json(json!({ "detail": "Not Found" })),
    )
        .into_response()
}

async fn method_not_allowed() -> Response {
    (
        StatusCode::METHOD_NOT_ALLOWED,
        Json(json!({ "detail": "Method Not Allowed" })),
    )
        .into_response()
}

fn build_cors(origins: &[String]) -> Option<CorsLayer> {
    if origins.is_empty() {
        return None;
    }
    let parsed: Vec<HeaderValue> = origins
        .iter()
        .filter_map(|origin| HeaderValue::from_str(origin.trim()).ok())
        .collect();
    if parsed.is_empty() {
        return None;
    }
    Some(
        CorsLayer::new()
            .allow_origin(AllowOrigin::list(parsed))
            .allow_methods(Any)
            .allow_headers(Any),
    )
}

/// Build the proxy application router (chat, models, system routes).
pub fn proxy_router(ctx: SharedCtx) -> Router {
    let cors = build_cors(&ctx.config.cors_allow_origins);
    let mut router = Router::new()
        .merge(chat::router())
        .merge(models::router())
        .merge(system::router())
        .fallback(not_found)
        .method_not_allowed_fallback(method_not_allowed)
        .with_state(ctx);
    if let Some(layer) = cors {
        router = router.layer(layer);
    }
    router
}

/// Build the rotator control router (`/health`, `/rotate`, `/status`).
pub fn rotator_router(ctx: SharedCtx) -> Router {
    Router::new()
        .merge(rotator_http::router())
        .fallback(not_found)
        .method_not_allowed_fallback(method_not_allowed)
        .with_state(ctx)
}

/// Serve the proxy router on an already-bound listener until `shutdown` fires.
pub async fn serve_proxy(
    listener: TcpListener,
    ctx: SharedCtx,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> std::io::Result<()> {
    axum::serve(listener, proxy_router(ctx))
        .with_graceful_shutdown(shutdown)
        .await
}

/// Serve the rotator control router on an already-bound listener until
/// `shutdown` fires.
pub async fn serve_rotator(
    listener: TcpListener,
    ctx: SharedCtx,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> std::io::Result<()> {
    axum::serve(listener, rotator_router(ctx))
        .with_graceful_shutdown(shutdown)
        .await
}
