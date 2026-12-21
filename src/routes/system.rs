//! Health, metrics, dashboard and dashboard-stats endpoints.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::extract::State;
use axum::response::{Html, IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use http::header::ACCEPT;
use http::{HeaderMap, StatusCode};
use serde_json::{json, Value};

use crate::context::{AppCtx, SharedCtx};

const DASHBOARD_HTML: &str = include_str!("../../templates/dashboard.html");
const PROMETHEUS_CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

pub fn router() -> Router<SharedCtx> {
    Router::new()
        .route("/health", get(health_check))
        .route("/status", get(health_check))
        .route("/metrics", get(get_metrics))
        .route("/dashboard", get(dashboard))
        .route("/dashboard/stats", get(dashboard_stats))
}

fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_secs())
        .unwrap_or(0)
}

fn json_integer(value: Option<&Value>) -> Option<i64> {
    match value {
        Some(Value::Number(number)) => number.as_i64(),
        _ => None,
    }
}

async fn health_check(State(ctx): State<SharedCtx>) -> Response {
    let models = ctx.discovery.get_models();
    Json(json!({
        "status": "healthy",
        "timestamp": unix_now(),
        "uptime_seconds": ctx.uptime_seconds(),
        "discovered_models_count": models.len(),
    }))
    .into_response()
}

/// Query the WARP rotator's `/status`. When this process serves the rotator
/// HTTP listener itself (unified mode), fall back to local state if the
/// configured URL is unreachable.
async fn fetch_warp_status(ctx: &AppCtx) -> Option<Value> {
    let url = format!(
        "{}/status",
        ctx.config.warp_rotator_url.trim_end_matches('/')
    );
    if let Ok(client) = ctx.clients.build(None) {
        let result = client
            .get(&url)
            .header("Accept", "application/json")
            .timeout(Duration::from_secs(2))
            .send()
            .await;
        if let Ok(response) = result {
            if response.status().is_success() {
                if let Ok(payload) = response.json::<Value>().await {
                    if payload.is_object() {
                        return Some(payload);
                    }
                }
            }
        }
    }
    if ctx.rotator.http_server_started() {
        return Some(json!({
            "current_ip": ctx.rotator.current_ip(),
            "rotations": ctx.rotator.rotation_count(),
            "history": ctx.rotator.history(),
        }));
    }
    None
}

/// Probe the public IP via the default route and resolve its location.
async fn probe_ip_and_location(ctx: &AppCtx) -> (Option<String>, Value) {
    let ip = ctx.rotator.get_public_ip().await;
    let location = match ip.as_deref() {
        Some(ip) if !ip.is_empty() && ip != "Unknown" => {
            serde_json::to_value(ctx.rotator.get_ip_location(ip).await)
                .unwrap_or_else(|_| json!({}))
        }
        _ => json!({}),
    };
    (ip, location)
}

fn warp_reported_ip(warp_status: Option<&Value>) -> Value {
    warp_status
        .and_then(|status| status.get("current_ip"))
        .cloned()
        .unwrap_or(Value::Null)
}

async fn get_metrics(State(ctx): State<SharedCtx>, headers: HeaderMap) -> Response {
    let accept = headers
        .get(ACCEPT)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("");
    if accept.contains("text/plain") || accept.contains("openmetrics") {
        let body = ctx.metrics.render();
        return (
            StatusCode::OK,
            [("content-type", PROMETHEUS_CONTENT_TYPE)],
            body,
        )
            .into_response();
    }

    let ((ip, location), warp_status) =
        tokio::join!(probe_ip_and_location(&ctx), fetch_warp_status(&ctx),);
    let warp_rotations = warp_status
        .as_ref()
        .and_then(|status| status.get("rotations"))
        .and_then(|value| json_integer(Some(value)));
    let rotation_count = warp_rotations.unwrap_or_else(|| ctx.rotator.rotation_count() as i64);
    let models = ctx.discovery.get_models();
    let model_ids: Vec<Value> = models
        .iter()
        .filter_map(|model| model.get("id").and_then(Value::as_str))
        .map(|id| Value::String(id.to_string()))
        .collect();

    Json(json!({
        "total_requests": ctx.metrics.total_requests(),
        "successful_requests": ctx.metrics.successful_requests(),
        "rate_limited_requests": ctx.metrics.rate_limited_requests(),
        "failed_requests": ctx.metrics.failed_requests(),
        "rotation_count": rotation_count,
        "outbound_proxy_count": ctx.proxy_pool.size(),
        "verified_public_ip": ip,
        "ip_probe_scope": "proxy_server_default_route",
        "warp_reported_ip": warp_reported_ip(warp_status.as_ref()),
        "location": location,
        "uptime_seconds": ctx.uptime_seconds(),
        "discovered_models": model_ids,
    }))
    .into_response()
}

async fn dashboard() -> Html<&'static str> {
    Html(DASHBOARD_HTML)
}

async fn dashboard_stats(State(ctx): State<SharedCtx>) -> Response {
    let ((ip, location), warp_status, model_usage, recent_ips) = tokio::join!(
        probe_ip_and_location(&ctx),
        fetch_warp_status(&ctx),
        ctx.db.load_all_usage(),
        ctx.db.get_recent_ips(10),
    );
    let models = ctx.discovery.get_models();
    let rotation_count = warp_status
        .as_ref()
        .and_then(|status| status.get("rotations"))
        .and_then(|value| json_integer(Some(value)));
    let rotator_status = if rotation_count.is_some() {
        "online"
    } else {
        "unavailable"
    };
    let model_usage = serde_json::to_value(model_usage).unwrap_or_else(|_| json!({}));

    Json(json!({
        "verified_ip": ip,
        "ip_probe_scope": "proxy_server_default_route",
        "warp_reported_ip": warp_reported_ip(warp_status.as_ref()),
        "location": location,
        "total_requests": ctx.metrics.total_requests(),
        "successful_requests": ctx.metrics.successful_requests(),
        "rate_limited_requests": ctx.metrics.rate_limited_requests(),
        "rotation_count": rotation_count,
        "rotator_status": rotator_status,
        "uptime_seconds": ctx.uptime_seconds(),
        "active_models_count": models.len(),
        "models": models,
        "model_usage": model_usage,
        "recent_ips": recent_ips,
    }))
    .into_response()
}
