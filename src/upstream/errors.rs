//! Upstream error extraction, classification and Retry-After parsing.

use std::fmt;
use std::sync::OnceLock;
use std::time::SystemTime;

use regex::Regex;
use serde_json::{json, Value};

use super::protocol::{FREE_TIER_MESSAGE, FREE_USAGE_MESSAGE};

const QUOTA_TYPES: &[&str] = &[
    "FreeUsageLimitError",
    "GoUsageLimitError",
    "BlackUsageLimitError",
    "BudgetLimitError",
];

const QUOTA_CODES: &[&str] = &[
    "insufficient_quota",
    "usage_not_included",
    "billing_error",
    "gousagelimiterror",
    "budgetlimiterror",
    "freeusagelimiterror",
    "creditlimitexceeded",
    "blackusagelimiterror",
    "freelimiterror",
];

/// An error returned inside an otherwise successful upstream response.
#[derive(Debug, Clone)]
pub struct UpstreamAPIError {
    pub kind: String,
    pub message: String,
    pub status_code: u16,
    pub retry_after: Option<i64>,
    pub payload: Option<Value>,
}

impl UpstreamAPIError {
    pub fn new(kind: impl Into<String>, message: impl Into<String>, status_code: u16) -> Self {
        Self {
            kind: kind.into(),
            message: message.into(),
            status_code,
            retry_after: None,
            payload: None,
        }
    }

    pub fn with_retry_after(mut self, retry_after: Option<i64>) -> Self {
        self.retry_after = retry_after;
        self
    }

    pub fn with_payload(mut self, payload: Value) -> Self {
        self.payload = Some(payload);
        self
    }
}

impl fmt::Display for UpstreamAPIError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.kind, self.message)
    }
}

impl std::error::Error for UpstreamAPIError {}

fn extract_error(value: &Value, depth: usize) -> Option<Value> {
    if depth > 10 {
        return None;
    }
    match value {
        Value::Object(map) => {
            if let Some(error) = map.get("error") {
                if error.is_object() {
                    if error.get("type").is_some_and(Value::is_string) {
                        return Some(error.clone());
                    }
                    if let Some(nested) = extract_error(error, depth + 1) {
                        return Some(nested);
                    }
                }
            }
            if let Some(error_type) = map.get("type").and_then(Value::as_str) {
                if error_type == "FreeTierError"
                    || QUOTA_TYPES.contains(&error_type)
                    || error_type == "RateLimitError"
                {
                    return Some(value.clone());
                }
            }
            for item in map.values() {
                if let Some(nested) = extract_error(item, depth + 1) {
                    return Some(nested);
                }
            }
            None
        }
        Value::Array(items) => items.iter().find_map(|item| extract_error(item, depth + 1)),
        Value::String(text) => {
            if text.contains(FREE_TIER_MESSAGE) {
                Some(json!({"type": "FreeTierError", "message": text}))
            } else if text.contains(FREE_USAGE_MESSAGE) {
                Some(json!({"type": "FreeUsageLimitError", "message": text}))
            } else {
                None
            }
        }
        _ => None,
    }
}

/// Return `free_tier`, `free_usage_limit`, `rate_limit`, `error`, or None.
pub fn classify_error(value: &Value) -> Option<&'static str> {
    let error = extract_error(value, 0)?;
    let error_type = error.get("type").and_then(Value::as_str).unwrap_or("");
    if error_type == "FreeTierError" {
        return Some("free_tier");
    }
    // Quota-shaped caps (free daily limit, Go plan limits, budget limits).
    if QUOTA_TYPES.contains(&error_type) {
        return Some("free_usage_limit");
    }
    if error_type == "RateLimitError" {
        return Some("rate_limit");
    }
    Some("error")
}

pub fn error_message(value: &Value, default: &str) -> String {
    extract_error(value, 0)
        .and_then(|error| {
            error
                .get("message")
                .and_then(Value::as_str)
                .map(ToOwned::to_owned)
        })
        .unwrap_or_else(|| default.to_string())
}

pub fn error_to_exception(value: &Value, retry_after: Option<i64>) -> Option<UpstreamAPIError> {
    let kind = classify_error(value)?;
    let message = error_message(value, "Upstream returned an error.");
    let error = match kind {
        "free_tier" => UpstreamAPIError::new(kind, message, 403),
        "free_usage_limit" => {
            UpstreamAPIError::new(kind, message, 429).with_retry_after(retry_after)
        }
        "rate_limit" => UpstreamAPIError::new(kind, message, 429).with_retry_after(retry_after),
        _ => UpstreamAPIError::new("upstream_error", message, 502),
    };
    Some(error.with_payload(value.clone()))
}

/// Parse a Retry-After header (delta-seconds or HTTP-date), capped at 24h.
pub fn parse_retry_after(value: Option<&str>) -> Option<i64> {
    let text = value?.trim();
    if text.is_empty() {
        return None;
    }
    let seconds = if let Ok(number) = text.parse::<f64>() {
        number as i64
    } else {
        let when = httpdate::parse_http_date(text).ok()?;
        let now = SystemTime::now();
        match when.duration_since(now) {
            Ok(delta) => delta.as_secs() as i64,
            Err(error) => -(error.duration().as_secs() as i64),
        }
    };
    if seconds < 0 {
        return Some(0);
    }
    Some(seconds.min(24 * 3600))
}

fn quota_text_regex() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"(?i)insufficient[-_\s]?(?:quota|balance)|quota[-_\s]?exceeded|budget exceeded|usage limit|limit exhausted|package has expired|plan does not yet include",
        )
        .expect("valid regex")
    })
}

fn is_quota_429(error_type: &str, payload: &Value) -> bool {
    if QUOTA_CODES.contains(&error_type.to_ascii_lowercase().as_str()) {
        return true;
    }
    let Ok(text) = serde_json::to_string(payload) else {
        return false;
    };
    for capture in quota_text_regex().find_iter(&text) {
        let fragment = capture.as_str().to_ascii_lowercase();
        let prefix: String = text[..capture.start()]
            .chars()
            .rev()
            .take(8)
            .collect::<String>()
            .chars()
            .rev()
            .collect::<String>()
            .to_ascii_lowercase();
        if fragment.starts_with("quota") && prefix.ends_with("token_") {
            continue;
        }
        if fragment.starts_with("limit exhausted") && prefix.contains("rate") {
            continue;
        }
        return true;
    }
    false
}

/// Classify a 429 payload: `(category, retry_seconds, payload)`.
pub fn classify_upstream_429(
    payload: Value,
    retry_after_header: Option<&str>,
) -> (String, Option<i64>, Value) {
    let retry_seconds = parse_retry_after(retry_after_header);
    let error = payload.get("error").and_then(Value::as_object);
    let error_type = error
        .and_then(|error| error.get("type"))
        .and_then(Value::as_str)
        .unwrap_or("rate_limit");
    let category = if is_quota_429(error_type, &payload) {
        "quota"
    } else {
        "rate_limit"
    };
    (category.to_string(), retry_seconds, payload)
}

/// Turn a raw upstream body into a JSON payload (or a synthesized error).
pub fn payload_from_body(body: &[u8], error_type: &str, default_message: &str) -> Value {
    let text = String::from_utf8_lossy(body);
    if let Ok(value) = serde_json::from_str::<Value>(text.trim()) {
        if value.is_object() {
            return value;
        }
    }
    let message = if text.trim().is_empty() {
        default_message.to_string()
    } else {
        text.into_owned()
    };
    json!({"error": {"type": error_type, "message": message}})
}
