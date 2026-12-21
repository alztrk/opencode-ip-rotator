//! OpenCode request protocol: session ids, headers and upstream identity.

use std::sync::OnceLock;
use std::time::{SystemTime, UNIX_EPOCH};

use http::{HeaderMap, HeaderName, HeaderValue};
use regex::Regex;
use sha2::{Digest, Sha256};

use crate::config::Config;

pub const FREE_TIER_MESSAGE: &str = "OpenCode's free tier can only be used from within OpenCode";
pub const FREE_USAGE_MESSAGE: &str = "FreeUsageLimitError";

fn session_id_regex() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"^ses_[0-9a-f]{12}[0-9A-Za-z]{14}$").expect("valid regex"))
}

pub fn opencode_user_agent(config: &Config) -> String {
    format!(
        "opencode/{}/{}/{}",
        config.opencode_channel, config.opencode_version, config.opencode_client_name
    )
}

/// User-Agent with the minor version bumped (for one-shot 426 retries).
pub fn bumped_user_agent(config: &Config) -> String {
    let parts: Vec<&str> = config.opencode_version.split('.').collect();
    if parts.len() < 2 {
        return opencode_user_agent(config);
    }
    let (Ok(major), Ok(minor)) = (parts[0].parse::<u32>(), parts[1].parse::<u32>()) else {
        return opencode_user_agent(config);
    };
    format!(
        "opencode/{}/{}.{}.0/{}",
        config.opencode_channel,
        major,
        minor + 1,
        config.opencode_client_name
    )
}

pub fn is_valid_session_id(value: &str) -> bool {
    session_id_regex().is_match(value)
}

/// Build an OpenCode-shaped session id (`ses_` + 12 hex timestamp chars +
/// 14 seeded base62 chars).
pub fn generate_session_id(seed: &str, timestamp_ms: Option<i64>) -> String {
    let timestamp_ms = timestamp_ms.unwrap_or_else(|| {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0)
    });
    let current = (timestamp_ms as u64).wrapping_mul(0x1000) | 1;
    let value = (!current) & 0xFFFF_FFFF_FFFF;
    let mut time_hex = String::with_capacity(12);
    for index in 0..6 {
        let byte = ((value >> (40 - 8 * index)) & 0xFF) as u8;
        time_hex.push_str(&format!("{byte:02x}"));
    }

    const CHARS: &[u8; 62] = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
    let effective_seed = if seed.is_empty() {
        uuid::Uuid::new_v4().simple().to_string()
    } else {
        seed.to_string()
    };
    let digest = Sha256::digest(format!("{effective_seed}:opencode_free_session").as_bytes());
    let random_part: String = digest[..14]
        .iter()
        .map(|byte| CHARS[(*byte as usize) % 62] as char)
        .collect();
    format!("ses_{time_hex}{random_part}")
}

fn insert_header(headers: &mut HeaderMap, name: &'static str, value: &str) {
    if let (Ok(name), Ok(value)) = (
        HeaderName::from_bytes(name.as_bytes()),
        HeaderValue::from_str(value),
    ) {
        headers.insert(name, value);
    }
}

/// Headers matching upstream OpenCode v2.
pub fn opencode_free_headers(
    config: &Config,
    session_id: Option<&str>,
    project_id: Option<&str>,
    affinity_id: Option<&str>,
    parent_id: Option<&str>,
) -> HeaderMap {
    let session_id = match session_id {
        Some(value) if is_valid_session_id(value) => value.to_string(),
        _ => generate_session_id("", None),
    };
    let affinity_id = match affinity_id {
        Some(value) if is_valid_session_id(value) => value.to_string(),
        _ => session_id.clone(),
    };

    let mut headers = HeaderMap::new();
    insert_header(&mut headers, "Content-Type", "application/json");
    insert_header(&mut headers, "Accept", "text/event-stream");
    insert_header(&mut headers, "Authorization", "Bearer public");
    insert_header(&mut headers, "User-Agent", &opencode_user_agent(config));
    insert_header(
        &mut headers,
        "x-opencode-client",
        &config.opencode_client_name,
    );
    insert_header(&mut headers, "x-opencode-session", &affinity_id);
    insert_header(&mut headers, "x-opencode-session-id", &session_id);
    insert_header(&mut headers, "x-session-affinity", &affinity_id);
    insert_header(&mut headers, "x-session-id", &affinity_id);
    if let Some(parent) = parent_id.filter(|value| is_valid_session_id(value)) {
        insert_header(&mut headers, "x-opencode-parent-session-id", parent);
        insert_header(&mut headers, "x-parent-session-id", parent);
    }
    insert_header(
        &mut headers,
        "x-opencode-project",
        project_id.unwrap_or("global"),
    );
    headers
}

fn valid_header_id(headers: &HeaderMap, names: &[&str]) -> Option<String> {
    for name in names {
        if let Some(value) = headers.get(*name).and_then(|v| v.to_str().ok()) {
            if is_valid_session_id(value) {
                return Some(value.to_string());
            }
        }
    }
    None
}

pub fn session_id_from_headers(headers: &HeaderMap) -> Option<String> {
    valid_header_id(
        headers,
        &[
            "x-opencode-session",
            "x-opencode-session-id",
            "x-session-affinity",
            "x-session-id",
        ],
    )
}

/// Build upstream headers from the incoming client request. Only validated
/// session/affinity/parent ids and the project id are honored from the client.
pub fn build_upstream_headers(config: &Config, client: &HeaderMap, endpoint: &str) -> HeaderMap {
    let own_session = valid_header_id(client, &["x-opencode-session-id"]);
    let affinity = valid_header_id(
        client,
        &["x-opencode-session", "x-session-affinity", "x-session-id"],
    );
    let parent = valid_header_id(
        client,
        &["x-opencode-parent-session-id", "x-parent-session-id"],
    );
    let own_session =
        own_session.or_else(|| affinity.clone().or_else(|| session_id_from_headers(client)));

    let mut headers = opencode_free_headers(
        config,
        own_session.as_deref(),
        None,
        affinity.as_deref(),
        parent.as_deref(),
    );

    if let Some(project) = client
        .get("x-opencode-project")
        .and_then(|v| v.to_str().ok())
    {
        if !project.contains('\n') && !project.contains('\r') {
            insert_header(&mut headers, "x-opencode-project", project);
        }
    }

    if endpoint == "messages" || endpoint == "anthropic_messages" {
        insert_header(&mut headers, "x-api-key", "public");
        let version = client
            .get("anthropic-version")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("2023-06-01");
        insert_header(&mut headers, "anthropic-version", version);
        for (name, value) in client.iter() {
            let lower = name.as_str().to_ascii_lowercase();
            if lower.starts_with("anthropic-") {
                headers.insert(name.clone(), value.clone());
            }
        }
    }

    headers
}
