//! Ported from `tests/test_opencode_free.py`: session ids, OpenCode headers and
//! free-tier request shaping.

use std::path::Path;

use http::HeaderMap;
use serde_json::{json, Value};

use opencode_ip_rotator::config::Config;
use opencode_ip_rotator::upstream::protocol::{
    build_upstream_headers, bumped_user_agent, generate_session_id, is_valid_session_id,
    opencode_free_headers, opencode_user_agent, session_id_from_headers,
};
use opencode_ip_rotator::upstream::shape::apply_free_request_shape;

fn test_config() -> Config {
    let mut config = Config::for_tests(Path::new("unused-test-data"));
    config.opencode_channel = "latest".to_string();
    config.opencode_version = "2.5.1".to_string();
    config.opencode_client_name = "cli".to_string();
    config.opencode_workspace = "/workspace".to_string();
    config.default_model = "big-pickle".to_string();
    config.default_model_override.clear();
    config
}

fn header<'a>(headers: &'a HeaderMap, name: &str) -> &'a str {
    headers
        .get(name)
        .unwrap_or_else(|| panic!("missing header {name}"))
        .to_str()
        .unwrap()
}

fn chat_tool_names(body: &Value) -> Vec<String> {
    body.get("tools")
        .and_then(Value::as_array)
        .map(|tools| {
            tools
                .iter()
                .filter_map(|tool| {
                    tool.get("function")
                        .and_then(|function| function.get("name"))
                        .or_else(|| tool.get("name"))
                        .and_then(Value::as_str)
                        .map(ToOwned::to_owned)
                })
                .collect()
        })
        .unwrap_or_default()
}

fn shape(body: &mut Value, endpoint: &str) {
    let config = test_config();
    apply_free_request_shape(body, endpoint, &config, None);
}

#[test]
fn session_id_matches_opencode_shape() {
    let session_id = generate_session_id("conv", Some(1_700_000_000_000));
    assert!(session_id.starts_with("ses_"));
    assert_eq!(session_id.len(), 30);
    assert!(is_valid_session_id(&session_id));
}

#[test]
fn session_id_encodes_descending_timestamp() {
    let timestamp: u64 = 1_700_000_000_000;
    let session_id = generate_session_id("conv", Some(timestamp as i64));
    let encoded = u64::from_str_radix(&session_id[4..16], 16).unwrap();
    let expected = (!(timestamp.wrapping_mul(0x1000).wrapping_add(1))) & 0xFFFF_FFFF_FFFF;
    assert_eq!(encoded, expected);
}

#[test]
fn session_id_is_deterministic_per_seed() {
    let first = generate_session_id("conv", Some(1_700_000_000_000));
    let second = generate_session_id("conv", Some(1_700_000_000_000));
    let other = generate_session_id("other", Some(1_700_000_000_000));
    assert_eq!(first, second);
    assert_ne!(first, other);
}

#[test]
fn invalid_session_ids_are_rejected() {
    let too_long = format!("ses_{}", "z".repeat(26));
    for value in ["", "ses_short", "abc", too_long.as_str()] {
        assert!(!is_valid_session_id(value), "should reject {value:?}");
    }
}

#[test]
fn headers_identify_the_opencode_cli() {
    let config = test_config();
    let session_id = format!("ses_0123456789ab{}", "A".repeat(14));
    let headers = opencode_free_headers(&config, Some(&session_id), None, None, None);
    assert!(header(&headers, "user-agent").starts_with("opencode/"));
    assert_eq!(header(&headers, "authorization"), "Bearer public");
    assert_eq!(header(&headers, "accept"), "text/event-stream");
    assert_eq!(header(&headers, "x-opencode-client"), "cli");
    for name in [
        "x-opencode-session",
        "x-opencode-session-id",
        "x-session-affinity",
        "x-session-id",
    ] {
        assert!(
            is_valid_session_id(header(&headers, name)),
            "header {name} is not a valid session id"
        );
    }
}

#[test]
fn invalid_client_session_id_is_replaced() {
    let config = test_config();
    let headers = opencode_free_headers(&config, Some("not-a-session"), None, None, None);
    assert!(is_valid_session_id(header(&headers, "x-opencode-session")));
    assert!(is_valid_session_id(header(
        &headers,
        "x-opencode-session-id"
    )));
}

#[test]
fn affinity_and_parent_headers_match_upstream_v2() {
    let config = test_config();
    let own = generate_session_id("own", Some(1_700_000_000_000));
    let root = generate_session_id("root", Some(1_700_000_000_000));
    let parent = generate_session_id("parent", Some(1_700_000_000_000));
    let headers = opencode_free_headers(&config, Some(&own), None, Some(&root), Some(&parent));
    assert_eq!(header(&headers, "x-opencode-session-id"), own);
    assert_eq!(header(&headers, "x-opencode-session"), root);
    assert_eq!(header(&headers, "x-session-affinity"), root);
    assert_eq!(header(&headers, "x-session-id"), root);
    assert_eq!(header(&headers, "x-opencode-parent-session-id"), parent);
    assert_eq!(header(&headers, "x-parent-session-id"), parent);

    // Invalid parent ids are dropped, affinity falls back to own id.
    let headers = opencode_free_headers(&config, Some(&own), None, Some("bad"), Some("bad"));
    assert_eq!(header(&headers, "x-opencode-session"), own);
    assert!(headers.get("x-opencode-parent-session-id").is_none());
    assert!(headers.get("x-parent-session-id").is_none());
}

#[test]
fn project_id_defaults_to_global() {
    let config = test_config();
    let headers = opencode_free_headers(&config, None, None, None, None);
    assert_eq!(header(&headers, "x-opencode-project"), "global");
    let headers = opencode_free_headers(&config, None, Some("project-1"), None, None);
    assert_eq!(header(&headers, "x-opencode-project"), "project-1");
}

#[test]
fn session_id_from_request_headers() {
    let session_id = generate_session_id("client", Some(1_700_000_000_000));
    let mut headers = HeaderMap::new();
    headers.insert("x-opencode-session-id", session_id.parse().unwrap());
    assert_eq!(session_id_from_headers(&headers), Some(session_id));
}

#[test]
fn build_upstream_headers_adds_anthropic_headers_for_messages() {
    let config = test_config();
    let mut client_headers = HeaderMap::new();
    client_headers.insert("anthropic-version", "2023-06-01".parse().unwrap());
    client_headers.insert("anthropic-beta", "tools-2024".parse().unwrap());
    client_headers.insert("x-opencode-project", "proj-42".parse().unwrap());
    let own = generate_session_id("own", Some(1_700_000_000_000));
    client_headers.insert("x-opencode-session-id", own.parse().unwrap());

    let headers = build_upstream_headers(&config, &client_headers, "anthropic_messages");
    assert_eq!(header(&headers, "x-api-key"), "public");
    assert_eq!(header(&headers, "anthropic-version"), "2023-06-01");
    assert_eq!(header(&headers, "anthropic-beta"), "tools-2024");
    assert_eq!(header(&headers, "x-opencode-project"), "proj-42");
    assert_eq!(header(&headers, "x-opencode-session-id"), own);

    // Chat endpoints must not receive Anthropic-specific auth headers.
    let chat_headers = build_upstream_headers(&config, &client_headers, "chat_completions");
    assert!(chat_headers.get("x-api-key").is_none());
    assert!(chat_headers.get("anthropic-beta").is_none());
}

#[test]
fn user_agent_and_bumped_version() {
    let config = test_config();
    assert_eq!(opencode_user_agent(&config), "opencode/latest/2.5.1/cli");
    let bumped = bumped_user_agent(&config);
    assert_eq!(bumped, "opencode/latest/2.6.0/cli");
    assert!(bumped.starts_with("opencode/"));
}

#[test]
fn shape_adds_env_read_tool_and_streaming() {
    let mut body = json!({
        "messages": [{"role": "system", "content": "You are helpful."}],
        "stream": false,
    });
    shape(&mut body, "chat");

    let content = body["messages"][0]["content"].as_str().unwrap();
    assert!(content.starts_with("Today's date: "));
    assert!(content
        .contains("Here is some useful information about the environment you are running in:"));
    assert!(content.contains(
        "<env>\n  Working directory: /workspace\n  Workspace root folder: /workspace\n  Is directory a git repo: no\n  Platform: linux\n  Prefer /tmp over generic system temporary directories"
    ));
    assert!(content.ends_with("You are helpful."));
    assert_eq!(body["stream"], json!(true));
    assert_eq!(body["tool_choice"], json!("none"));
    let names = chat_tool_names(&body);
    assert!(names.contains(&"read".to_string()));
}

#[test]
fn shape_is_idempotent() {
    let mut body = json!({"messages": [{"role": "system", "content": "prompt"}]});
    shape(&mut body, "chat");
    shape(&mut body, "chat");
    let content = body["messages"][0]["content"].as_str().unwrap();
    assert_eq!(content.matches("<env>").count(), 1);
}

#[test]
fn shape_inserts_system_message_when_missing() {
    let mut body = json!({"messages": [{"role": "user", "content": "hi"}]});
    shape(&mut body, "chat");
    assert_eq!(body["messages"][0]["role"], json!("system"));
    assert!(body["messages"][0]["content"]
        .as_str()
        .unwrap()
        .contains("Working directory:"));
}

#[test]
fn shape_keeps_existing_tools_and_tool_choice() {
    let mut body = json!({
        "messages": [{"role": "user", "content": "hi"}],
        "tools": [{"type": "function", "function": {"name": "bash", "parameters": {}}}],
        "tool_choice": "auto",
    });
    shape(&mut body, "chat");
    assert_eq!(
        chat_tool_names(&body),
        vec!["bash", "shell", "glob", "grep", "read"]
    );
    assert_eq!(body["tool_choice"], json!("auto"));
}

#[test]
fn existing_read_tool_is_not_duplicated() {
    let mut body = json!({
        "messages": [{"role": "user", "content": "hi"}],
        "tools": [{"type": "function", "function": {"name": "read", "parameters": {}}}],
    });
    shape(&mut body, "chat");
    let names = chat_tool_names(&body);
    assert_eq!(names.iter().filter(|name| *name == "read").count(), 1);
    let unique: std::collections::BTreeSet<&str> = names.iter().map(String::as_str).collect();
    let expected: std::collections::BTreeSet<&str> = ["bash", "shell", "glob", "grep", "read"]
        .into_iter()
        .collect();
    assert_eq!(unique, expected);
}

#[test]
fn real_workspace_is_used_without_compatibility_note() {
    let config = test_config();
    let mut body = json!({"messages": [{"role": "system", "content": "prompt"}]});
    apply_free_request_shape(&mut body, "chat", &config, Some("/workspace/repository"));
    let content = body["messages"][0]["content"].as_str().unwrap();
    assert!(content.contains(
        "<env>\n  Working directory: /workspace/repository\n  Workspace root folder: /workspace/repository\n"
    ));
    assert!(!content.contains("compatibility marker"));
}

#[test]
fn unsafe_workspace_falls_back_to_placeholder() {
    let config = test_config();
    let mut body = json!({"messages": [{"role": "system", "content": "prompt"}]});
    apply_free_request_shape(&mut body, "chat", &config, Some("relative/path"));
    let content = body["messages"][0]["content"].as_str().unwrap();
    assert!(content.contains(
        "<env>\n  Working directory: /workspace\n  Workspace root folder: /workspace\n  Is directory a git repo: no\n  Platform: linux\n"
    ));
    assert!(content.contains("compatibility marker"));
}

#[test]
fn anthropic_shape_prefixes_system_and_adds_read_tool() {
    let mut body = json!({"system": "Anthropic prompt", "stream": false});
    shape(&mut body, "messages");
    let system = body["system"].as_str().unwrap();
    assert!(system.starts_with("Today's date: "));
    assert!(system.contains("<env>"));
    assert!(system.ends_with("Anthropic prompt"));
    assert_eq!(body["stream"], json!(true));
    let tools = body["tools"].as_array().unwrap();
    let read_tools: Vec<&Value> = tools
        .iter()
        .filter(|tool| tool["name"] == json!("read"))
        .collect();
    assert_eq!(read_tools.len(), 1);
    assert!(read_tools[0].get("input_schema").is_some());
    let names: std::collections::BTreeSet<&str> = tools
        .iter()
        .filter_map(|tool| tool["name"].as_str())
        .collect();
    let expected: std::collections::BTreeSet<&str> = ["bash", "shell", "glob", "grep", "read"]
        .into_iter()
        .collect();
    assert_eq!(names, expected);
    assert_eq!(body["tool_choice"], json!({"type": "none"}));
}

#[test]
fn anthropic_list_system_gets_a_leading_env_block() {
    let mut body = json!({"system": [{"type": "text", "text": "prompt"}]});
    shape(&mut body, "messages");
    assert_eq!(body["system"][0]["type"], json!("text"));
    assert!(body["system"][0]["text"]
        .as_str()
        .unwrap()
        .contains("Working directory:"));
    assert_eq!(body["system"][1]["text"], json!("prompt"));
}

#[test]
fn responses_shape_uses_instructions_and_top_level_tools() {
    let mut body = json!({"instructions": "Responses prompt", "stream": false});
    shape(&mut body, "responses");
    let instructions = body["instructions"].as_str().unwrap();
    assert!(instructions.starts_with("Today's date: "));
    assert!(instructions.contains("<env>"));
    assert_eq!(body["stream"], json!(true));
    let names: std::collections::BTreeSet<&str> = body["tools"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|tool| tool["name"].as_str())
        .collect();
    let expected: std::collections::BTreeSet<&str> = ["bash", "shell", "glob", "grep", "read"]
        .into_iter()
        .collect();
    assert_eq!(names, expected);
    assert_eq!(body["tool_choice"], json!("none"));
}
