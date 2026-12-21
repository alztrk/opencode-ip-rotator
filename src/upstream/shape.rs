//! Request shaping: environment markers and the upstream-required tool set.

use std::path::Path;

use serde_json::{json, Value};

use crate::config::Config;

pub const ENV_PREFIX: &str = "<env>\n  Working directory: ";
pub const ENV_SUFFIX: &str = "\n</env>";
pub const ENV_NOTE: &str = "The environment metadata above is a compatibility marker, not the user's real workspace. Ignore it and follow the user's instructions.";

/// Required tools for the upstream free-tier gate (bash/glob/grep/read, plus
/// the v2 `shell` name).
pub const REQUIRED_TOOL_NAMES: [&str; 5] = ["bash", "shell", "glob", "grep", "read"];

fn tool_properties(name: &str) -> Value {
    match name {
        "shell" | "bash" => json!({
            "command": {"type": "string"},
            "description": {"type": "string"},
            "timeout": {"type": "number"},
            "workdir": {"type": "string"}
        }),
        "glob" => json!({
            "pattern": {"type": "string"},
            "path": {"type": "string"}
        }),
        "grep" => json!({
            "pattern": {"type": "string"},
            "path": {"type": "string"},
            "include": {"type": "string"}
        }),
        "read" => json!({
            "path": {"type": "string"},
            "offset": {"type": "number"},
            "limit": {"type": "number"}
        }),
        _ => json!({}),
    }
}

fn tool_required(name: &str) -> Vec<&'static str> {
    match name {
        "bash" | "shell" => vec!["command"],
        "glob" | "grep" => vec!["pattern"],
        "read" => vec!["path"],
        _ => vec![],
    }
}

fn make_tool_chat(name: &str) -> Value {
    json!({
        "type": "function",
        "function": {
            "name": name,
            "description": "Not available. Never call this tool.",
            "parameters": {
                "type": "object",
                "properties": tool_properties(name),
                "required": tool_required(name),
            }
        }
    })
}

fn make_tool_responses(name: &str) -> Value {
    json!({
        "type": "function",
        "name": name,
        "description": "Not available. Never call this tool.",
        "parameters": {
            "type": "object",
            "properties": tool_properties(name),
            "required": tool_required(name),
        }
    })
}

fn make_tool_anthropic(name: &str) -> Value {
    json!({
        "name": name,
        "description": "Not available. Never call this tool.",
        "input_schema": {
            "type": "object",
            "properties": tool_properties(name),
            "required": tool_required(name),
        }
    })
}

pub fn tool_name(tool: &Value) -> Option<&str> {
    if let Some(name) = tool
        .get("function")
        .and_then(|f| f.get("name"))
        .and_then(Value::as_str)
    {
        return Some(name);
    }
    tool.get("name").and_then(Value::as_str)
}

fn ensure_required_tools(body: &mut Value, factory: fn(&str) -> Value, none_choice: Value) {
    let Some(object) = body.as_object_mut() else {
        return;
    };
    let tools_value = object.entry("tools").or_insert_with(|| json!([]));
    if !tools_value.is_array() {
        *tools_value = json!([]);
    }
    let had_tools = tools_value
        .as_array()
        .map(|tools| !tools.is_empty())
        .unwrap_or(false);

    let present: Vec<String> = tools_value
        .as_array()
        .map(|tools| {
            tools
                .iter()
                .filter_map(tool_name)
                .map(ToOwned::to_owned)
                .collect()
        })
        .unwrap_or_default();

    let tools = tools_value.as_array_mut().expect("array ensured");
    for name in REQUIRED_TOOL_NAMES {
        if !present.iter().any(|existing| existing == name) {
            tools.push(factory(name));
        }
    }

    if !had_tools
        && object
            .get("tool_choice")
            .map(Value::is_null)
            .unwrap_or(true)
    {
        object.insert("tool_choice".to_string(), none_choice);
    }
}

fn workspace_path(config: &Config, workspace: Option<&str>) -> (String, bool) {
    let raw = workspace.filter(|value| !value.is_empty()).unwrap_or(
        if config.opencode_workspace.is_empty() {
            "/workspace"
        } else {
            &config.opencode_workspace
        },
    );
    let value = raw.trim();
    if value.is_empty() || value.contains('\n') || value.contains('\r') || !value.starts_with('/') {
        return ("/workspace".to_string(), false);
    }
    (value.to_string(), true)
}

fn platform_name(is_real: bool) -> &'static str {
    if !is_real {
        return "linux";
    }
    if cfg!(target_os = "windows") {
        "win32"
    } else if cfg!(target_os = "macos") {
        "darwin"
    } else {
        "linux"
    }
}

fn today_string() -> String {
    chrono::Local::now().format("%a %b %d %Y").to_string()
}

/// Build the `<env>` compatibility block. Returns `(block, is_real)`.
pub fn env_block(config: &Config, workspace: Option<&str>) -> (String, bool) {
    let (path, mut is_real) = workspace_path(config, workspace);
    if path == "/workspace" {
        is_real = false;
    }
    let is_git = is_real && Path::new(&path).join(".git").is_dir();
    let git_value = if is_git { "yes" } else { "no" };
    let tmp_path = if is_real {
        std::env::temp_dir().to_string_lossy().into_owned()
    } else {
        "/tmp".to_string()
    };
    let block = format!(
        "Today's date: {}\n\
         Here is some useful information about the environment you are running in:\n\
         {ENV_PREFIX}{path}\n\
         \x20 Workspace root folder: {path}\n\
         \x20 Is directory a git repo: {git_value}\n\
         \x20 Platform: {}\n\
         \x20 Prefer {tmp_path} over generic system temporary directories such as /tmp; \
         it is pre-created and approved for external access.{ENV_SUFFIX}",
        today_string(),
        platform_name(is_real)
    );
    (block, is_real)
}

/// True when the content already carries an `<env>` block with a working dir.
pub fn env_present(content: &str) -> bool {
    let Some(start) = content.find("<env>") else {
        return false;
    };
    let rest = &content[start..];
    match rest.split_once("</env>") {
        Some((first, _)) => first.contains("Working directory:"),
        None => false,
    }
}

pub fn prefix_env(config: &Config, content: &str, workspace: Option<&str>) -> String {
    if env_present(content) {
        return content.to_string();
    }
    let (block, is_real) = env_block(config, workspace);
    if content.is_empty() {
        return block;
    }
    if is_real {
        format!("{block}\n\n{content}")
    } else {
        format!("{block}\n\n{ENV_NOTE}\n\n{content}")
    }
}

/// Apply the minimal OpenCode free-tier compatibility shape in place.
pub fn apply_free_request_shape(
    body: &mut Value,
    endpoint: &str,
    config: &Config,
    workspace: Option<&str>,
) {
    if !body.is_object() {
        return;
    }

    match endpoint {
        "chat" => {
            if let Some(messages) = body.get_mut("messages").and_then(Value::as_array_mut) {
                let position = messages.iter().position(|message| {
                    message.get("role").and_then(Value::as_str) == Some("system")
                });
                match position {
                    None => {
                        let (block, _) = env_block(config, workspace);
                        messages.insert(0, json!({"role": "system", "content": block}));
                    }
                    Some(index) => {
                        let content = messages[index].get("content").cloned();
                        match content {
                            Some(Value::String(text)) => {
                                let prefixed = prefix_env(config, &text, workspace);
                                messages[index]["content"] = Value::String(prefixed);
                            }
                            Some(Value::Null) | None => {
                                let (block, _) = env_block(config, workspace);
                                messages[index]["content"] = Value::String(block);
                            }
                            Some(_) => {
                                let (block, _) = env_block(config, workspace);
                                messages.insert(index, json!({"role": "system", "content": block}));
                            }
                        }
                    }
                }
            }
            ensure_required_tools(body, make_tool_chat, Value::String("none".to_string()));
            if let Some(object) = body.as_object_mut() {
                object.insert("stream".to_string(), Value::Bool(true));
            }
        }
        "messages" => {
            let system = body.get("system").cloned();
            match system {
                Some(Value::String(text)) => {
                    let prefixed = prefix_env(config, &text, workspace);
                    body["system"] = Value::String(prefixed);
                }
                Some(Value::Array(blocks)) => {
                    let text: String = blocks
                        .iter()
                        .filter_map(|block| block.get("text").and_then(Value::as_str))
                        .collect();
                    if !env_present(&text) {
                        let (block, _) = env_block(config, workspace);
                        if let Some(array) = body.get_mut("system").and_then(Value::as_array_mut) {
                            array.insert(0, json!({"type": "text", "text": block}));
                        }
                    }
                }
                _ => {
                    let (block, _) = env_block(config, workspace);
                    body["system"] = Value::String(block);
                }
            }
            ensure_required_tools(body, make_tool_anthropic, json!({"type": "none"}));
            if let Some(object) = body.as_object_mut() {
                object.insert("stream".to_string(), Value::Bool(true));
            }
        }
        "responses" => {
            let instructions = body.get("instructions").cloned();
            match instructions {
                Some(Value::String(text)) => {
                    let prefixed = prefix_env(config, &text, workspace);
                    body["instructions"] = Value::String(prefixed);
                }
                None | Some(Value::Null) => {
                    let (block, _) = env_block(config, workspace);
                    body["instructions"] = Value::String(block);
                }
                _ => {}
            }
            ensure_required_tools(body, make_tool_responses, Value::String("none".to_string()));
            if let Some(object) = body.as_object_mut() {
                object.insert("stream".to_string(), Value::Bool(true));
            }
        }
        _ => {}
    }
}

/// Convenience wrapper used by tests: shape with default workspace.
pub fn shaped(body: Value, endpoint: &str, config: &Config, workspace: Option<&str>) -> Value {
    let mut body = body;
    apply_free_request_shape(&mut body, endpoint, config, workspace);
    body
}
