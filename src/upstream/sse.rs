//! SSE parsing and non-streaming response aggregation.

use std::collections::BTreeMap;
use std::pin::Pin;
use std::time::{SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use futures_util::stream::{Stream, StreamExt};
use serde_json::{json, Map, Value};

use super::errors::{error_to_exception, parse_retry_after, UpstreamAPIError};

fn now_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

#[derive(Debug)]
pub enum CollectError {
    Upstream(UpstreamAPIError),
    Stream(String),
}

/// Parse a single SSE line; comments, `[DONE]` and non-objects yield None.
pub fn parse_sse_line(line: &[u8]) -> Option<Value> {
    let text = String::from_utf8_lossy(line);
    let mut text = text.trim();
    if text.is_empty() || text.starts_with(':') {
        return None;
    }
    if let Some(rest) = text.strip_prefix("data:") {
        text = rest.trim();
    }
    if text.is_empty() || text == "[DONE]" {
        return None;
    }
    match serde_json::from_str::<Value>(text) {
        Ok(value) if value.is_object() => Some(value),
        _ => None,
    }
}

/// Raise an embedded upstream error event, otherwise pass the payload through.
pub fn checked_event(payload: Value, retry_after: Option<i64>) -> Result<Value, UpstreamAPIError> {
    if let Some(error) = error_to_exception(&payload, retry_after) {
        return Err(error);
    }
    Ok(payload)
}

/// Incremental line reader over an HTTP response body.
pub struct LineStream {
    stream: Pin<Box<dyn Stream<Item = reqwest::Result<Bytes>> + Send>>,
    buffer: Vec<u8>,
    eof: bool,
    retry_after: Option<i64>,
}

impl LineStream {
    pub fn new(response: reqwest::Response) -> Self {
        let retry_after = response
            .headers()
            .get("retry-after")
            .and_then(|value| value.to_str().ok())
            .and_then(|value| parse_retry_after(Some(value)));
        Self {
            stream: Box::pin(response.bytes_stream()),
            buffer: Vec::new(),
            eof: false,
            retry_after,
        }
    }

    /// Construct from an arbitrary byte stream (used by tests).
    pub fn from_stream(
        stream: Pin<Box<dyn Stream<Item = reqwest::Result<Bytes>> + Send>>,
        retry_after: Option<i64>,
    ) -> Self {
        Self {
            stream,
            buffer: Vec::new(),
            eof: false,
            retry_after,
        }
    }

    pub fn retry_after(&self) -> Option<i64> {
        self.retry_after
    }

    pub async fn next_line(&mut self) -> Result<Option<Vec<u8>>, reqwest::Error> {
        loop {
            if let Some(position) = self.buffer.iter().position(|&byte| byte == b'\n') {
                let mut line: Vec<u8> = self.buffer.drain(..=position).collect();
                line.pop(); // trailing '\n'
                if line.last() == Some(&b'\r') {
                    line.pop();
                }
                return Ok(Some(line));
            }
            if self.eof {
                if self.buffer.is_empty() {
                    return Ok(None);
                }
                let mut line = std::mem::take(&mut self.buffer);
                if line.last() == Some(&b'\r') {
                    line.pop();
                }
                return Ok(Some(line));
            }
            match self.stream.next().await {
                Some(Ok(chunk)) => self.buffer.extend_from_slice(&chunk),
                Some(Err(error)) => return Err(error),
                None => self.eof = true,
            }
        }
    }
}

async fn drain_lines(
    lines: &mut LineStream,
    mut on_payload: impl FnMut(Value) -> Result<(), UpstreamAPIError>,
) -> Result<(), CollectError> {
    let retry_after = lines.retry_after();
    while let Some(line) = lines
        .next_line()
        .await
        .map_err(|error| CollectError::Stream(error.to_string()))?
    {
        let Some(payload) = parse_sse_line(&line) else {
            continue;
        };
        let payload = checked_event(payload, retry_after).map_err(CollectError::Upstream)?;
        on_payload(payload).map_err(CollectError::Upstream)?;
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// OpenAI chat completions accumulator
// ---------------------------------------------------------------------------
#[derive(Default)]
pub struct ChatAccumulator {
    id: Option<String>,
    created: Option<Value>,
    model: Option<String>,
    usage: Option<Value>,
    content_parts: Vec<String>,
    reasoning_parts: Vec<String>,
    reasoning_details: Vec<Value>,
    refusal_parts: Vec<String>,
    tool_calls: BTreeMap<i64, Value>,
    finish_reason: Option<Value>,
}

impl ChatAccumulator {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn ingest(&mut self, payload: &Value) {
        if let Some(id) = payload.get("id").and_then(Value::as_str) {
            if !id.is_empty() {
                self.id = Some(id.to_string());
            }
        }
        if let Some(created) = payload.get("created") {
            if !created.is_null() && created != &Value::Bool(false) {
                self.created = Some(created.clone());
            }
        }
        if let Some(model) = payload.get("model").and_then(Value::as_str) {
            if !model.is_empty() {
                self.model = Some(model.to_string());
            }
        }
        if let Some(usage) = payload.get("usage").filter(|value| value.is_object()) {
            self.usage = Some(usage.clone());
        }

        let Some(choices) = payload.get("choices").and_then(Value::as_array) else {
            return;
        };
        let multiple_choices = choices.len() > 1;
        for choice in choices {
            let Some(choice) = choice.as_object() else {
                continue;
            };
            let delta = choice
                .get("delta")
                .filter(|value| value.is_object())
                .or_else(|| choice.get("message").filter(|value| value.is_object()));
            let empty = Map::new();
            let delta = delta.and_then(Value::as_object).unwrap_or(&empty);

            match delta.get("content") {
                Some(Value::String(content)) => self.content_parts.push(content.clone()),
                Some(Value::Array(parts)) => {
                    for part in parts {
                        if let Some(text) = part.get("text").and_then(Value::as_str) {
                            self.content_parts.push(text.to_string());
                        }
                    }
                }
                _ => {}
            }

            let reasoning = delta
                .get("reasoning_content")
                .filter(|value| value.is_string())
                .or_else(|| delta.get("reasoning").filter(|value| value.is_string()));
            if let Some(text) = reasoning.and_then(Value::as_str) {
                self.reasoning_parts.push(text.to_string());
            }

            if let Some(details) = delta.get("reasoning_details").and_then(Value::as_array) {
                for detail in details {
                    if !detail.is_object() {
                        continue;
                    }
                    self.reasoning_details.push(detail.clone());
                    if let Some(text) = detail.get("text").and_then(Value::as_str) {
                        self.reasoning_parts.push(text.to_string());
                    }
                }
            }

            if let Some(refusal) = delta.get("refusal").and_then(Value::as_str) {
                self.refusal_parts.push(refusal.to_string());
            }

            if let Some(tool_calls) = delta.get("tool_calls").and_then(Value::as_array) {
                for (position, tool_call) in tool_calls.iter().enumerate() {
                    let Some(tool_call) = tool_call.as_object() else {
                        continue;
                    };
                    let index = tool_call.get("index").and_then(Value::as_i64).unwrap_or(
                        if multiple_choices || tool_calls.len() > 1 {
                            position as i64
                        } else {
                            0
                        },
                    );
                    let entry = self.tool_calls.entry(index).or_insert_with(|| {
                        json!({
                            "id": "",
                            "type": "function",
                            "function": {"name": "", "arguments": ""}
                        })
                    });
                    if let Some(id) = tool_call.get("id").and_then(Value::as_str) {
                        if !id.is_empty() {
                            entry["id"] = Value::String(id.to_string());
                        }
                    }
                    if let Some(kind) = tool_call.get("type").and_then(Value::as_str) {
                        if !kind.is_empty() {
                            entry["type"] = Value::String(kind.to_string());
                        }
                    }
                    if let Some(function) = tool_call.get("function").and_then(Value::as_object) {
                        if let Some(name) = function.get("name").and_then(Value::as_str) {
                            if !name.is_empty() {
                                let current =
                                    entry["function"]["name"].as_str().unwrap_or("").to_string();
                                entry["function"]["name"] = Value::String(current + name);
                            }
                        }
                        if let Some(arguments) = function.get("arguments").and_then(Value::as_str) {
                            if !arguments.is_empty() {
                                let current = entry["function"]["arguments"]
                                    .as_str()
                                    .unwrap_or("")
                                    .to_string();
                                entry["function"]["arguments"] = Value::String(current + arguments);
                            }
                        }
                    }
                }
            }

            if let Some(finish_reason) = choice.get("finish_reason") {
                if !finish_reason.is_null() && finish_reason != &Value::Bool(false) {
                    self.finish_reason = Some(finish_reason.clone());
                }
            }
        }
    }

    pub fn finish(self, fallback_model: &str) -> Value {
        let now = now_secs();
        let content: String = self.content_parts.concat();
        let reasoning: String = self.reasoning_parts.concat();
        let refusal: String = self.refusal_parts.concat();

        let mut message = Map::new();
        message.insert("role".to_string(), json!("assistant"));
        message.insert("content".to_string(), Value::String(content));
        if !reasoning.is_empty() {
            message.insert("reasoning_content".to_string(), Value::String(reasoning));
        }
        if !self.reasoning_details.is_empty() {
            message.insert(
                "reasoning_details".to_string(),
                Value::Array(self.reasoning_details),
            );
        }
        if !refusal.is_empty() {
            message.insert("refusal".to_string(), Value::String(refusal));
        }
        if !self.tool_calls.is_empty() {
            message.insert(
                "tool_calls".to_string(),
                Value::Array(self.tool_calls.into_values().collect()),
            );
        }

        let mut result = json!({
            "id": self.id.unwrap_or_else(|| format!("chatcmpl-opencode-{now}")),
            "object": "chat.completion",
            "created": self.created.unwrap_or_else(|| json!(now)),
            "model": self.model.unwrap_or_else(|| fallback_model.to_string()),
            "choices": [{
                "index": 0,
                "message": Value::Object(message),
                "finish_reason": self.finish_reason.unwrap_or_else(|| json!("stop")),
            }],
        });
        if let Some(usage) = self.usage {
            result["usage"] = usage;
        }
        result
    }
}

pub async fn collect_chat_completion(
    lines: &mut LineStream,
    fallback_model: &str,
) -> Result<Value, CollectError> {
    let mut accumulator = ChatAccumulator::new();
    drain_lines(lines, |payload| {
        accumulator.ingest(&payload);
        Ok(())
    })
    .await?;
    Ok(accumulator.finish(fallback_model))
}

// ---------------------------------------------------------------------------
// Anthropic messages accumulator
// ---------------------------------------------------------------------------
#[derive(Default)]
pub struct AnthropicAccumulator {
    message: Value,
    content: Vec<Value>,
    blocks: BTreeMap<i64, Value>,
    json_buffers: BTreeMap<i64, Vec<String>>,
    text_parts: BTreeMap<i64, Vec<String>>,
    thinking_parts: BTreeMap<i64, Vec<String>>,
    signature_parts: BTreeMap<i64, Vec<String>>,
    usage: Map<String, Value>,
    stop_reason: Option<Value>,
    done: bool,
}

fn join_block_parts(
    block: &mut Value,
    parts: &mut BTreeMap<i64, Vec<String>>,
    index: i64,
    field: &str,
) {
    if let Some(chunks) = parts.remove(&index) {
        if !chunks.is_empty() {
            let joined = chunks.concat();
            let existing = block
                .get(field)
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            block[field] = Value::String(existing + &joined);
        }
    }
}

impl AnthropicAccumulator {
    pub fn new() -> Self {
        Self {
            message: json!({}),
            ..Self::default()
        }
    }

    fn join_all_parts(&mut self, index: i64) {
        let Self {
            blocks,
            text_parts,
            thinking_parts,
            signature_parts,
            ..
        } = self;
        if let Some(block) = blocks.get_mut(&index) {
            join_block_parts(block, text_parts, index, "text");
            join_block_parts(block, thinking_parts, index, "thinking");
            join_block_parts(block, signature_parts, index, "signature");
        }
    }

    pub fn ingest(&mut self, payload: &Value) {
        let event_type = payload.get("type").and_then(Value::as_str).unwrap_or("");
        let index = payload.get("index").and_then(Value::as_i64).unwrap_or(0);
        match event_type {
            "message_start" => {
                if let Some(message) = payload.get("message").filter(|value| value.is_object()) {
                    self.message = message.clone();
                    self.content = message
                        .get("content")
                        .and_then(Value::as_array)
                        .cloned()
                        .unwrap_or_default();
                    self.usage = message
                        .get("usage")
                        .and_then(Value::as_object)
                        .cloned()
                        .unwrap_or_default();
                }
            }
            "content_block_start" => {
                if let Some(block) = payload
                    .get("content_block")
                    .filter(|value| value.is_object())
                {
                    self.blocks.insert(index, block.clone());
                    self.json_buffers.insert(index, Vec::new());
                }
            }
            "content_block_delta" => {
                let Some(delta) = payload.get("delta").and_then(Value::as_object) else {
                    return;
                };
                if !self.blocks.get(&index).is_some_and(Value::is_object) {
                    return;
                }
                match delta.get("type").and_then(Value::as_str).unwrap_or("") {
                    "text_delta" => {
                        let text = delta
                            .get("text")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string();
                        self.text_parts.entry(index).or_default().push(text);
                    }
                    "input_json_delta" => {
                        let chunk = delta
                            .get("partial_json")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string();
                        self.json_buffers.entry(index).or_default().push(chunk);
                    }
                    "thinking_delta" => {
                        let thinking = delta
                            .get("thinking")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string();
                        self.thinking_parts.entry(index).or_default().push(thinking);
                    }
                    "signature_delta" => {
                        let signature = delta
                            .get("signature")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string();
                        self.signature_parts
                            .entry(index)
                            .or_default()
                            .push(signature);
                    }
                    "citations_delta" => {
                        if let Some(citation) =
                            delta.get("citation").filter(|value| !value.is_null())
                        {
                            if let Some(block) = self.blocks.get_mut(&index) {
                                if !block.get("citations").is_some_and(Value::is_array) {
                                    block["citations"] = json!([]);
                                }
                                if let Some(citations) =
                                    block.get_mut("citations").and_then(Value::as_array_mut)
                                {
                                    citations.push(citation.clone());
                                }
                            }
                        }
                    }
                    _ => {}
                }
            }
            "content_block_stop" => {
                let buffer = self.json_buffers.remove(&index).map(|parts| parts.concat());
                self.join_all_parts(index);
                if let Some(buffer) = buffer.filter(|buffer| !buffer.is_empty()) {
                    if let Some(block) = self.blocks.get_mut(&index) {
                        if block.get("type").and_then(Value::as_str) == Some("tool_use") {
                            let input = serde_json::from_str(&buffer).unwrap_or_else(|_| json!({}));
                            block["input"] = input;
                        }
                    }
                }
            }
            "message_delta" => {
                if let Some(stop_reason) = payload
                    .get("delta")
                    .and_then(|delta| delta.get("stop_reason"))
                    .filter(|value| !value.is_null() && **value != Value::Bool(false))
                {
                    self.stop_reason = Some(stop_reason.clone());
                }
                if let Some(usage) = payload.get("usage").and_then(Value::as_object) {
                    for (key, value) in usage {
                        self.usage.insert(key.clone(), value.clone());
                    }
                }
            }
            "message_stop" => self.done = true,
            _ => {}
        }
    }

    pub fn finish(mut self, fallback_model: &str) -> Value {
        // Blocks whose stop event never arrived still get their parts joined.
        let indices: Vec<i64> = self.blocks.keys().copied().collect();
        for index in indices {
            self.join_all_parts(index);
        }

        let base = self.message;
        let mut content: Vec<Value> = self.blocks.into_values().collect();
        if content.is_empty() {
            content = self.content;
        }
        let usage = if self.usage.is_empty() {
            base.get("usage").cloned().unwrap_or_else(|| json!({}))
        } else {
            Value::Object(self.usage)
        };
        let now = now_secs();
        json!({
            "id": base.get("id").cloned().unwrap_or_else(|| json!(format!("msg_opencode_{now}"))),
            "type": "message",
            "role": "assistant",
            "model": base.get("model").cloned().unwrap_or_else(|| json!(fallback_model)),
            "content": content,
            "stop_reason": self.stop_reason.or_else(|| base.get("stop_reason").cloned()).unwrap_or(Value::Null),
            "stop_sequence": base.get("stop_sequence").cloned().unwrap_or(Value::Null),
            "usage": usage,
        })
    }
}

pub async fn collect_anthropic_message(
    lines: &mut LineStream,
    fallback_model: &str,
) -> Result<Value, CollectError> {
    let mut accumulator = AnthropicAccumulator::new();
    drain_lines(lines, |payload| {
        accumulator.ingest(&payload);
        Ok(())
    })
    .await?;
    Ok(accumulator.finish(fallback_model))
}

// ---------------------------------------------------------------------------
// OpenAI Responses API accumulator
// ---------------------------------------------------------------------------
#[derive(Default)]
pub struct ResponsesAccumulator {
    text_parts: Vec<String>,
    response_object: Option<Value>,
    output_items: Vec<Value>,
    created_at: i64,
}

impl ResponsesAccumulator {
    pub fn new() -> Self {
        Self {
            created_at: now_secs(),
            ..Self::default()
        }
    }

    pub fn ingest(&mut self, payload: &Value) {
        match payload.get("type").and_then(Value::as_str).unwrap_or("") {
            "response.output_text.delta" => {
                let delta = payload
                    .get("delta")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                self.text_parts.push(delta);
            }
            "response.output_item.done" => {
                if let Some(item) = payload.get("item").filter(|value| value.is_object()) {
                    self.output_items.push(item.clone());
                }
            }
            "response.completed" => {
                if let Some(response) = payload.get("response").filter(|value| value.is_object()) {
                    self.response_object = Some(response.clone());
                }
            }
            _ => {}
        }
    }

    pub fn finish(self, fallback_model: &str) -> Value {
        if let Some(response) = self.response_object {
            return response;
        }
        let text: String = self.text_parts.concat();
        let output = if self.output_items.is_empty() {
            json!([{
                "type": "message",
                "role": "assistant",
                "content": [{"type": "output_text", "text": text}]
            }])
        } else {
            Value::Array(self.output_items)
        };
        let now = now_secs();
        let mut result = json!({
            "id": format!("resp_opencode_{now}"),
            "object": "response",
            "created_at": self.created_at,
            "status": "completed",
            "model": fallback_model,
            "output": output,
        });
        if !text.is_empty() {
            result["output_text"] = Value::String(text);
        }
        result
    }
}

pub async fn collect_responses_api(
    lines: &mut LineStream,
    fallback_model: &str,
) -> Result<Value, CollectError> {
    let mut accumulator = ResponsesAccumulator::new();
    drain_lines(lines, |payload| {
        accumulator.ingest(&payload);
        Ok(())
    })
    .await?;
    Ok(accumulator.finish(fallback_model))
}
