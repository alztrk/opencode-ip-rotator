//! Ported from `tests/test_opencode_free.py`: SSE stream aggregation for chat
//! completions, Anthropic messages and Responses API.

use bytes::Bytes;
use futures_util::stream;
use serde_json::{json, Value};

use opencode_ip_rotator::upstream::sse::{
    collect_anthropic_message, collect_chat_completion, collect_responses_api, CollectError,
    LineStream,
};

fn sse(payload: Value) -> String {
    format!("data: {}", serde_json::to_string(&payload).unwrap())
}

fn lines_stream(lines: Vec<String>, retry_after: Option<i64>) -> LineStream {
    let chunks: Vec<Result<Bytes, reqwest::Error>> = lines
        .into_iter()
        .map(|line| Ok(Bytes::from(format!("{line}\n"))))
        .collect();
    LineStream::from_stream(Box::pin(stream::iter(chunks)), retry_after)
}

#[tokio::test]
async fn chat_stream_is_aggregated() {
    let mut lines = lines_stream(
        vec![
            sse(json!({
                "id": "chat-1", "created": 123, "model": "big-pickle",
                "choices": [{"delta": {"role": "assistant"}}]
            })),
            sse(json!({"choices": [{"delta": {"content": "Hello "}}]})),
            sse(json!({
                "choices": [{"delta": {"content": "world"}, "finish_reason": "stop"}]
            })),
            sse(json!({
                "choices": [], "usage": {"prompt_tokens": 3, "completion_tokens": 2}
            })),
            "data: [DONE]".to_string(),
        ],
        None,
    );
    let result = collect_chat_completion(&mut lines, "big-pickle")
        .await
        .expect("chat completion");
    assert_eq!(result["id"], json!("chat-1"));
    assert_eq!(result["created"], json!(123));
    assert_eq!(
        result["choices"][0]["message"]["content"],
        json!("Hello world")
    );
    assert_eq!(result["choices"][0]["finish_reason"], json!("stop"));
    assert_eq!(result["usage"]["prompt_tokens"], json!(3));
}

#[tokio::test]
async fn chat_stream_aggregates_tool_calls() {
    let mut lines = lines_stream(
        vec![
            sse(json!({
                "choices": [{"delta": {"tool_calls": [
                    {"index": 0, "id": "call_1", "function": {"name": "read", "arguments": "{\"path\":"}}
                ]}}]
            })),
            sse(json!({
                "choices": [{"delta": {"tool_calls": [
                    {"index": 0, "function": {"arguments": "\"a.txt\"}"}}
                ]}, "finish_reason": "tool_calls"}]
            })),
        ],
        None,
    );
    let result = collect_chat_completion(&mut lines, "big-pickle")
        .await
        .expect("chat completion");
    let message = &result["choices"][0]["message"];
    assert_eq!(message["tool_calls"][0]["id"], json!("call_1"));
    assert_eq!(message["tool_calls"][0]["function"]["name"], json!("read"));
    assert_eq!(
        message["tool_calls"][0]["function"]["arguments"],
        json!("{\"path\":\"a.txt\"}")
    );
}

#[tokio::test]
async fn chat_stream_collects_reasoning_details_refusal_and_parts() {
    let mut lines = lines_stream(
        vec![
            sse(json!({
                "choices": [{"delta": {"content": [{"type": "text", "text": "Hi"}]}}]
            })),
            sse(json!({
                "choices": [{"delta": {"reasoning_details": [
                    {"type": "reasoning.text", "text": "thinking...", "index": 0},
                    {"type": "reasoning.encrypted", "data": "gAAA"}
                ]}}]
            })),
            sse(json!({
                "choices": [{"delta": {"refusal": "No."}, "finish_reason": "stop"}]
            })),
        ],
        None,
    );
    let result = collect_chat_completion(&mut lines, "big-pickle")
        .await
        .expect("chat completion");
    let message = &result["choices"][0]["message"];
    assert_eq!(message["content"], json!("Hi"));
    assert_eq!(message["reasoning_content"], json!("thinking..."));
    assert_eq!(message["reasoning_details"].as_array().unwrap().len(), 2);
    assert_eq!(message["refusal"], json!("No."));
}

#[tokio::test]
async fn anthropic_stream_collects_citations() {
    let mut lines = lines_stream(
        vec![
            sse(json!({
                "type": "message_start",
                "message": {
                    "id": "msg_1", "model": "big-pickle", "role": "assistant",
                    "content": [], "usage": {"input_tokens": 4}
                }
            })),
            sse(json!({
                "type": "content_block_start", "index": 0,
                "content_block": {"type": "text", "text": ""}
            })),
            sse(json!({
                "type": "content_block_delta", "index": 0,
                "delta": {"type": "text_delta", "text": "Hi"}
            })),
            sse(json!({
                "type": "content_block_delta", "index": 0,
                "delta": {
                    "type": "citations_delta",
                    "citation": {"type": "char_location", "cited_text": "x"}
                }
            })),
            sse(json!({"type": "content_block_stop", "index": 0})),
            sse(json!({"type": "message_stop"})),
        ],
        None,
    );
    let result = collect_anthropic_message(&mut lines, "big-pickle")
        .await
        .expect("anthropic message");
    assert_eq!(result["content"][0]["text"], json!("Hi"));
    assert_eq!(
        result["content"][0]["citations"].as_array().unwrap().len(),
        1
    );
}

#[tokio::test]
async fn error_inside_stream_is_returned() {
    let mut lines = lines_stream(
        vec![sse(json!({
            "type": "error",
            "error": {
                "type": "FreeTierError",
                "message": "OpenCode's free tier can only be used from within OpenCode"
            }
        }))],
        None,
    );
    match collect_chat_completion(&mut lines, "big-pickle").await {
        Err(CollectError::Upstream(error)) => {
            assert_eq!(error.status_code, 403);
            assert_eq!(error.kind, "free_tier");
        }
        other => panic!("expected upstream error, got {other:?}"),
    }
}

#[tokio::test]
async fn stream_error_preserves_retry_after() {
    let mut lines = lines_stream(
        vec![sse(json!({
            "type": "error",
            "error": {"type": "FreeUsageLimitError", "message": "limit reached"}
        }))],
        Some(60),
    );
    match collect_chat_completion(&mut lines, "big-pickle").await {
        Err(CollectError::Upstream(error)) => {
            assert_eq!(error.status_code, 429);
            assert_eq!(error.kind, "free_usage_limit");
            assert_eq!(error.retry_after, Some(60));
        }
        other => panic!("expected upstream error, got {other:?}"),
    }
}

#[tokio::test]
async fn anthropic_stream_is_aggregated() {
    let mut lines = lines_stream(
        vec![
            sse(json!({
                "type": "message_start",
                "message": {
                    "id": "msg_1", "model": "big-pickle", "role": "assistant",
                    "content": [], "usage": {"input_tokens": 4}
                }
            })),
            sse(json!({
                "type": "content_block_start", "index": 0,
                "content_block": {"type": "text", "text": ""}
            })),
            sse(json!({
                "type": "content_block_delta", "index": 0,
                "delta": {"type": "text_delta", "text": "Hi"}
            })),
            sse(json!({"type": "content_block_stop", "index": 0})),
            sse(json!({
                "type": "message_delta",
                "delta": {"stop_reason": "end_turn"},
                "usage": {"output_tokens": 1}
            })),
            sse(json!({"type": "message_stop"})),
        ],
        None,
    );
    let result = collect_anthropic_message(&mut lines, "big-pickle")
        .await
        .expect("anthropic message");
    assert_eq!(result["id"], json!("msg_1"));
    assert_eq!(result["content"][0]["text"], json!("Hi"));
    assert_eq!(result["stop_reason"], json!("end_turn"));
    assert_eq!(result["usage"]["output_tokens"], json!(1));
}

#[tokio::test]
async fn anthropic_tool_use_input_is_parsed_from_json_deltas() {
    let mut lines = lines_stream(
        vec![
            sse(json!({
                "type": "message_start",
                "message": {
                    "id": "msg_tool", "model": "big-pickle", "role": "assistant",
                    "content": [], "usage": {}
                }
            })),
            sse(json!({
                "type": "content_block_start", "index": 0,
                "content_block": {"type": "tool_use", "id": "tool_1", "name": "read", "input": {}}
            })),
            sse(json!({
                "type": "content_block_delta", "index": 0,
                "delta": {"type": "input_json_delta", "partial_json": "{\"path\":"}
            })),
            sse(json!({
                "type": "content_block_delta", "index": 0,
                "delta": {"type": "input_json_delta", "partial_json": "\"a.txt\"}"}
            })),
            sse(json!({"type": "content_block_stop", "index": 0})),
            sse(json!({
                "type": "message_delta", "delta": {"stop_reason": "tool_use"}, "usage": {}
            })),
            sse(json!({"type": "message_stop"})),
        ],
        None,
    );
    let result = collect_anthropic_message(&mut lines, "big-pickle")
        .await
        .expect("anthropic message");
    assert_eq!(result["content"][0]["input"]["path"], json!("a.txt"));
}

#[tokio::test]
async fn responses_stream_uses_completed_object() {
    let mut lines = lines_stream(
        vec![
            sse(json!({"type": "response.output_text.delta", "delta": "Hi"})),
            sse(json!({
                "type": "response.completed",
                "response": {
                    "id": "resp_1", "object": "response", "status": "completed",
                    "output_text": "Hi", "output": []
                }
            })),
        ],
        None,
    );
    let result = collect_responses_api(&mut lines, "big-pickle")
        .await
        .expect("responses api");
    assert_eq!(result["id"], json!("resp_1"));
    assert_eq!(result["output_text"], json!("Hi"));
}

#[tokio::test]
async fn responses_stream_falls_back_to_a_built_response() {
    let mut lines = lines_stream(
        vec![sse(
            json!({"type": "response.output_text.delta", "delta": "Hi"}),
        )],
        None,
    );
    let result = collect_responses_api(&mut lines, "big-pickle")
        .await
        .expect("responses api");
    assert_eq!(result["status"], json!("completed"));
    assert_eq!(result["output_text"], json!("Hi"));
    assert_eq!(result["model"], json!("big-pickle"));
}

#[tokio::test]
async fn sse_lines_split_across_arbitrary_chunks() {
    let raw = format!(
        "{}\n{}\n: keep-alive comment\n\ndata: [DONE]\n{}",
        sse(json!({"choices": [{"delta": {"content": "Hel"}}]})),
        sse(json!({"choices": [{"delta": {"content": "lo"}}]})),
        sse(json!({"choices": [{"delta": {"content": "!"}}]})),
    );
    let chunks: Vec<Result<Bytes, reqwest::Error>> = raw
        .as_bytes()
        .chunks(11)
        .map(|chunk| Ok(Bytes::copy_from_slice(chunk)))
        .collect();
    let mut lines = LineStream::from_stream(Box::pin(stream::iter(chunks)), None);
    let result = collect_chat_completion(&mut lines, "fallback-model")
        .await
        .expect("chat completion");
    assert_eq!(result["choices"][0]["message"]["content"], json!("Hello!"));
    assert_eq!(result["model"], json!("fallback-model"));
}
