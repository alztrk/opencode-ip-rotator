import json
import unittest
from types import SimpleNamespace

import services.upstream as free_tier


class FakeResponse:
    def __init__(self, lines, headers=None):
        self._lines = [
            line.encode("utf-8") if isinstance(line, str) else line for line in lines
        ]
        self.headers = headers or {}

    def iter_lines(self):
        yield from self._lines


def sse(payload):
    return "data: " + json.dumps(payload)


class SessionIdTests(unittest.TestCase):
    def test_session_id_matches_opencode_shape(self):
        session_id = free_tier.generate_session_id("conv", 1_700_000_000_000)
        self.assertTrue(session_id.startswith("ses_"))
        self.assertEqual(len(session_id), 30)
        self.assertTrue(free_tier.is_valid_session_id(session_id))

    def test_session_id_encodes_descending_timestamp(self):
        timestamp = 1_700_000_000_000
        session_id = free_tier.generate_session_id("conv", timestamp)
        encoded = int(session_id[4:16], 16)
        expected = (~(timestamp * 0x1000 + 1)) & 0xFFFF_FFFF_FFFF
        self.assertEqual(encoded, expected)

    def test_session_id_is_deterministic_per_seed(self):
        first = free_tier.generate_session_id("conv", 1_700_000_000_000)
        second = free_tier.generate_session_id("conv", 1_700_000_000_000)
        other = free_tier.generate_session_id("other", 1_700_000_000_000)
        self.assertEqual(first, second)
        self.assertNotEqual(first, other)

    def test_invalid_session_ids_are_rejected(self):
        for value in ("", "ses_short", "abc", None, "ses_" + "z" * 26):
            self.assertFalse(free_tier.is_valid_session_id(value))


class HeaderTests(unittest.TestCase):
    def test_headers_identify_the_opencode_cli(self):
        headers = free_tier.opencode_free_headers("ses_0123456789ab" + "A" * 14)
        self.assertTrue(headers["User-Agent"].startswith("opencode/"))
        self.assertEqual(headers["Authorization"], "Bearer public")
        self.assertEqual(headers["Accept"], "*/*")
        self.assertEqual(headers["x-opencode-client"], "cli")
        self.assertRegex(headers["b3"], r"^[0-9a-f]{32}-[0-9a-f]{16}-1-[0-9a-f]{16}$")
        self.assertRegex(headers["traceparent"], r"^00-[0-9a-f]{32}-[0-9a-f]{16}-01$")
        for name in (
            "x-opencode-session",
            "x-opencode-session-id",
            "x-session-affinity",
            "x-session-id",
        ):
            self.assertTrue(free_tier.is_valid_session_id(headers[name]))

    def test_invalid_client_session_id_is_replaced(self):
        headers = free_tier.opencode_free_headers("not-a-session")
        self.assertTrue(free_tier.is_valid_session_id(headers["x-opencode-session"]))

    def test_affinity_and_parent_headers_match_upstream_v2(self):
        own = free_tier.generate_session_id("own", 1_700_000_000_000)
        root = free_tier.generate_session_id("root", 1_700_000_000_000)
        parent = free_tier.generate_session_id("parent", 1_700_000_000_000)
        headers = free_tier.opencode_free_headers(own, affinity_id=root, parent_id=parent)
        self.assertEqual(headers["x-opencode-session-id"], own)
        self.assertEqual(headers["x-opencode-session"], root)
        self.assertEqual(headers["x-session-affinity"], root)
        self.assertEqual(headers["x-session-id"], root)
        self.assertEqual(headers["x-opencode-parent-session-id"], parent)
        self.assertEqual(headers["x-parent-session-id"], parent)
        # Invalid parent ids are dropped, affinity falls back to own id.
        headers = free_tier.opencode_free_headers(own, affinity_id="bad", parent_id="bad")
        self.assertEqual(headers["x-opencode-session"], own)
        self.assertNotIn("x-opencode-parent-session-id", headers)

    def test_project_id_defaults_to_global(self):
        # Upstream v2 sends x-opencode-project on every request.
        headers = free_tier.opencode_free_headers()
        self.assertEqual(headers["x-opencode-project"], "global")
        headers = free_tier.opencode_free_headers(project_id="project-1")
        self.assertEqual(headers["x-opencode-project"], "project-1")

    def test_session_id_from_request_headers(self):
        class Headers:
            def __init__(self, values):
                self._values = values

            def get(self, name):
                return self._values.get(name)

        session_id = free_tier.generate_session_id("client", 1_700_000_000_000)
        headers = Headers({"x-opencode-session-id": session_id})
        self.assertEqual(free_tier.session_id_from_headers(headers), session_id)

    def test_build_headers_preserves_opencode_trace_and_project_identity(self):
        session_id = "ses_0123456789ab" + "A" * 14
        trace_id = "ac716efd6125d39b33e9109fa16ff049"
        span_id = "f0fc5335ca2b3ff8"
        b3 = f"{trace_id}-{span_id}-1-7bd55d0dadd7246d"
        traceparent = f"00-{trace_id}-{span_id}-01"

        class Headers:
            def __init__(self, values):
                self._values = values

            def get(self, name):
                return self._values.get(name)

        request = SimpleNamespace(
            headers=Headers(
                {
                    "x-opencode-session": session_id,
                    "x-opencode-session-id": session_id,
                    "x-session-affinity": session_id,
                    "x-session-id": session_id,
                    "x-opencode-project": "a" * 40,
                    "b3": b3,
                    "traceparent": traceparent,
                }
            )
        )
        headers = free_tier.build_upstream_headers(request, "chat")

        self.assertEqual(headers["b3"], b3)
        self.assertEqual(headers["traceparent"], traceparent)
        self.assertEqual(headers["x-opencode-project"], "a" * 40)
        self.assertEqual(
            list(headers),
            [
                "Authorization",
                "Content-Type",
                "User-Agent",
                "b3",
                "traceparent",
                "x-opencode-client",
                "x-opencode-project",
                "x-opencode-session",
                "x-opencode-session-id",
                "x-session-affinity",
                "x-session-id",
                "Accept",
            ],
        )

    def test_build_headers_rejects_malformed_project_header_values(self):
        class Headers:
            def __init__(self, values):
                self._values = values

            def get(self, name):
                return self._values.get(name)

        for value in (" project", "project ", "bad\x00project"):
            with self.subTest(value=repr(value)):
                request = SimpleNamespace(
                    headers=Headers({"x-opencode-project": value})
                )
                headers = free_tier.build_upstream_headers(request, "chat")
                self.assertEqual(headers["x-opencode-project"], "global")

    def test_transport_headers_match_bun_fetch_http_defaults(self):
        headers = free_tier._opencode_transport_headers(
            free_tier.opencode_free_headers("ses_0123456789ab" + "A" * 14),
            "https://opencode.ai/inference/openai/v1/chat/completions",
        )
        self.assertEqual(headers["Accept"], "*/*")
        self.assertEqual(headers["Host"], "opencode.ai")
        self.assertEqual(headers["Accept-Encoding"], "gzip, deflate, br, zstd")
        self.assertEqual(headers["Connection"], "keep-alive")


class ChatShapeTests(unittest.TestCase):
    def test_shape_adds_env_read_tool_and_streaming(self):
        body = {
            "messages": [{"role": "system", "content": "You are helpful."}],
            "stream": False,
        }
        free_tier.apply_free_request_shape(body, "chat")

        content = body["messages"][0]["content"]
        self.assertTrue(content.startswith("Today's date: "))
        self.assertIn("Here is some useful information about the environment you are running in:", content)
        self.assertIn(
            "<env>\n  Working directory: /workspace\n"
            "  Workspace root folder: /workspace\n"
            "  Is directory a git repo: no\n"
            "  Platform: linux\n"
            "  Prefer /tmp over generic system temporary directories",
            content,
        )
        self.assertTrue(content.endswith("You are helpful."))
        self.assertTrue(body["stream"])
        self.assertEqual(body["stream_options"], {"include_usage": True})
        self.assertEqual(body["tool_choice"], "none")
        names = [
            tool.get("function", {}).get("name") for tool in body["tools"]
        ]
        self.assertIn("read", names)

    def test_shape_is_idempotent(self):
        body = {"messages": [{"role": "system", "content": "prompt"}]}
        free_tier.apply_free_request_shape(body, "chat")
        free_tier.apply_free_request_shape(body, "chat")
        self.assertEqual(body["messages"][0]["content"].count("<env>"), 1)
        self.assertEqual(body["stream_options"], {"include_usage": True})

    def test_shape_forces_stream_usage_setting(self):
        body = {
            "messages": [{"role": "user", "content": "hi"}],
            "stream_options": {"include_usage": False, "custom": "keep"},
        }
        free_tier.apply_free_request_shape(body, "chat")
        self.assertEqual(
            body["stream_options"],
            {"include_usage": True, "custom": "keep"},
        )

    def test_shape_inserts_system_message_when_missing(self):
        body = {"messages": [{"role": "user", "content": "hi"}]}
        free_tier.apply_free_request_shape(body, "chat")
        self.assertEqual(body["messages"][0]["role"], "system")
        self.assertIn("Working directory:", body["messages"][0]["content"])

    def test_shape_keeps_existing_tools_and_tool_choice(self):
        body = {
            "messages": [{"role": "user", "content": "hi"}],
            "tools": [
                {"type": "function", "function": {"name": "bash", "parameters": {}}}
            ],
            "tool_choice": "auto",
        }
        free_tier.apply_free_request_shape(body, "chat")
        names = [
            tool.get("function", {}).get("name") for tool in body["tools"]
        ]
        self.assertEqual(names, ["bash", "glob", "grep", "read"])
        self.assertEqual(body["tool_choice"], "auto")

    def test_existing_read_tool_is_not_duplicated(self):
        body = {
            "messages": [{"role": "user", "content": "hi"}],
            "tools": [
                {"type": "function", "function": {"name": "read", "parameters": {}}}
            ],
        }
        free_tier.apply_free_request_shape(body, "chat")
        names = [
            tool.get("function", {}).get("name") for tool in body["tools"]
        ]
        self.assertEqual(names.count("read"), 1)
        # Use OpenCode 2.x's "shell" name and don't add an obsolete alias.
        self.assertEqual(set(names), {"shell", "glob", "grep", "read"})

    def test_opencode_v2_tool_manifest_is_left_unchanged(self):
        names = [
            "edit",
            "glob",
            "grep",
            "question",
            "read",
            "shell",
            "skill",
            "subagent",
            "webfetch",
            "websearch",
            "write",
            "execute",
        ]
        tools = [
            {
                "type": "function",
                "function": {
                    "name": name,
                    "description": f"Description for {name}",
                    "parameters": {"type": "object", "properties": {}},
                },
            }
            for name in names
        ]
        content = "OpenCode prompt\n<env>\n  Working directory: /workspace\n</env>"
        body = {
            "messages": [{"role": "system", "content": content}],
            "tools": tools,
            "stream": True,
            "stream_options": {"include_usage": True},
            "max_completion_tokens": 1000,
        }

        free_tier.apply_free_request_shape(body, "chat")

        self.assertEqual(body["tools"], tools)
        self.assertEqual(body["messages"][0]["content"], content)
        self.assertEqual(body["stream_options"], {"include_usage": True})

    def test_real_workspace_is_used_without_compatibility_note(self):
        body = {"messages": [{"role": "system", "content": "prompt"}]}
        free_tier.apply_free_request_shape(
            body, "chat", workspace="/workspace/repository"
        )
        content = body["messages"][0]["content"]
        self.assertIn(
            "<env>\n  Working directory: /workspace/repository\n"
            "  Workspace root folder: /workspace/repository\n",
            content,
        )
        self.assertNotIn("compatibility marker", content)

    def test_unsafe_workspace_falls_back_to_placeholder(self):
        body = {"messages": [{"role": "system", "content": "prompt"}]}
        free_tier.apply_free_request_shape(body, "chat", workspace="relative/path")
        content = body["messages"][0]["content"]
        self.assertIn(
            "<env>\n  Working directory: /workspace\n"
            "  Workspace root folder: /workspace\n"
            "  Is directory a git repo: no\n"
            "  Platform: linux\n",
            content,
        )
        self.assertIn("compatibility marker", content)


class OtherEndpointShapeTests(unittest.TestCase):
    def test_anthropic_shape_prefixes_system_and_adds_read_tool(self):
        body = {"system": "Anthropic prompt", "stream": False}
        free_tier.apply_free_request_shape(body, "messages")
        self.assertTrue(body["system"].startswith("Today's date: "))
        self.assertIn("<env>", body["system"])
        self.assertTrue(body["system"].endswith("Anthropic prompt"))
        self.assertTrue(body["stream"])
        read_tools = [t for t in body["tools"] if t["name"] == "read"]
        self.assertEqual(len(read_tools), 1)
        self.assertIn("input_schema", read_tools[0])
        self.assertEqual({t["name"] for t in body["tools"]}, {"shell", "glob", "grep", "read"})
        self.assertEqual(body["tool_choice"], {"type": "none"})

    def test_anthropic_list_system_gets_a_leading_env_block(self):
        body = {"system": [{"type": "text", "text": "prompt"}]}
        free_tier.apply_free_request_shape(body, "messages")
        self.assertEqual(body["system"][0]["type"], "text")
        self.assertIn("Working directory:", body["system"][0]["text"])
        self.assertEqual(body["system"][1]["text"], "prompt")

    def test_responses_shape_uses_instructions_and_top_level_tools(self):
        body = {"instructions": "Responses prompt", "stream": False}
        free_tier.apply_free_request_shape(body, "responses")
        self.assertTrue(body["instructions"].startswith("Today's date: "))
        self.assertIn("<env>", body["instructions"])
        self.assertTrue(body["stream"])
        self.assertEqual({t["name"] for t in body["tools"]}, {"shell", "glob", "grep", "read"})
        self.assertEqual(body["tool_choice"], "none")


class ErrorClassificationTests(unittest.TestCase):
    def test_free_tier_error_is_recognized(self):
        payload = {
            "type": "error",
            "error": {
                "type": "FreeTierError",
                "message": "OpenCode's free tier can only be used from within OpenCode",
            },
        }
        self.assertEqual(free_tier.classify_error(payload), "free_tier")
        error = free_tier.error_to_exception(payload)
        self.assertIsNotNone(error)
        self.assertEqual(error.status_code, 403)
        self.assertEqual(error.kind, "free_tier")

    def test_free_usage_limit_is_recognized(self):
        payload = {
            "error": {
                "type": "FreeUsageLimitError",
                "message": "Free usage limit reached.",
            }
        }
        self.assertEqual(free_tier.classify_error(payload), "free_usage_limit")
        error = free_tier.error_to_exception(payload, retry_after=60)
        self.assertEqual(error.status_code, 429)
        self.assertEqual(error.retry_after, 60)

    def test_plain_message_is_recognized(self):
        value = "OpenCode's free tier can only be used from within OpenCode"
        self.assertEqual(free_tier.classify_error(value), "free_tier")

    def test_normal_chunk_is_not_an_error(self):
        payload = {"choices": [{"delta": {"content": "hello"}}]}
        self.assertIsNone(free_tier.classify_error(payload))
        self.assertIsNone(free_tier.error_to_exception(payload))


class StreamAggregationTests(unittest.TestCase):
    def test_chat_stream_is_aggregated(self):
        response = FakeResponse(
            [
                sse({"id": "chat-1", "created": 123, "model": "big-pickle",
                     "choices": [{"delta": {"role": "assistant"}}]}),
                sse({"choices": [{"delta": {"content": "Hello "}}]}),
                sse({"choices": [{"delta": {"content": "world"}, "finish_reason": "stop"}]}),
                sse({"choices": [], "usage": {"prompt_tokens": 3, "completion_tokens": 2}}),
                "data: [DONE]",
            ]
        )
        result = free_tier.collect_chat_completion(response, "big-pickle")
        self.assertEqual(result["id"], "chat-1")
        self.assertEqual(result["created"], 123)
        self.assertEqual(result["choices"][0]["message"]["content"], "Hello world")
        self.assertEqual(result["choices"][0]["finish_reason"], "stop")
        self.assertEqual(result["usage"]["prompt_tokens"], 3)

    def test_chat_stream_aggregates_tool_calls(self):
        response = FakeResponse(
            [
                sse({"choices": [{"delta": {"tool_calls": [
                    {"index": 0, "id": "call_1", "function": {"name": "read", "arguments": "{\"path\":"}}
                ]}}]}),
                sse({"choices": [{"delta": {"tool_calls": [
                    {"index": 0, "function": {"arguments": "\"a.txt\"}"}}
                ]}, "finish_reason": "tool_calls"}]}),
            ]
        )
        result = free_tier.collect_chat_completion(response, "big-pickle")
        message = result["choices"][0]["message"]
        self.assertEqual(message["tool_calls"][0]["id"], "call_1")
        self.assertEqual(message["tool_calls"][0]["function"]["name"], "read")
        self.assertEqual(
            message["tool_calls"][0]["function"]["arguments"], "{\"path\":\"a.txt\"}"
        )

    def test_chat_stream_collects_reasoning_details_refusal_and_parts(self):
        response = FakeResponse(
            [
                sse({"choices": [{"delta": {"content": [{"type": "text", "text": "Hi"}]}}]}),
                sse({"choices": [{"delta": {"reasoning_details": [
                    {"type": "reasoning.text", "text": "thinking...", "index": 0},
                    {"type": "reasoning.encrypted", "data": "gAAA"},
                ]}}]}),
                sse({"choices": [{"delta": {"refusal": "No."}, "finish_reason": "stop"}]}),
            ]
        )
        result = free_tier.collect_chat_completion(response, "big-pickle")
        message = result["choices"][0]["message"]
        self.assertEqual(message["content"], "Hi")
        self.assertEqual(message["reasoning_content"], "thinking...")
        self.assertEqual(len(message["reasoning_details"]), 2)
        self.assertEqual(message["refusal"], "No.")

    def test_anthropic_stream_collects_citations(self):
        response = FakeResponse(
            [
                sse({"type": "message_start", "message": {
                    "id": "msg_1", "model": "big-pickle", "role": "assistant",
                    "content": [], "usage": {"input_tokens": 4},
                }}),
                sse({"type": "content_block_start", "index": 0,
                     "content_block": {"type": "text", "text": ""}}),
                sse({"type": "content_block_delta", "index": 0,
                     "delta": {"type": "text_delta", "text": "Hi"}}),
                sse({"type": "content_block_delta", "index": 0,
                     "delta": {"type": "citations_delta", "citation": {"type": "char_location", "cited_text": "x"}}}),
                sse({"type": "content_block_stop", "index": 0}),
                sse({"type": "message_stop"}),
            ]
        )
        result = free_tier.collect_anthropic_message(response, "big-pickle")
        self.assertEqual(result["content"][0]["text"], "Hi")
        self.assertEqual(len(result["content"][0]["citations"]), 1)

    def test_error_inside_stream_raises(self):
        response = FakeResponse(
            [
                sse({"type": "error", "error": {
                    "type": "FreeTierError",
                    "message": "OpenCode's free tier can only be used from within OpenCode",
                }})
            ]
        )
        with self.assertRaises(free_tier.UpstreamAPIError) as context:
            free_tier.collect_chat_completion(response, "big-pickle")
        self.assertEqual(context.exception.status_code, 403)

    def test_anthropic_stream_is_aggregated(self):
        response = FakeResponse(
            [
                sse({"type": "message_start", "message": {
                    "id": "msg_1", "model": "big-pickle", "role": "assistant",
                    "content": [], "usage": {"input_tokens": 4},
                }}),
                sse({"type": "content_block_start", "index": 0,
                     "content_block": {"type": "text", "text": ""}}),
                sse({"type": "content_block_delta", "index": 0,
                     "delta": {"type": "text_delta", "text": "Hi"}}),
                sse({"type": "content_block_stop", "index": 0}),
                sse({"type": "message_delta", "delta": {"stop_reason": "end_turn"},
                     "usage": {"output_tokens": 1}}),
                sse({"type": "message_stop"}),
            ]
        )
        result = free_tier.collect_anthropic_message(response, "big-pickle")
        self.assertEqual(result["id"], "msg_1")
        self.assertEqual(result["content"][0]["text"], "Hi")
        self.assertEqual(result["stop_reason"], "end_turn")
        self.assertEqual(result["usage"]["output_tokens"], 1)

    def test_responses_stream_uses_completed_object(self):
        response = FakeResponse(
            [
                sse({"type": "response.output_text.delta", "delta": "Hi"}),
                sse({"type": "response.completed", "response": {
                    "id": "resp_1", "object": "response", "status": "completed",
                    "output_text": "Hi", "output": [],
                }}),
            ]
        )
        result = free_tier.collect_responses_api(response, "big-pickle")
        self.assertEqual(result["id"], "resp_1")
        self.assertEqual(result["output_text"], "Hi")

    def test_responses_stream_falls_back_to_a_built_response(self):
        response = FakeResponse(
            [sse({"type": "response.output_text.delta", "delta": "Hi"})]
        )
        result = free_tier.collect_responses_api(response, "big-pickle")
        self.assertEqual(result["status"], "completed")
        self.assertEqual(result["output_text"], "Hi")


class SseReframeTests(unittest.TestCase):
    def test_multiline_event_emitted_on_blank_line(self):
        framer = free_tier._SseFramer()
        self.assertIsNone(framer.feed(b"event: message_start"))
        self.assertIsNone(framer.feed(b"data: {\"type\":\"message_start\"}"))
        self.assertEqual(
            framer.feed(b""),
            b'event: message_start\ndata: {"type":"message_start"}\n\n',
        )

    def test_single_data_line_frame(self):
        framer = free_tier._SseFramer()
        self.assertEqual(framer.feed(b"data: hello"), None)
        self.assertEqual(framer.feed(b""), b"data: hello\n\n")

    def test_comments_and_unknown_lines_preserved(self):
        framer = free_tier._SseFramer()
        self.assertIsNone(framer.feed(b": keepalive"))
        self.assertIsNone(framer.feed(b"retry: 1000"))
        self.assertIsNone(framer.feed(b"data: x"))
        self.assertEqual(
            framer.feed(b""),
            b": keepalive\nretry: 1000\ndata: x\n\n",
        )

    def test_blank_line_without_buffered_lines_returns_none(self):
        framer = free_tier._SseFramer()
        self.assertIsNone(framer.feed(b""))


class StreamFirstFrameErrorTests(unittest.TestCase):
    class _Request:
        headers = {}

    class _Resp:
        status_code = 200

        def __init__(self, lines, headers=None):
            self._lines = [line.encode("utf-8") if isinstance(line, str) else line for line in lines]
            self.headers = headers or {}
            self.closed = False

        def iter_lines(self):
            yield from self._lines

        def close(self):
            self.closed = True

    class _Session:
        def __init__(self, resp):
            self._resp = resp

        def post(self, *args, **kwargs):
            return self._resp

        def close(self):
            pass

    def _forward(self, lines, consume=False, headers=None):
        import asyncio

        from unittest.mock import patch

        resp = self._Resp(lines, headers=headers)

        async def run():
            result = await free_tier.forward_upstream_request(
                "chat",
                "https://example.invalid/chat",
                {"model": "m", "stream": True},
                self._Request(),
                client_wants_stream=True,
            )
            if not consume:
                return result
            chunks = []
            async for chunk in result.body_iterator:
                chunks.append(chunk)
            return result, b"".join(chunks)

        with patch.object(free_tier, "get_discovered_models", return_value=[]), patch.object(
            free_tier, "get_default_model", return_value="m"
        ), patch.object(free_tier, "get_next_outbound_proxy", return_value=None), patch.object(
            free_tier, "create_upstream_session", return_value=self._Session(resp)
        ), patch.object(free_tier, "acquire_flow_lease", return_value=True), patch.object(
            free_tier, "release_flow_lease"
        ), patch.object(free_tier, "trigger_ip_rotation", return_value=False):
            return asyncio.run(run())

    def test_first_line_free_usage_limit_returns_429(self):
        result = self._forward(
            [sse({"error": {"type": "FreeUsageLimitError", "message": "quota"}})]
        )
        self.assertEqual(result.status_code, 429)

    def test_first_line_error_keeps_retry_after_header(self):
        result = self._forward(
            [sse({"error": {"type": "RateLimitError", "message": "slow down"}})],
            headers={"retry-after": "60"},
        )
        self.assertEqual(result.status_code, 429)
        self.assertEqual(result.headers["retry-after"], "60")

    def test_event_error_then_data_returns_429(self):
        result = self._forward(
            [
                "event: error",
                sse({"error": {"type": "RateLimitError", "message": "slow down"}}),
            ]
        )
        self.assertEqual(result.status_code, 429)

    def test_healthy_stream_passes_both_chunks(self):
        result, body = self._forward(
            [
                sse({"choices": [{"delta": {"content": "Hi"}}]}),
                sse({"choices": [{"delta": {"content": " there"}}]}),
            ],
            consume=True,
        )
        self.assertIsInstance(result, free_tier.StreamingResponse)
        self.assertEqual(result.status_code, 200)
        self.assertIn(b"Hi", body)
        self.assertIn(b" there", body)

    def test_raw_json_error_line_returns_429(self):
        result = self._forward(
            [json.dumps({"error": {"type": "FreeUsageLimitError", "message": "quota"}})]
        )
        self.assertEqual(result.status_code, 429)

    def test_leading_blank_lines_then_healthy_data_streams(self):
        result, body = self._forward(
            [b"", b"", b"", b"", sse({"choices": [{"delta": {"content": "Hi"}}]})],
            consume=True,
        )
        self.assertIsInstance(result, free_tier.StreamingResponse)
        self.assertEqual(result.status_code, 200)
        self.assertIn(b"Hi", body)

    def test_all_blank_eof_stream_returns_502(self):
        result = self._forward([b"", b""])
        self.assertEqual(result.status_code, 502)

    def test_four_leading_blanks_then_eof_returns_502(self):
        result = self._forward([b"", b"", b"", b""])
        self.assertEqual(result.status_code, 502)

    def test_four_leading_blanks_then_error_frame_returns_429(self):
        result = self._forward(
            [
                b"",
                b"",
                b"",
                b"",
                sse({"error": {"type": "FreeUsageLimitError", "message": "quota"}}),
            ]
        )
        self.assertEqual(result.status_code, 429)

    def test_healthy_content_mentioning_usage_limit_name_streams(self):
        result, body = self._forward(
            [sse({"choices": [{"delta": {"content": "FreeUsageLimitError"}}]})],
            consume=True,
        )
        self.assertIsInstance(result, free_tier.StreamingResponse)
        self.assertEqual(result.status_code, 200)
        self.assertIn(b"FreeUsageLimitError", body)

    def test_healthy_content_quoting_free_tier_message_streams(self):
        text = "OpenCode's free tier can only be used from within OpenCode"
        result, body = self._forward(
            [sse({"choices": [{"delta": {"content": text}}]})],
            consume=True,
        )
        self.assertIsInstance(result, free_tier.StreamingResponse)
        self.assertEqual(result.status_code, 200)
        self.assertIn(text.encode("utf-8"), body)

    def test_top_level_free_tier_error_envelope_returns_403(self):
        result = self._forward(
            [sse({"type": "FreeTierError", "message": "not from OpenCode"})]
        )
        self.assertEqual(result.status_code, 403)

    def test_string_error_with_free_tier_message_returns_403(self):
        result = self._forward(
            [sse({"error": free_tier.FREE_TIER_MESSAGE})]
        )
        self.assertEqual(result.status_code, 403)

    def test_unknown_error_envelope_returns_502(self):
        result = self._forward(
            [sse({"error": {"type": "invalid_request_error", "message": "bad"}})]
        )
        self.assertEqual(result.status_code, 502)

    def test_multiline_error_data_frame_returns_429(self):
        result = self._forward(
            [
                "event: error",
                'data: {"error":',
                'data: {"type":"FreeUsageLimitError",',
                'data: "message":"quota"}}',
            ]
        )
        self.assertEqual(result.status_code, 429)

    def test_completion_text_does_not_override_nested_error_classification(self):
        payload = {
            "error": {"type": "invalid_request_error", "message": "bad"},
            "choices": [{"delta": {"content": "FreeUsageLimitError"}}],
        }
        error = free_tier._first_frame_error(payload)
        self.assertIsNotNone(error)
        self.assertEqual(error.status_code, 502)

    def test_in_flight_lease_renewal_finishes_before_release(self):
        import asyncio
        import threading
        from unittest.mock import patch

        resp = self._Resp([sse({"choices": [{"delta": {"content": f"c{i}"}}]}) for i in range(5)])

        class _AdvancingTime:
            value = 0.0

            def time(self):
                self.value += 100.0
                return self.value

        started = threading.Event()
        resume = threading.Event()
        events = []
        acquire_calls = []

        def fake_acquire(lease_id, ttl):
            acquire_calls.append(lease_id)
            if len(acquire_calls) == 1:
                return True
            started.set()
            resume.wait(5)
            events.append("acquire_done")
            return True

        def fake_release(lease_id):
            events.append("release")

        async def run():
            with (
                patch.object(free_tier, "get_discovered_models", return_value=[]),
                patch.object(free_tier, "get_default_model", return_value="m"),
                patch.object(free_tier, "get_next_outbound_proxy", return_value=None),
                patch.object(free_tier, "create_upstream_session", return_value=self._Session(resp)),
                patch.object(free_tier, "acquire_flow_lease", side_effect=fake_acquire),
                patch.object(free_tier, "release_flow_lease", side_effect=fake_release),
                patch.object(free_tier, "trigger_ip_rotation", return_value=False),
                patch.object(free_tier, "time", _AdvancingTime()),
            ):
                result = await free_tier.forward_upstream_request(
                    "chat",
                    "https://example.invalid/chat",
                    {"model": "m", "stream": True},
                    self._Request(),
                    client_wants_stream=True,
                )

                async def consume():
                    async for _ in result.body_iterator:
                        pass

                task = asyncio.create_task(consume())
                for _ in range(500):
                    if started.is_set():
                        break
                    await asyncio.sleep(0.01)
                self.assertTrue(started.is_set())
                self.assertEqual(events, [])

                task.cancel()
                await asyncio.sleep(0.05)
                self.assertEqual(events, [])
                resume.set()
                with self.assertRaises(asyncio.CancelledError):
                    await task
                self.assertEqual(events, ["acquire_done", "release"])

        asyncio.run(run())


class AnthropicHeadersTests(unittest.TestCase):
    class Request:
        def __init__(self, headers):
            self.headers = headers

    def build(self, headers):
        request = self.Request(headers)
        return free_tier.build_upstream_headers(request, "anthropic_messages")

    def test_public_api_key_and_default_version(self):
        headers = self.build({"x-api-key": "client-secret"})
        self.assertEqual(headers["x-api-key"], "public")
        self.assertEqual(headers["anthropic-version"], "2023-06-01")

    def test_forwards_allowlisted_anthropic_headers(self):
        headers = self.build(
            {
                "Anthropic-Version": "2024-01-01",
                "anthropic-beta": "prompt-caching-2024-07-31",
            }
        )
        self.assertEqual(headers["anthropic-version"], "2024-01-01")
        self.assertEqual(headers["anthropic-beta"], "prompt-caching-2024-07-31")

    def test_drops_arbitrary_anthropic_header(self):
        headers = self.build({"anthropic-foo": "bar"})
        self.assertNotIn("anthropic-foo", headers)

    def test_rejects_header_values_with_cr_or_lf(self):
        for bad in ("ok\rInjected: 1", "ok\nInjected: 1"):
            headers = self.build(
                {"anthropic-beta": bad, "anthropic-version": bad}
            )
            self.assertNotIn("anthropic-beta", headers)
            self.assertEqual(headers["anthropic-version"], "2023-06-01")


if __name__ == "__main__":
    unittest.main()
