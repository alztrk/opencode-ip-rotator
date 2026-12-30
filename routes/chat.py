import json
import logging
from fastapi import APIRouter, HTTPException, Request

from core.config import (
    ANTHROPIC_MESSAGES_URL,
    CHAT_COMPLETIONS_URL,
    RESPONSES_URL,
)
from services.upstream import (
    apply_free_request_shape,
    collect_anthropic_message,
    collect_chat_completion,
    collect_responses_api,
    forward_upstream_request,
)

log = logging.getLogger("routes.chat")
router = APIRouter()

MAX_BODY_BYTES = 2_000_000


async def _read_payload(raw_request: Request):
    content_length = raw_request.headers.get("content-length")
    if content_length is not None:
        try:
            if int(content_length) > MAX_BODY_BYTES:
                raise HTTPException(status_code=413, detail="Request body too large")
        except ValueError as exc:
            raise HTTPException(
                status_code=400, detail="Invalid Content-Length header"
            ) from exc
    body = bytearray()
    async for chunk in raw_request.stream():
        body.extend(chunk)
        if len(body) > MAX_BODY_BYTES:
            raise HTTPException(status_code=413, detail="Request body too large")
    try:
        payload = json.loads(bytes(body))
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise HTTPException(
            status_code=400, detail="Request body must contain valid JSON"
        ) from exc
    if not isinstance(payload, dict):
        raise HTTPException(status_code=400, detail="Request body must be a JSON object")
    return payload


@router.post("/v1/chat/completions")
async def chat_completions(raw_request: Request):
    payload = await _read_payload(raw_request)
    client_wants_stream = bool(payload.get("stream", False))
    payload = apply_free_request_shape(payload, "chat")
    return await forward_upstream_request(
        endpoint="chat_completions",
        target_url=CHAT_COMPLETIONS_URL,
        payload=payload,
        raw_request=raw_request,
        collector_func=collect_chat_completion,
        client_wants_stream=client_wants_stream,
    )


@router.post("/v1/messages")
async def messages(raw_request: Request):
    payload = await _read_payload(raw_request)
    client_wants_stream = bool(payload.get("stream", False))
    payload = apply_free_request_shape(payload, "messages")
    return await forward_upstream_request(
        endpoint="anthropic_messages",
        target_url=ANTHROPIC_MESSAGES_URL,
        payload=payload,
        raw_request=raw_request,
        collector_func=collect_anthropic_message,
        client_wants_stream=client_wants_stream,
    )


@router.post("/v1/responses")
async def responses(raw_request: Request):
    payload = await _read_payload(raw_request)
    client_wants_stream = bool(payload.get("stream", False))
    payload = apply_free_request_shape(payload, "responses")
    return await forward_upstream_request(
        endpoint="responses",
        target_url=RESPONSES_URL,
        payload=payload,
        raw_request=raw_request,
        collector_func=collect_responses_api,
        client_wants_stream=client_wants_stream,
    )
