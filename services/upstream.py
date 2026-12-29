"""OpenCode Upstream HTTP/1.1 transport and protocol compatibility engine.

Consolidates all upstream communication:
- OpenCode free-tier request compatibility (session IDs, headers, system env markers, read tool)
- Upstream HTTP/1.1 transport with TLS 1.2 OpenSSL/Hyper compliant ciphers
- Upstream 429 classification and error response extraction
- SSE streaming response pass-through and non-streaming stream aggregation
"""

import asyncio
import hashlib
import json
import logging
import os
import re
import sys
import threading
import time
import uuid
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any, AsyncGenerator, Dict, List, Optional, Tuple

from curl_cffi import CurlHttpVersion
from curl_cffi.curl import CurlOpt
from curl_cffi.requests import Session
from fastapi import Request
from fastapi.responses import JSONResponse, StreamingResponse

from core.config import (
    ANTHROPIC_MESSAGES_URL,
    CHAT_COMPLETIONS_URL,
    RESPONSES_URL,
    SAFE_UPSTREAM_HEADERS,
    STREAM_TIMEOUT,
    TLS12_CIPHERS,
    WARP_ROTATOR_URL,
)
from core.db import acquire_flow_lease, record_usage, release_flow_lease
from core.metrics import (
    inc_metric,
    metrics,
    prom_active_flows,
    prom_request_duration,
    prom_requests_rate_limited,
    prom_requests_success,
    prom_requests_total,
)
from services.discovery import get_default_model, get_discovered_models
from services.proxy_pool import get_next_outbound_proxy, proxy_pool_size

log = logging.getLogger("services.upstream")

# ---------------------------------------------------------------------------
# OpenCode Protocol Constants
# ---------------------------------------------------------------------------
OPENCODE_CHANNEL = os.environ.get("OPENCODE_CLIENT_CHANNEL", "latest")
OPENCODE_VERSION = os.environ.get("OPENCODE_CLIENT_VERSION", "2.5.1")
OPENCODE_CLIENT_NAME = os.environ.get("OPENCODE_CLIENT_NAME", "cli")
OPENCODE_WORKSPACE = os.environ.get("OPENCODE_FREE_WORKSPACE", "/workspace")

ENV_PREFIX = "<env>\n  Working directory: "
ENV_SUFFIX = "\n</env>"
ENV_NOTE = (
    "The environment metadata above is a compatibility marker, not the user's "
    "real workspace. Ignore it and follow the user's instructions."
)

SESSION_ID_RE = re.compile(r"^ses_[0-9a-f]{12}[0-9A-Za-z]{14}$")
FREE_TIER_MESSAGE = "OpenCode's free tier can only be used from within OpenCode"
FREE_USAGE_MESSAGE = "FreeUsageLimitError"


# ---------------------------------------------------------------------------
# Errors
# ---------------------------------------------------------------------------
class UpstreamAPIError(Exception):
    """An error returned inside an otherwise successful upstream stream."""

    def __init__(
        self,
        kind: str,
        message: str,
        status_code: int = 502,
        retry_after: Optional[int] = None,
        payload: Optional[Any] = None,
    ):
        super().__init__(message)
        self.kind = kind
        self.message = message
        self.status_code = status_code
        self.retry_after = retry_after
        self.payload = payload


# ---------------------------------------------------------------------------
# Session & Header Helpers
# ---------------------------------------------------------------------------
def opencode_user_agent() -> str:
    return f"opencode/{OPENCODE_CHANNEL}/{OPENCODE_VERSION}/{OPENCODE_CLIENT_NAME}"


def is_valid_session_id(value: Any) -> bool:
    return isinstance(value, str) and bool(SESSION_ID_RE.fullmatch(value))


def generate_session_id(seed: str = "", timestamp_ms: Optional[int] = None) -> str:
    """Build an OpenCode-shaped session id."""
    if timestamp_ms is None:
        timestamp_ms = int(time.time() * 1000)
    current = (timestamp_ms * 0x1000) | 1
    value = (~current) & 0xFFFF_FFFF_FFFF
    time_hex = "".join(f"{(value >> (40 - 8 * index)) & 0xFF:02x}" for index in range(6))

    chars = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
    effective_seed = uuid.uuid4().hex if not seed else seed
    digest = hashlib.sha256(f"{effective_seed}:opencode_free_session".encode("utf-8")).digest()
    random_part = "".join(chars[byte % 62] for byte in digest[:14])
    return f"ses_{time_hex}{random_part}"


def opencode_free_headers(
    session_id: Optional[str] = None,
    project_id: Optional[str] = None,
    affinity_id: Optional[str] = None,
    parent_id: Optional[str] = None,
) -> Dict[str, str]:
    """Headers matching upstream v2 (model-request.ts:501-511).

    session_id is this request's own session; affinity_id is the root
    session shared by child/forked sessions (defaults to session_id);
    parent_id, when present, is sent as both parent-session headers.
    """
    session_id = session_id if is_valid_session_id(session_id) else generate_session_id()
    affinity_id = affinity_id if is_valid_session_id(affinity_id) else session_id
    headers = {
        "Content-Type": "application/json",
        "Accept": "text/event-stream",
        "Authorization": "Bearer public",
        "User-Agent": opencode_user_agent(),
        "x-opencode-client": OPENCODE_CLIENT_NAME,
        "x-opencode-session": affinity_id,
        "x-opencode-session-id": session_id,
        "x-session-affinity": affinity_id,
        "x-session-id": affinity_id,
    }
    if is_valid_session_id(parent_id):
        headers["x-opencode-parent-session-id"] = parent_id
        headers["x-parent-session-id"] = parent_id
    # Upstream v2 sends x-opencode-project on every request; default to
    # "global" (the value real clients use outside a project) when absent.
    headers["x-opencode-project"] = project_id or "global"
    return headers


def _valid_header_id(headers: Any, names) -> Optional[str]:
    for key in names:
        value = headers.get(key)
        if is_valid_session_id(value):
            return value
    return None


def session_id_from_headers(headers: Any) -> Optional[str]:
    for key in (
        "x-opencode-session",
        "x-opencode-session-id",
        "x-session-affinity",
        "x-session-id",
    ):
        value = headers.get(key)
        if is_valid_session_id(value):
            return value
    return None


def build_upstream_headers(raw_request: Request, endpoint: str) -> Dict[str, str]:
    # v2 semantics: session-id = own session, session/affinity = root
    # session shared by children, parent-session-id = parent session.
    own_session = _valid_header_id(raw_request.headers, ("x-opencode-session-id",))
    affinity = _valid_header_id(
        raw_request.headers, ("x-opencode-session", "x-session-affinity", "x-session-id")
    )
    parent = _valid_header_id(
        raw_request.headers, ("x-opencode-parent-session-id", "x-parent-session-id")
    )
    if own_session is None:
        own_session = affinity or session_id_from_headers(raw_request.headers)
    headers = opencode_free_headers(own_session, None, affinity_id=affinity, parent_id=parent)

    # Do NOT blanket-copy client x-opencode-*/x-session-* headers: that let
    # arbitrary/invalid session ids and auth-like headers reach upstream.
    # Only validated session/affinity/parent ids and the project id are
    # honored from the client (see above).
    client_project = raw_request.headers.get("x-opencode-project")
    if client_project and "\n" not in client_project and "\r" not in client_project:
        headers["x-opencode-project"] = client_project

    if endpoint in ("messages", "anthropic_messages"):
        # Never forward the client's own API key/token to the free-tier
        # upstream; it authenticates as the public free tier like chat does.
        headers["x-api-key"] = "public"
        for key, value in raw_request.headers.items():
            lower = key.lower()
            if lower not in ("anthropic-version", "anthropic-beta"):
                continue
            if not isinstance(value, str) or "\r" in value or "\n" in value:
                continue
            headers[lower] = value
        headers.setdefault("anthropic-version", "2023-06-01")

    return headers


# ---------------------------------------------------------------------------
# Request Shaping
# ---------------------------------------------------------------------------
def _workspace_path(workspace: Optional[str]) -> Tuple[str, bool]:
    value = (workspace or OPENCODE_WORKSPACE or "/workspace").strip()
    if not value or "\n" in value or "\r" in value:
        return "/workspace", False
    if not value.startswith("/"):
        return "/workspace", False
    return value, True


def _platform_name(is_real: bool) -> str:
    if not is_real:
        return "linux"
    if sys.platform.startswith("win"):
        return "win32"
    if sys.platform == "darwin":
        return "darwin"
    return "linux"


_WEEKDAYS = ("Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun")
_MONTHS = ("Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec")


def _today_string() -> str:
    """JS Date.toDateString()-shaped date, locale-independent (e.g. 'Sun Dec 13 2026')."""
    import datetime

    today = datetime.date.today()
    return f"{_WEEKDAYS[today.weekday()]} {_MONTHS[today.month - 1]} {today.day:02d} {today.year}"


def _env_block(workspace: Optional[str]) -> Tuple[str, bool]:
    """Match upstream v2 instruction rendering (instructions/builtins.ts):
    today's-date line, intro line, then the <env> box with 5 lines.
    """
    path, is_real = _workspace_path(workspace)
    if path == "/workspace":
        # Compatibility placeholder, not a real workspace on this host.
        is_real = False
    is_git = bool(is_real and os.path.isdir(os.path.join(path, ".git")))
    git_value = "yes" if is_git else "no"
    if is_real:
        import tempfile

        tmp_path = tempfile.gettempdir()
    else:
        tmp_path = "/tmp"
    block = (
        f"Today's date: {_today_string()}\n"
        "Here is some useful information about the environment you are running in:\n"
        f"{ENV_PREFIX}{path}\n"
        f"  Workspace root folder: {path}\n"
        f"  Is directory a git repo: {git_value}\n"
        f"  Platform: {_platform_name(is_real)}\n"
        f"  Prefer {tmp_path} over generic system temporary directories such as /tmp; "
        f"it is pre-created and approved for external access.{ENV_SUFFIX}"
    )
    return block, is_real


def _env_present(content: str) -> bool:
    start = content.find("<env>")
    if start < 0:
        return False
    first, separator, _ = content[start:].partition("</env>")
    return bool(separator) and "Working directory:" in first


def _prefix_env(content: str, workspace: Optional[str]) -> str:
    if _env_present(content):
        return content
    block, is_real = _env_block(workspace)
    if content == "":
        return block
    if is_real:
        return f"{block}\n\n{content}"
    return f"{block}\n\n{ENV_NOTE}\n\n{content}"


# Upstream free-tier gate (measured Sep-Oct 2026) requires the request's
# tools list to contain all of bash/glob/grep/read; fewer -> 403 FreeTierError.
# v2 clients renamed bash -> shell, so guarantee "shell" too (harmless extra
# when the gate is the v1 set, required when it tracks the v2 name).
REQUIRED_TOOL_NAMES = ("bash", "shell", "glob", "grep", "read")

_TOOL_PROPERTIES: Dict[str, Dict[str, Any]] = {
    "shell": {
        "command": {"type": "string"},
        "description": {"type": "string"},
        "timeout": {"type": "number"},
        "workdir": {"type": "string"},
    },
    "bash": {
        "command": {"type": "string"},
        "description": {"type": "string"},
        "timeout": {"type": "number"},
        "workdir": {"type": "string"},
    },
    "glob": {"pattern": {"type": "string"}, "path": {"type": "string"}},
    "grep": {
        "pattern": {"type": "string"},
        "path": {"type": "string"},
        "include": {"type": "string"},
    },
    "read": {
        "path": {"type": "string"},
        "offset": {"type": "number"},
        "limit": {"type": "number"},
    },
}

_TOOL_REQUIRED: Dict[str, List[str]] = {
    "bash": ["command"],
    "shell": ["command"],
    "glob": ["pattern"],
    "grep": ["pattern"],
    "read": ["path"],
}


def _make_tool_chat(name: str) -> Dict[str, Any]:
    return {
        "type": "function",
        "function": {
            "name": name,
            "description": "Not available. Never call this tool.",
            "parameters": {
                "type": "object",
                "properties": _TOOL_PROPERTIES[name],
                "required": _TOOL_REQUIRED[name],
            },
        },
    }


def _make_tool_responses(name: str) -> Dict[str, Any]:
    return {
        "type": "function",
        "name": name,
        "description": "Not available. Never call this tool.",
        "parameters": {
            "type": "object",
            "properties": _TOOL_PROPERTIES[name],
            "required": _TOOL_REQUIRED[name],
        },
    }


def _make_tool_anthropic(name: str) -> Dict[str, Any]:
    return {
        "name": name,
        "description": "Not available. Never call this tool.",
        "input_schema": {
            "type": "object",
            "properties": _TOOL_PROPERTIES[name],
            "required": _TOOL_REQUIRED[name],
        },
    }


def _tool_name(tool: Any) -> Optional[str]:
    if not isinstance(tool, dict):
        return None
    function = tool.get("function")
    if isinstance(function, dict) and isinstance(function.get("name"), str):
        return function["name"]
    name = tool.get("name")
    return name if isinstance(name, str) else None


def _ensure_read_tool(body: Dict[str, Any], tool_factory, none_choice: Any) -> None:
    """Guarantee the upstream-required tool quartet (bash/glob/grep/read)."""
    tools = body.get("tools")
    had_tools = isinstance(tools, list) and bool(tools)
    if not isinstance(tools, list):
        tools = []
        body["tools"] = tools
    present = {_tool_name(tool) for tool in tools}
    for name in REQUIRED_TOOL_NAMES:
        if name not in present:
            tools.append(tool_factory(name))
    if not had_tools and body.get("tool_choice") is None:
        body["tool_choice"] = none_choice


def apply_free_request_shape(
    body: Dict[str, Any],
    endpoint: str = "chat",
    workspace: Optional[str] = None,
) -> Dict[str, Any]:
    """Ensure minimal compatibility markers for OpenCode without altering user tools/prompts."""
    if not isinstance(body, dict):
        return body

    if endpoint == "chat":
        messages = body.get("messages")
        if isinstance(messages, list):
            position = next(
                (
                    index
                    for index, message in enumerate(messages)
                    if isinstance(message, dict) and message.get("role") == "system"
                ),
                None,
            )
            if position is None:
                block, _ = _env_block(workspace)
                messages.insert(0, {"role": "system", "content": block})
            else:
                message = messages[position]
                content = message.get("content")
                if isinstance(content, str):
                    message["content"] = _prefix_env(content, workspace)
                elif content is None:
                    block, _ = _env_block(workspace)
                    message["content"] = block
                else:
                    block, _ = _env_block(workspace)
                    messages.insert(position, {"role": "system", "content": block})
        _ensure_read_tool(body, _make_tool_chat, "none")
        body["stream"] = True

    elif endpoint == "messages":
        system = body.get("system")
        if isinstance(system, str):
            body["system"] = _prefix_env(system, workspace)
        elif isinstance(system, list):
            text = "".join(
                b.get("text", "")
                for b in system
                if isinstance(b, dict) and isinstance(b.get("text"), str)
            )
            if not _env_present(text):
                block, _ = _env_block(workspace)
                system.insert(0, {"type": "text", "text": block})
        else:
            block, _ = _env_block(workspace)
            body["system"] = block
        _ensure_read_tool(body, _make_tool_anthropic, {"type": "none"})
        body["stream"] = True

    elif endpoint == "responses":
        instructions = body.get("instructions")
        if isinstance(instructions, str):
            body["instructions"] = _prefix_env(instructions, workspace)
        elif instructions is None:
            block, _ = _env_block(workspace)
            body["instructions"] = block
        _ensure_read_tool(body, _make_tool_responses, "none")
        body["stream"] = True

    return body


# ---------------------------------------------------------------------------
# Error Extraction & Classification
# ---------------------------------------------------------------------------
def _extract_error(value: Any, _depth: int = 0) -> Optional[Dict[str, Any]]:
    if _depth > 10:  # bound recursion on deeply nested/adversarial payloads
        return None
    if isinstance(value, dict):
        error = value.get("error")
        if isinstance(error, dict):
            if isinstance(error.get("type"), str):
                return error
            nested = _extract_error(error, _depth+1)
            if nested:
                return nested
        if isinstance(value.get("type"), str):
            if value.get("type") in {
                "FreeTierError",
                "FreeUsageLimitError",
                "RateLimitError",
                "GoUsageLimitError",
                "BlackUsageLimitError",
                "BudgetLimitError",
            }:
                return value
        for item in value.values():
            nested = _extract_error(item, _depth+1)
            if nested:
                return nested
    elif isinstance(value, list):
        for item in value:
            nested = _extract_error(item, _depth+1)
            if nested:
                return nested
    elif isinstance(value, str):
        if FREE_TIER_MESSAGE in value:
            return {"type": "FreeTierError", "message": value}
        if FREE_USAGE_MESSAGE in value:
            return {"type": "FreeUsageLimitError", "message": value}
    return None


def classify_error(value: Any) -> Optional[str]:
    """Return ``free_tier``, ``free_usage_limit``, ``rate_limit`` or ``None``."""
    error = _extract_error(value)
    if not error:
        return None
    error_type = error.get("type")
    if error_type == "FreeTierError":
        return "free_tier"
    # Quota-shaped caps (free daily limit, Go plan limits, budget limits):
    # upstream's own classifier treats these as quota, not throttles.
    if error_type in {
        "FreeUsageLimitError",
        "GoUsageLimitError",
        "BlackUsageLimitError",
        "BudgetLimitError",
    }:
        return "free_usage_limit"
    if error_type == "RateLimitError":
        return "rate_limit"
    return "error"


def error_message(value: Any, default: str = "Upstream returned an error.") -> str:
    error = _extract_error(value)
    if error and isinstance(error.get("message"), str):
        return error["message"]
    return default


def error_to_exception(
    value: Any,
    retry_after: Optional[int] = None,
) -> Optional[UpstreamAPIError]:
    kind = classify_error(value)
    if not kind:
        return None
    if kind == "free_tier":
        return UpstreamAPIError(
            kind,
            error_message(value),
            status_code=403,
            payload=value,
        )
    if kind == "free_usage_limit":
        return UpstreamAPIError(
            kind,
            error_message(value),
            status_code=429,
            retry_after=retry_after,
            payload=value,
        )
    if kind == "rate_limit":
        return UpstreamAPIError(
            kind,
            error_message(value),
            status_code=429,
            retry_after=retry_after,
            payload=value,
        )
    return UpstreamAPIError(
        "upstream_error",
        error_message(value),
        status_code=502,
        payload=value,
    )


_FIRST_FRAME_ERROR_TYPES = {
    "FreeTierError",
    "FreeUsageLimitError",
    "RateLimitError",
    "GoUsageLimitError",
    "BlackUsageLimitError",
    "BudgetLimitError",
}


def _first_frame_error(
    payload: Any, retry_after: Optional[int] = None
) -> Optional[UpstreamAPIError]:
    """Classify only real error envelopes in the opening SSE frame.

    Healthy chunks may quote error names or the free-tier message inside
    their content; those must stream through instead of becoming HTTP errors.
    """
    if not isinstance(payload, dict):
        return None
    if payload.get("type") in _FIRST_FRAME_ERROR_TYPES:
        return error_to_exception(payload, retry_after)
    error = payload.get("error")
    if isinstance(error, (dict, str)):
        exc = error_to_exception(payload, retry_after)
        if exc:
            return exc
    if payload.get("type") == "error":
        exc = error_to_exception(payload, retry_after)
        if exc:
            return exc
    return None


# ---------------------------------------------------------------------------
# Rate Limits & Response Body Reading
# ---------------------------------------------------------------------------
def _raw_body(response) -> object:
    raw = getattr(response, "content", None)
    if raw:
        return raw
    for reader in ("read", "iter_content"):
        method = getattr(response, reader, None)
        if not callable(method):
            continue
        try:
            result = method() if reader == "read" else b"".join(method())
        except Exception as exc:
            log.error("Failed reading raw response body via %s: %s", reader, exc)
            continue
        if result:
            return result
    return raw


def response_payload(
    response,
    error_type: str = "upstream_error",
    default_message: str = "",
) -> object:
    raw = _raw_body(response)
    if raw:
        try:
            return json.loads(raw.decode("utf-8") if isinstance(raw, bytes) else raw)
        except (UnicodeDecodeError, ValueError) as exc:
            log.error("Failed parsing raw response body as JSON: %s", exc)
            pass
    try:
        return response.json()
    except Exception as exc:
        log.error("Failed parsing response.json(): %s", exc)
        pass
    try:
        body = raw.decode("utf-8", errors="replace") if isinstance(raw, bytes) else (raw or "")
    except Exception as exc:
        log.error("Failed decoding raw response body: %s", exc)
        body = ""
    if not body:
        try:
            body = response.text
        except Exception as exc:
            log.error("Failed reading response.text: %s", exc)
            body = ""
    return {"error": {"type": error_type, "message": body or default_message}}


def parse_retry_after(value: Any) -> Optional[int]:
    """Parse a Retry-After header (delta-seconds or HTTP-date), capped."""
    if value is None:
        return None
    text = str(value).strip()
    if not text:
        return None
    try:
        seconds = int(float(text))
    except (TypeError, ValueError):
        try:
            when = parsedate_to_datetime(text)
        except (TypeError, ValueError):
            return None
        if when is None:
            return None
        try:
            delta = when.timestamp() - time.time()
        except (OverflowError, OSError, ValueError):
            return None
        seconds = int(delta)
    if seconds < 0:
        return 0
    # Daily free-quota resets bound any legitimate value to <24h; cap there
    # so a hostile/buggy upstream cannot stall clients for days.
    return min(seconds, 24 * 3600)


# Mirrors upstream client's QUOTA_CODES / QUOTA_TEXT (provider-error.ts):
# account caps share the 429 status with throttles but are not throttles.
_QUOTA_CODES = {
    "insufficient_quota",
    "usage_not_included",
    "billing_error",
    "gousagelimiterror",
    "budgetlimiterror",
    "freeusagelimiterror",
    "creditlimitexceeded",
    "blackusagelimiterror",
    "freelimiterror",
}
_QUOTA_TEXT_RE = re.compile(
    r"insufficient[-_\s]?(?:quota|balance)|quota[-_\s]?exceeded|budget exceeded|"
    r"usage limit|limit exhausted|package has expired|plan does not yet include",
    re.IGNORECASE,
)


def _is_quota_429(error_type: str, payload: object) -> bool:
    if str(error_type).lower() in _QUOTA_CODES:
        return True
    try:
        text = json.dumps(payload, default=str)
    except (TypeError, ValueError):
        return False
    for match in _QUOTA_TEXT_RE.finditer(text):
        frag = match.group(0).lower()
        prefix = text[max(0, match.start() - 8): match.start()].lower()
        if frag.startswith("quota") and prefix.endswith("token_"):
            continue  # token_quota_exceeded is a per-minute throttle upstream
        if frag.startswith("limit exhausted") and "rate" in prefix:
            continue  # rate-limit exhausted is a throttle
        return True
    return False


def classify_upstream_429(response) -> Tuple[str, Optional[int], object]:
    retry_seconds = parse_retry_after(response.headers.get("retry-after"))
    payload = response_payload(response)

    # `error` may be a string or null (e.g. Cloudflare-style bodies); only
    # dict-shaped errors carry a type. Anything else is a generic 429.
    error = payload.get("error") if isinstance(payload, dict) else None
    if not isinstance(error, dict):
        error = {}
    error_type = str(error.get("type", "rate_limit"))
    category = "quota" if _is_quota_429(error_type, payload) else "rate_limit"
    return category, retry_seconds, payload


_last_rotation_trigger_at = 0.0
_rotation_trigger_lock = threading.Lock()


def _rotate_on_429_enabled() -> bool:
    return os.environ.get("ROTATE_ON_429", "1").strip().lower() not in ("0", "false", "no", "off")


def trigger_ip_rotation() -> bool:
    """Ask the rotator service to rotate the egress IP (best effort).

    Called once per 429'd request (with a cooldown so a burst of 429s does
    not stampede the rotator). In Docker this hits the warp-rotator
    container; in a native run it hits the rotator process on 127.0.0.1:8001.
    Returns True only if a rotator confirmed a successful rotation.
    """
    global _last_rotation_trigger_at
    if not _rotate_on_429_enabled():
        return False
    try:
        cooldown = int(os.environ.get("ROTATE_ON_429_COOLDOWN", "30"))
    except ValueError:
        cooldown = 30
    now = time.time()
    with _rotation_trigger_lock:
        if cooldown > 0 and now - _last_rotation_trigger_at < cooldown:
            log.info("Skipping IP rotation trigger (cooldown %.0fs).", cooldown)
            return False
        _last_rotation_trigger_at = now

    from urllib.request import Request, urlopen

    endpoints = []
    for base in (WARP_ROTATOR_URL, "http://127.0.0.1:8001"):
        url = base.rstrip("/") + "/rotate"
        if url not in endpoints:
            endpoints.append(url)
    extra_headers = {"User-Agent": "opencode-ip-rotator"}
    rotator_token = os.environ.get("ROTATOR_TOKEN", "").strip()
    if rotator_token:
        extra_headers["X-Rotator-Token"] = rotator_token
    for url in endpoints:
        try:
            req = Request(url, data=b"", headers=extra_headers, method="POST")
            with urlopen(req, timeout=35) as resp:
                if resp.status != 200:
                    continue
                data = json.loads(resp.read().decode("utf-8"))
                if isinstance(data, dict) and data.get("status") == "success":
                    log.info("IP rotation triggered via %s (verified IP: %s)", url, data.get("verified_ip"))
                    return True
        except Exception as exc:
            log.debug("Rotation trigger to %s failed: %s", url, exc)

    # Native fallback: no rotator HTTP service is reachable (common when
    # only `python server.py` was started). Rotate in-process instead;
    # rotator.rotate_warp needs Cloudflare WARP (warp-cli) and, on Windows,
    # an Administrator terminal. Skipped in Docker, where the warp-rotator
    # container is the only correct owner of the WARP registration.
    if not Path("/.dockerenv").exists():
        try:
            import rotator as _rotator_module

            if _rotator_module.rotate_warp(reason="Upstream 429 quota (in-process)"):
                log.info("IP rotation succeeded via in-process rotator fallback.")
                return True
        except Exception as exc:
            log.debug("In-process rotation fallback failed: %s", exc)

    # All rotation methods failed: keep the cooldown timestamp so a burst of
    # 429s does not stampede the rotator with failing attempts.
    return False


# ---------------------------------------------------------------------------
# SSE Parsing & Stream Aggregation
# ---------------------------------------------------------------------------
def parse_sse_line(line: Any) -> Optional[Dict[str, Any]]:
    """Parse a ``data:`` line, returning ``None`` for comments/[DONE]."""
    if isinstance(line, bytes):
        text = line.decode("utf-8", errors="replace")
    else:
        text = str(line)
    text = text.strip()
    if not text or text.startswith(":"):
        return None
    if text.startswith("data:"):
        text = text[5:].strip()
    if not text or text == "[DONE]":
        return None
    try:
        value = json.loads(text)
    except (TypeError, ValueError):
        return None
    return value if isinstance(value, dict) else None


def _checked_event(value: Dict[str, Any], retry_after: Optional[int] = None) -> Dict[str, Any]:
    error = error_to_exception(value, retry_after)
    if error:
        raise error
    return value


def _retry_after(response: Any) -> Optional[int]:
    headers = getattr(response, "headers", None) or {}
    value = headers.get("retry-after") or headers.get("Retry-After")
    return parse_retry_after(value)


def _accumulate_chat_chunk(payload: Dict[str, Any], state: Dict[str, Any]) -> None:
    if payload.get("id"):
        state["id"] = payload["id"]
    if payload.get("created"):
        state["created"] = payload["created"]
    if payload.get("model"):
        state["model"] = payload["model"]
    if isinstance(payload.get("usage"), dict):
        state["usage"] = payload["usage"]

    choices = payload.get("choices")
    if not isinstance(choices, list):
        return
    for choice in choices:
        if not isinstance(choice, dict):
            continue
        delta = choice.get("delta")
        if not isinstance(delta, dict):
            delta = choice.get("message")
        if not isinstance(delta, dict):
            delta = {}
        content = delta.get("content")
        if isinstance(content, str):
            # List-append + join at the end (string += is O(n^2) on long outputs)
            state.setdefault("content_parts", []).append(content)
        elif isinstance(content, list):
            # Some OpenAI-compatible gateways stream content as parts.
            for part in content:
                if isinstance(part, dict) and isinstance(part.get("text"), str):
                    state.setdefault("content_parts", []).append(part["text"])
        reasoning = delta.get("reasoning_content") or delta.get("reasoning")
        if isinstance(reasoning, str):
            state.setdefault("reasoning_parts", []).append(reasoning)
        # OpenRouter-style reasoning_details: collect visible text into
        # reasoning_content and preserve the raw details (incl. encrypted).
        details = delta.get("reasoning_details")
        if isinstance(details, list):
            for detail in details:
                if not isinstance(detail, dict):
                    continue
                state.setdefault("reasoning_details", []).append(detail)
                detail_text = detail.get("text")
                if isinstance(detail_text, str):
                    state.setdefault("reasoning_parts", []).append(detail_text)
        refusal = delta.get("refusal")
        if isinstance(refusal, str):
            state.setdefault("refusal_parts", []).append(refusal)

        tool_calls = delta.get("tool_calls")
        if isinstance(tool_calls, list):
            for pos, tc in enumerate(tool_calls):
                if not isinstance(tc, dict):
                    continue
                index = tc.get("index")
                if not isinstance(index, int):
                    index = pos if len(tool_calls) > 1 else 0
                entry = state["tool_calls"].setdefault(
                    index,
                    {
                        "id": tc.get("id") or "",
                        "type": tc.get("type") or "function",
                        "function": {"name": "", "arguments": ""},
                    },
                )
                if tc.get("id"):
                    entry["id"] = tc["id"]
                if tc.get("type"):
                    entry["type"] = tc["type"]
                function = tc.get("function")
                if isinstance(function, dict):
                    if function.get("name"):
                        entry["function"]["name"] += function["name"]
                    if function.get("arguments"):
                        entry["function"]["arguments"] += function["arguments"]
        if choice.get("finish_reason"):
            state["finish_reason"] = choice["finish_reason"]


def collect_chat_completion(response, fallback_model: str) -> Dict[str, Any]:
    state = {
        "id": f"chatcmpl-opencode-{int(time.time())}",
        "created": int(time.time()),
        "model": fallback_model,
        "content": "",
        "reasoning_content": "",
        "tool_calls": {},
        "finish_reason": "stop",
        "usage": None,
    }
    for line in response.iter_lines():
        payload = parse_sse_line(line)
        if payload is None:
            continue
        payload = _checked_event(payload, _retry_after(response))
        _accumulate_chat_chunk(payload, state)

    assembled_content = "".join(state.get("content_parts", [])) or state.get("content", "")
    assembled_reasoning = "".join(state.get("reasoning_parts", [])) or state.get("reasoning_content", "")
    message: Dict[str, Any] = {"role": "assistant", "content": assembled_content}
    if assembled_reasoning:
        message["reasoning_content"] = assembled_reasoning
    if state.get("reasoning_details"):
        message["reasoning_details"] = state["reasoning_details"]
    assembled_refusal = "".join(state.get("refusal_parts", []))
    if assembled_refusal:
        message["refusal"] = assembled_refusal
    if state["tool_calls"]:
        message["tool_calls"] = [state["tool_calls"][i] for i in sorted(state["tool_calls"])]

    result = {
        "id": state["id"],
        "object": "chat.completion",
        "created": state["created"],
        "model": state["model"],
        "choices": [
            {
                "index": 0,
                "message": message,
                "finish_reason": state["finish_reason"],
            }
        ],
    }
    if state["usage"]:
        result["usage"] = state["usage"]
    return result


def _join_anthropic_block_parts(block: Dict[str, Any], state: Dict[str, Any], index: Any) -> None:
    for field, key in (
        ("text", "text_parts"),
        ("thinking", "thinking_parts"),
        ("signature", "signature_parts"),
    ):
        parts = state.get(key, {}).get(index)
        if parts:
            block[field] = block.get(field, "") + "".join(parts)
            state[key][index] = []


def _accumulate_anthropic_event(payload: Dict[str, Any], state: Dict[str, Any]) -> None:
    event_type = payload.get("type")
    if event_type == "message_start":
        message = payload.get("message")
        if isinstance(message, dict):
            state["message"] = message
            state["content"] = message.get("content") or []
            state["usage"] = message.get("usage") or {}
    elif event_type == "content_block_start":
        index = payload.get("index", 0)
        block = payload.get("content_block")
        if isinstance(block, dict):
            state["blocks"][index] = dict(block)
            state["json_buffers"][index] = []
    elif event_type == "content_block_delta":
        index = payload.get("index", 0)
        delta = payload.get("delta")
        block = state["blocks"].get(index)
        if not isinstance(delta, dict) or not isinstance(block, dict):
            return
        delta_type = delta.get("type")
        # Append to per-block part lists and join later (avoids O(n^2) +=).
        if delta_type == "text_delta":
            state.setdefault("text_parts", {}).setdefault(index, []).append(delta.get("text", ""))
        elif delta_type == "input_json_delta":
            buf = state["json_buffers"].setdefault(index, [])
            if isinstance(buf, list):
                buf.append(delta.get("partial_json", ""))
            else:  # legacy str buffer
                state["json_buffers"][index] = [buf, delta.get("partial_json", "")]
        elif delta_type == "thinking_delta":
            state.setdefault("thinking_parts", {}).setdefault(index, []).append(delta.get("thinking", ""))
        elif delta_type == "signature_delta":
            state.setdefault("signature_parts", {}).setdefault(index, []).append(delta.get("signature", ""))
        elif delta_type == "citations_delta":
            citation = delta.get("citation")
            if citation is not None:
                citations = block.get("citations")
                if not isinstance(citations, list):
                    citations = []
                    block["citations"] = citations
                citations.append(citation)
    elif event_type == "content_block_stop":
        index = payload.get("index", 0)
        block = state["blocks"].get(index)
        raw_buffer = state["json_buffers"].get(index, "")
        buffer = "".join(raw_buffer) if isinstance(raw_buffer, list) else raw_buffer
        if isinstance(block, dict):
            _join_anthropic_block_parts(block, state, index)
            if block.get("type") == "tool_use" and buffer:
                try:
                    block["input"] = json.loads(buffer)
                except (TypeError, ValueError):
                    block["input"] = {}
    elif event_type == "message_delta":
        delta = payload.get("delta")
        if isinstance(delta, dict) and delta.get("stop_reason"):
            state["stop_reason"] = delta["stop_reason"]
        usage = payload.get("usage")
        if isinstance(usage, dict):
            state["usage"].update(usage)
    elif event_type == "message_stop":
        state["done"] = True


def collect_anthropic_message(response, fallback_model: str) -> Dict[str, Any]:
    state: Dict[str, Any] = {
        "message": {},
        "content": [],
        "blocks": {},
        "json_buffers": {},
        "usage": {},
        "stop_reason": None,
        "done": False,
    }
    for line in response.iter_lines():
        payload = parse_sse_line(line)
        if payload is None:
            continue
        payload = _checked_event(payload, _retry_after(response))
        _accumulate_anthropic_event(payload, state)

    # Blocks whose stop event never arrived (truncated stream) still get parts joined.
    for _index, _block in state["blocks"].items():
        if isinstance(_block, dict):
            _join_anthropic_block_parts(_block, state, _index)

    base = state["message"]
    content = [
        state["blocks"][index]
        for index in sorted(state["blocks"])
        if isinstance(state["blocks"][index], dict)
    ] or state["content"]
    return {
        "id": base.get("id", f"msg_opencode_{int(time.time())}"),
        "type": "message",
        "role": "assistant",
        "model": base.get("model", fallback_model),
        "content": content,
        "stop_reason": state["stop_reason"] or base.get("stop_reason"),
        "stop_sequence": base.get("stop_sequence"),
        "usage": state["usage"] or base.get("usage") or {},
    }


def collect_responses_api(response, fallback_model: str) -> Dict[str, Any]:
    text_parts: List[str] = []
    response_object: Optional[Dict[str, Any]] = None
    output_items: List[Any] = []
    created_at = int(time.time())

    for line in response.iter_lines():
        payload = parse_sse_line(line)
        if payload is None:
            continue
        payload = _checked_event(payload, _retry_after(response))
        event_type = payload.get("type")
        if event_type == "response.output_text.delta":
            text_parts.append(payload.get("delta", ""))
        elif event_type == "response.output_item.done":
            item = payload.get("item")
            if isinstance(item, dict):
                output_items.append(item)
        elif event_type == "response.completed":
            candidate = payload.get("response")
            if isinstance(candidate, dict):
                response_object = candidate

    if response_object:
        return response_object

    text = "".join(text_parts)
    result: Dict[str, Any] = {
        "id": f"resp_opencode_{int(time.time())}",
        "object": "response",
        "created_at": created_at,
        "status": "completed",
        "model": fallback_model,
        "output": output_items
        or [
            {
                "type": "message",
                "role": "assistant",
                "content": [{"type": "output_text", "text": text}],
            }
        ],
    }
    if text:
        result["output_text"] = text
    return result


# ---------------------------------------------------------------------------
# HTTP/1.1 Upstream Transport Execution
# ---------------------------------------------------------------------------
def create_upstream_session(proxies: Optional[Dict[str, str]] = None) -> Session:
    """Create a fresh HTTP/1.1 session configured with OpenCode-compliant TLS ciphers.

    Deliberately one session per request instead of a pool: a curl_cffi
    Session wraps a single curl handle and is not safe for concurrent use,
    and egress proxy/IP changes per request make reuse counterproductive.
    The cost is one TLS handshake per request.
    """
    session = Session(http_version=CurlHttpVersion.V1_1, proxies=proxies)
    session.curl.setopt(CurlOpt.SSLVERSION, 6)
    session.curl.setopt(CurlOpt.SSL_CIPHER_LIST, TLS12_CIPHERS.encode("utf-8"))
    return session


def upstream_error_response(error: UpstreamAPIError) -> JSONResponse:
    if error.kind == "free_tier":
        status_code = 403
        error_type = "free_tier_restricted"
    elif error.kind == "free_usage_limit":
        status_code = 429
        error_type = "free_usage_limit"
    elif error.kind == "rate_limit":
        status_code = 429
        error_type = "rate_limit"
    else:
        status_code = error.status_code or 502
        error_type = "upstream_error"

    resp_headers = {"X-Upstream-Error": error.kind}
    if error.retry_after is not None:
        resp_headers["Retry-After"] = str(error.retry_after)

    return JSONResponse(
        status_code=status_code,
        content={
            "error": {
                "message": error.message,
                "type": error_type,
                "code": status_code,
            }
        },
        headers=resp_headers,
    )


def upstream_status_response(response, model_name: str) -> JSONResponse:
    payload = response_payload(
        response,
        default_message=f"Upstream returned HTTP {response.status_code}.",
    )
    if not isinstance(payload, dict):
        payload = {
            "error": {
                "message": f"Upstream returned HTTP {response.status_code}.",
                "type": "upstream_error",
                "code": response.status_code,
            }
        }

    retry_seconds = parse_retry_after(response.headers.get("retry-after"))

    error = error_to_exception(payload, retry_seconds)
    if error:
        log.warning(
            "Upstream error for model '%s': kind=%s status=%s message=%s",
            model_name,
            error.kind,
            response.status_code,
            error.message,
        )
        if error.kind == "upstream_error":
            # Unknown 4xx shapes (e.g. context-overflow "prompt is too long")
            # must keep their real status: downstream clients classify by
            # status+body, and a synthesized 502 turns deterministic
            # rejections into retryable provider-internal errors.
            return JSONResponse(status_code=response.status_code, content=payload)
        return upstream_error_response(error)

    return JSONResponse(status_code=response.status_code, content=payload)


_stream_executor = None
_stream_executor_lock = threading.Lock()


def _get_stream_executor():
    """Dedicated executor for blocking stream reads.

    The default executor (~min(32, cpu+4) threads) is shared with POSTs and
    rotation triggers; every active stream parks one worker waiting for the
    next line, so enough streams starve new requests (head-of-line blocking
    that worsens under load). Stream reads get their own bounded pool.
    """
    global _stream_executor
    if _stream_executor is None:
        with _stream_executor_lock:
            if _stream_executor is None:
                try:
                    workers = int(os.environ.get("STREAM_READ_WORKERS", "8"))
                except ValueError:
                    workers = 8
                workers = max(1, min(workers, 64))
                from concurrent.futures import ThreadPoolExecutor

                _stream_executor = ThreadPoolExecutor(max_workers=workers, thread_name_prefix="upstream-stream")
    return _stream_executor


def _bumped_user_agent() -> str:
    """User-Agent with the minor version bumped (for one-shot 426 retries)."""
    parts = OPENCODE_VERSION.split(".")
    try:
        major, minor = int(parts[0]), int(parts[1])
    except (IndexError, ValueError):
        return opencode_user_agent()
    return f"opencode/{OPENCODE_CHANNEL}/{major}.{minor + 1}.0/{OPENCODE_CLIENT_NAME}"


class _SseFramer:
    """Reassemble SSE lines into complete event frames terminated by a blank line.

    Upstream ``iter_lines()`` strips newlines, so forwarding each line on its
    own with ``\\n\\n`` turns multi-line events (``event:`` + ``data:``) into
    separate, invalid SSE events. Buffer lines and emit them together.
    """

    def __init__(self) -> None:
        self._lines: List[bytes] = []

    def feed(self, line: bytes) -> Optional[bytes]:
        if not line.strip():
            return self.flush()
        self._lines.append(line)
        return None

    def flush(self) -> Optional[bytes]:
        if not self._lines:
            return None
        frame = b"\n".join(self._lines) + b"\n\n"
        self._lines = []
        return frame


def _close_upstream(response, session) -> None:
    """Close both the response (stream clone handle) and the session.

    curl_cffi streams use a duplicated handle owned by the response;
    closing only the session leaks the clone's thread/connection on
    early-exit paths.
    """
    try:
        response.close()
    except Exception as exc:
        log.error("Failed closing upstream response: %s", exc)
        pass
    try:
        session.close()
    except Exception as exc:
        log.error("Failed closing upstream session: %s", exc)
        pass


async def forward_upstream_request(
    endpoint: str,
    target_url: str,
    payload: Dict[str, Any],
    raw_request: Request,
    collector_func=collect_chat_completion,
    client_wants_stream: Optional[bool] = None,
):
    start_time = time.time()
    inc_metric("total_requests")

    raw_model = payload.get("model")
    discovered = [m["id"] for m in get_discovered_models()]
    if not raw_model or (discovered and raw_model not in discovered):
        model_name = get_default_model()
    else:
        model_name = raw_model
    payload["model"] = model_name

    if client_wants_stream is None:
        client_wants_stream = bool(payload.get("stream", False))

    prom_requests_total.labels(model=model_name, endpoint=endpoint).inc()

    # Upstream free tier always requires streaming
    payload["stream"] = True
    headers = build_upstream_headers(raw_request, endpoint)

    def _execute_post(proxies):
        sess = create_upstream_session(proxies=proxies)
        try:
            resp = sess.post(
                target_url,
                json=payload,
                headers=headers,
                stream=True,
                timeout=STREAM_TIMEOUT,
            )
            return resp, sess
        except Exception:
            sess.close()
            raise

    # One retry after a 429: trigger egress-IP rotation, then retry on the
    # next outbound proxy (if any). Previously a 429 was returned verbatim,
    # so a quota-exhausted IP stayed stuck until the daily reset.
    attempted_rotation = False
    attempted_version_bump = False
    while True:
        proxies = await asyncio.to_thread(get_next_outbound_proxy)
        if proxies is None and os.environ.get("REQUIRE_OUTBOUND_PROXY", "").strip().lower() in ("1", "true", "yes"):
            inc_metric("failed_requests")
            return JSONResponse(
                status_code=502,
                content={
                    "error": {
                        "message": "No outbound proxy available (REQUIRE_OUTBOUND_PROXY=1).",
                        "type": "no_outbound_proxy",
                        "code": 502,
                    }
                },
            )
        try:
            response, session = await asyncio.to_thread(_execute_post, proxies)
        except Exception as exc:
            inc_metric("failed_requests")
            log.error("Failed connecting to upstream %s: %s", target_url, exc)
            return JSONResponse(
                status_code=502,
                content={
                    "error": {
                        "message": "Failed connecting to upstream.",
                        "type": "upstream_connect_error",
                        "code": 502,
                    }
                },
            )

        if response.status_code == 426 and not attempted_version_bump:
            # Upstream raised its minimum client version. Retry once with a
            # bumped minor version instead of failing every free request.
            attempted_version_bump = True
            _close_upstream(response, session)
            headers["User-Agent"] = _bumped_user_agent()
            log.warning("Upstream 426 (upgrade required); retrying once with %s", headers["User-Agent"])
            continue

        if response.status_code != 429:
            break

        category, retry_seconds, err_payload = classify_upstream_429(response)
        if attempted_rotation or not _rotate_on_429_enabled():
            _close_upstream(response, session)
            inc_metric("rate_limited_requests")
            prom_requests_rate_limited.labels(model=model_name).inc()
            resp_headers = {"X-Rate-Limit-Reason": category}
            if retry_seconds is not None:
                resp_headers["Retry-After"] = str(retry_seconds)
            return JSONResponse(status_code=429, content=err_payload, headers=resp_headers)

        attempted_rotation = True
        _close_upstream(response, session)
        log.warning(
            "Upstream 429 (%s) for model '%s'; triggering IP rotation and retrying once.",
            category,
            model_name,
        )
        rotated = await asyncio.to_thread(trigger_ip_rotation)
        # Retrying on the same egress IP only helps if the proxy pool can
        # hand us a different one; otherwise return the 429 as-is instead
        # of hammering the quota-exhausted IP a second time.
        if not rotated and proxy_pool_size() <= 1:
            log.warning(
                "IP rotation not confirmed and no alternate proxy; returning 429 without retry. "
                "To rotate a quota-exhausted IP without Docker: install Cloudflare WARP "
                "(free, native Windows/macOS/Linux) and run this server from an "
                "Administrator terminal, or add proxies to proxies.txt. "
                "Note: public/free VPN exits are shared IPs whose daily quota is usually "
                "already exhausted by other users, so toggling a VPN rarely helps."
            )
            inc_metric("rate_limited_requests")
            prom_requests_rate_limited.labels(model=model_name).inc()
            resp_headers = {"X-Rate-Limit-Reason": category}
            if retry_seconds is not None:
                resp_headers["Retry-After"] = str(retry_seconds)
            return JSONResponse(status_code=429, content=err_payload, headers=resp_headers)

    if response.status_code >= 400:
        # Read the error body BEFORE closing anything (closing the session
        # first destroys the payload upstream_status_response needs).
        result = upstream_status_response(response, model_name)
        _close_upstream(response, session)
        inc_metric("failed_requests")
        return result

    # Success: record metrics
    inc_metric("successful_requests")
    prom_requests_success.labels(model=model_name).inc()

    # Acquire the flow lease BEFORE peek/collection (the long waits), so a
    # concurrent 429-triggered rotation cannot cut this flow mid-stream.
    # Lets a separate rotator process defer rotation while we are active;
    # expires on its own if we die mid-stream.
    lease_id = uuid.uuid4().hex
    if not await asyncio.to_thread(acquire_flow_lease, lease_id, STREAM_TIMEOUT + 60):
        log.warning("Could not acquire flow lease %s; stream proceeds unprotected.", lease_id)

    if client_wants_stream:
        loop = asyncio.get_running_loop()
        line_iter = response.iter_lines()

        def peek_lines():
            """Collect the opening SSE lines so an error frame can be returned
            as a real HTTP error instead of a 200 stream."""
            peeked = []
            eof = False
            try:
                for _ in range(4):
                    line = None
                    while True:
                        line = next(line_iter, None)
                        if line is None:
                            eof = True
                            break
                        if not peeked and not line.strip():
                            continue
                        break
                    if eof:
                        break
                    peeked.append(line)
                    if not line.strip():
                        break
                    payload = parse_sse_line(line)
                    if payload and _first_frame_error(payload, _retry_after(response)):
                        break
                return peeked, eof
            except Exception as e:
                return e

        peeked_result = await loop.run_in_executor(_get_stream_executor(), peek_lines)
        if isinstance(peeked_result, Exception):
            release_flow_lease(lease_id)
            _close_upstream(response, session)
            log.error("Upstream stream error: %s", peeked_result)
            return JSONResponse(
                status_code=502,
                content={"error": {"message": "Stream error from upstream.", "code": 502}},
            )

        peeked_lines, eof = peeked_result
        if not peeked_lines and eof:
            release_flow_lease(lease_id)
            _close_upstream(response, session)
            return JSONResponse(
                status_code=502,
                content={"error": {"message": "Empty response from upstream.", "code": 502}},
            )

        err_exc = None
        for line in peeked_lines:
            payload = parse_sse_line(line) if line else None
            if isinstance(payload, dict):
                err_exc = _first_frame_error(payload, _retry_after(response))
                if err_exc:
                    break
        if err_exc:
            release_flow_lease(lease_id)
            _close_upstream(response, session)
            return upstream_error_response(err_exc)

        async def stream_with_first():
            prom_active_flows.inc()
            last_lease_renewal = time.time()
            renewal_task = None
            try:
                framer = _SseFramer()
                for line in peeked_lines:
                    frame = framer.feed(line)
                    if frame:
                        yield frame
                while True:
                    line = await loop.run_in_executor(
                        _get_stream_executor(), lambda: next(line_iter, None)
                    )
                    if line is None:
                        break
                    # Renew the lease so slow/backpressured streams are not
                    # rotated mid-flight once the initial TTL expires. Shield
                    # the renewal so a cancelled consumer cannot release the
                    # lease before the acquire has finished.
                    if time.time() - last_lease_renewal > 30:
                        renewal_task = asyncio.create_task(
                            asyncio.to_thread(acquire_flow_lease, lease_id, STREAM_TIMEOUT + 60)
                        )
                        await asyncio.shield(renewal_task)
                        renewal_task = None
                        last_lease_renewal = time.time()
                    frame = framer.feed(line)
                    if frame:
                        yield frame
                trailing = framer.flush()
                if trailing:
                    yield trailing
            finally:
                prom_active_flows.dec()
                if renewal_task is not None:
                    try:
                        await asyncio.shield(renewal_task)
                    except asyncio.CancelledError:
                        log.warning(
                            "Lease renewal for %s was cancelled during stream cleanup", lease_id
                        )
                    except Exception as exc:
                        log.error("Lease renewal failed during cleanup: %s", exc)
                release_flow_lease(lease_id)
                _close_upstream(response, session)
                prom_request_duration.labels(
                    model=model_name, endpoint=endpoint
                ).observe(time.time() - start_time)

        return StreamingResponse(
            stream_with_first(),
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache",
                "X-Accel-Buffering": "no",
                "Connection": "keep-alive",
            },
        )

    # Non-streaming request: assemble stream into final JSON
    try:
        assembled = await asyncio.get_running_loop().run_in_executor(
            _get_stream_executor(), collector_func, response, model_name
        )
    except UpstreamAPIError as exc:
        _close_upstream(response, session)
        return upstream_error_response(exc)
    except Exception as exc:
        _close_upstream(response, session)
        log.error("Failed assembling response for %s: %s", model_name, exc)
        return JSONResponse(
            status_code=502,
            content={
                "error": {
                    "message": "Failed assembling response.",
                    "code": 502,
                }
            },
        )
    finally:
        release_flow_lease(lease_id)
        _close_upstream(response, session)

    duration = time.time() - start_time
    prom_request_duration.labels(model=model_name, endpoint=endpoint).observe(duration)

    usage = assembled.get("usage") or {}
    if not isinstance(usage, dict):
        usage = {}
    prompt_tokens = usage.get("prompt_tokens", usage.get("input_tokens", 0)) or 0
    completion_tokens = usage.get("completion_tokens", usage.get("output_tokens", 0)) or 0
    record_usage(model_name, prompt_tokens, completion_tokens, 0.0)

    return JSONResponse(status_code=200, content=assembled)
