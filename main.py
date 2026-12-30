# /// script
# dependencies = [
#   "fastapi>=0.100.0",
#   "uvicorn[standard]>=0.20.0",
#   "pydantic>=2.0.0",
#   "curl_cffi>=0.18.0",
#   "jinja2>=3.0.0",
#   "prometheus-client>=0.19.0",
# ]
# requires-python = ">=3.10"
# ///

"""OpenCode IP Rotator & Proxy Server — unified entry point.

Run everything with a single command:

    uv run --no-project main.py

This starts, in one process:

* the FastAPI proxy server (``server.py``) on ``$PORT`` (default ``8000``),
* the Cloudflare WARP IP rotator — health checks, periodic rotation, and the
  remote rotate HTTP endpoint on port 8001,
* an OpenCode free-tier limit watchdog that automatically rotates your public
  IP the moment it detects you've run into your OpenCode usage limit.

OpenCode enforces its free tier per public IP. When upstream returns a
``FreeUsageLimitError`` / quota HTTP 429, the proxy increments
``metrics["quota_limited_requests"]``. The watchdog detects that increase and
rotates via WARP so the next request arrives from a fresh IP with a fresh
limit — effectively resetting your OpenCode limit automatically. Generic
throttles increment ``rate_limited_requests`` instead and never trigger
rotation.
"""

import logging
import os
import signal
import sys
import threading

import uvicorn

from core.config import HOST
from server import app
from rotator import (
    rotate_warp,
    get_public_ip,
    get_warp_ipv4,
    _ensure_warp_proxy_mode,
    _wait_for_warp,
    WARP_STARTUP_TIMEOUT,
    load_proxy_list,
    health_check_loop,
    periodic_rotation_loop,
    start_rotator_http_server,
    _cleanup_warp,
    CHECK_ENDPOINT,
    CHECK_INTERVAL,
    PERIODIC_ROTATION_INTERVAL,
    INITIAL_RETRY_DELAY,
    MAX_RETRIES,
)
from core.metrics import metrics

log = logging.getLogger("opencode-ip-rotator")

PORT = int(os.environ.get("PORT", "8000"))
WATCHDOG_INTERVAL = float(os.environ.get("LIMIT_WATCHDOG_INTERVAL", "3"))

_last_rate_limited = 0
_limit_state_lock = threading.Lock()


def _record_limit_baseline() -> None:
    """Snapshot the quota counter so only *new* limit hits trigger rotation."""
    global _last_rate_limited
    with _limit_state_lock:
        _last_rate_limited = int(metrics.get("quota_limited_requests", 0))


def check_opencode_limit_and_rotate() -> None:
    """Rotate the IP when a new OpenCode free-tier quota is detected.

    Only quota responses (``FreeUsageLimitError`` etc.) increment
    ``quota_limited_requests``. Generic throttles keep their ``Retry-After``
    and deliberately do not trigger rotation.
    """
    global _last_rate_limited
    with _limit_state_lock:
        current = int(metrics.get("quota_limited_requests", 0))
        if current <= _last_rate_limited:
            return
        _last_rate_limited = current

    log.warning(
        "OpenCode free-tier quota detected "
        "(quota_limited_requests=%d). Rotating IP to reset limit...",
        current,
    )
    try:
        rotate_warp(reason="OpenCode free usage limit reached")
    except Exception as exc:  # pragma: no cover - defensive
        log.error("Automatic IP rotation on limit detection failed: %s", exc)


def limit_watchdog(stop_event: threading.Event) -> None:
    """Background loop: rotate the IP whenever the OpenCode limit is hit."""
    _record_limit_baseline()
    log.info(
        "OpenCode limit watchdog started (interval=%.fs). IP rotates "
        "automatically on free-tier limit.",
        WATCHDOG_INTERVAL,
    )
    while not stop_event.is_set():
        if stop_event.wait(WATCHDOG_INTERVAL):
            break
        check_opencode_limit_and_rotate()


def run_proxy_server() -> None:
    log.info("Starting FastAPI proxy server on %s:%d", HOST, PORT)
    uvicorn.run(app, host=HOST, port=PORT, log_level="warning")


def run_proxy_server_thread(
    stop_event: threading.Event, failure_event: threading.Event | None = None
) -> None:
    try:
        run_proxy_server()
    except (Exception, SystemExit) as exc:
        log.error("FastAPI proxy server failed: %s", exc)
        if failure_event is not None:
            failure_event.set()
        stop_event.set()


def main() -> None:
    load_proxy_list()
    # Prefer the WARP proxy listener so the unified process routes upstream
    # traffic through the tunnel rather than the host adapter.
    try:
        _ensure_warp_proxy_mode()
        _wait_for_warp(WARP_STARTUP_TIMEOUT)
    except Exception as exc:  # pragma: no cover - native WARP may be absent
        log.warning("Could not prepare WARP proxy mode: %s", exc)
    ip = get_warp_ipv4() or get_public_ip()
    log.info(
        "Starting OpenCode IP Rotator & Proxy Server (initial WARP IP: %s)",
        ip,
    )

    stop_event = threading.Event()
    proxy_failure = threading.Event()

    def _handle_signal(signum, frame):
        log.warning("Received signal %s, shutting down...", signum)
        stop_event.set()

    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    threads = [
        threading.Thread(
            target=health_check_loop,
            args=(CHECK_ENDPOINT, CHECK_INTERVAL, INITIAL_RETRY_DELAY, MAX_RETRIES, stop_event),
            daemon=True,
            name="warp-health-check",
        ),
        threading.Thread(
            target=periodic_rotation_loop,
            args=(PERIODIC_ROTATION_INTERVAL, stop_event),
            daemon=True,
            name="warp-periodic-rotation",
        ),
        threading.Thread(
            target=start_rotator_http_server,
            daemon=True,
            name="warp-rotator-http",
        ),
        threading.Thread(
            target=limit_watchdog,
            args=(stop_event,),
            daemon=True,
            name="opencode-limit-watchdog",
        ),
        threading.Thread(
            target=run_proxy_server_thread,
            args=(stop_event, proxy_failure),
            daemon=True,
            name="fastapi-proxy",
        ),
    ]

    for thread in threads:
        thread.start()

    try:
        while not stop_event.wait(1):
            pass
    except KeyboardInterrupt:
        log.info("Shutting down OpenCode IP Rotator & Proxy Server...")
    finally:
        stop_event.set()
        _cleanup_warp()
    if proxy_failure.is_set():
        sys.exit(1)


if __name__ == "__main__":
    main()
