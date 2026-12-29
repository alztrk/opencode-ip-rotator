import asyncio
import json
import logging
import os
import threading
import time
from pathlib import Path
from typing import Any, Dict
from urllib.request import Request as URLRequest, urlopen

from fastapi import APIRouter, Request, Response
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.templating import Jinja2Templates
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from core.config import WARP_ROTATOR_URL
from core.db import get_recent_ips, load_all_usage
from core.metrics import STARTUP_TIME, metrics
import rotator
from rotator import get_ip_location, get_public_ip
from services.discovery import get_discovered_models
from services.proxy_pool import proxy_pool_size

log = logging.getLogger("routes.system")
router = APIRouter()
templates = Jinja2Templates(directory=str(Path(__file__).resolve().parent.parent / "templates"))

_IP_CACHE_TTL = 15.0
_ip_cache_lock = threading.Lock()
_ip_cache: tuple[str | None, Dict[str, Any], float, str] | None = None


def _cache_clock() -> tuple[float, str]:
    """Return (now, source); BOOTTIME includes suspend time where supported."""
    if hasattr(time, "CLOCK_BOOTTIME"):
        try:
            return time.clock_gettime(time.CLOCK_BOOTTIME), "boottime"
        except OSError as exc:
            log.warning("CLOCK_BOOTTIME unavailable; falling back to monotonic: %s", exc)
    return time.monotonic(), "monotonic"


def _get_ip_and_location():
    """Blocking external lookups; always call via asyncio.to_thread."""
    global _ip_cache
    now, source = _cache_clock()
    with _ip_cache_lock:
        if (
            _ip_cache is not None
            and _ip_cache[3] == source
            and now - _ip_cache[2] < _IP_CACHE_TTL
        ):
            return _ip_cache[0], _ip_cache[1]
    ip = get_public_ip()
    loc = get_ip_location(ip) if ip and ip != "Unknown" else {}
    with _ip_cache_lock:
        _ip_cache = (ip, loc, now, source)
    return ip, loc


def _get_warp_status() -> Dict[str, Any] | None:
    try:
        request = URLRequest(
            f"{WARP_ROTATOR_URL.rstrip('/')}/status",
            headers={"Accept": "application/json"},
        )
        with urlopen(request, timeout=2) as response:
            payload = json.loads(response.read().decode("utf-8"))
    except (OSError, UnicodeDecodeError, ValueError) as exc:
        log.error("WARP status lookup from %s failed: %s", WARP_ROTATOR_URL, exc)
        return None
    return payload if isinstance(payload, dict) else None


@router.get("/health")
@router.get("/status")
async def health_check():
    models = get_discovered_models()
    return {
        "status": "healthy",
        "timestamp": int(time.time()),
        "uptime_seconds": int(time.time() - STARTUP_TIME),
        "discovered_models_count": len(models),
    }


@router.get("/metrics")
async def get_metrics(request: Request):
    accept = request.headers.get("accept", "")
    if "text/plain" in accept or "openmetrics" in accept:
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    # JSON metrics for test.py and dashboard. External IP lookups can take
    # seconds; keep them off the event loop.
    ip, loc = await asyncio.to_thread(_get_ip_and_location)
    warp_status = await asyncio.to_thread(_get_warp_status)
    warp_rotations = warp_status.get("rotations") if warp_status else None
    models = get_discovered_models()
    return {
        "total_requests": metrics["total_requests"],
        "successful_requests": metrics["successful_requests"],
        "rate_limited_requests": metrics["rate_limited_requests"],
        "failed_requests": metrics["failed_requests"],
        "rotation_count": warp_rotations if isinstance(warp_rotations, int) else rotator.rotation_count,
        "outbound_proxy_count": proxy_pool_size(),
        "verified_public_ip": ip,
        "ip_probe_scope": "proxy_server_default_route",
        "warp_reported_ip": warp_status.get("current_ip") if warp_status else None,
        "location": loc,
        "uptime_seconds": int(time.time() - STARTUP_TIME),
        "discovered_models": [m["id"] for m in models],
    }


@router.get("/dashboard", response_class=HTMLResponse)
async def dashboard(request: Request):
    return templates.TemplateResponse(
        request,
        "dashboard.html",
        {},
    )


@router.get("/dashboard/stats")
async def dashboard_stats():
    ip, loc = await asyncio.to_thread(_get_ip_and_location)
    models = get_discovered_models()
    warp_status = await asyncio.to_thread(_get_warp_status)
    rotation_count = warp_status.get("rotations") if warp_status else None
    if not isinstance(rotation_count, int) or isinstance(rotation_count, bool):
        rotation_count = None
    return {
        "verified_ip": ip,
        "ip_probe_scope": "proxy_server_default_route",
        "warp_reported_ip": warp_status.get("current_ip") if warp_status else None,
        "location": loc,
        "total_requests": metrics["total_requests"],
        "successful_requests": metrics["successful_requests"],
        "rate_limited_requests": metrics["rate_limited_requests"],
        "rotation_count": rotation_count,
        "rotator_status": "online" if rotation_count is not None else "unavailable",
        "uptime_seconds": int(time.time() - STARTUP_TIME),
        "active_models_count": len(models),
        "models": models,
        "model_usage": await asyncio.to_thread(load_all_usage),
        "recent_ips": await asyncio.to_thread(get_recent_ips, 10),
    }
