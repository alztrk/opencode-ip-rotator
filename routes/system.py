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

from core.config import WARP_PROXY_URL, WARP_ROTATOR_URL
from core.db import get_recent_ips, load_all_usage
from core.metrics import STARTUP_TIME, metrics
import rotator
from rotator import get_cloudflare_trace, get_ip_location, get_public_ip
from services.discovery import get_discovered_models
from services.proxy_pool import get_diagnostic_proxy, proxy_pool_size

log = logging.getLogger("routes.system")
router = APIRouter()
templates = Jinja2Templates(directory=str(Path(__file__).resolve().parent.parent / "templates"))

DIAGNOSTICS_TTL = float(os.environ.get("DIAGNOSTICS_CACHE_TTL", "10"))
_diagnostics_cache: Dict[str, Any] = {"at": 0.0, "clock": None, "data": None}
_diagnostics_lock = threading.Lock()


def _cache_clock() -> tuple[float, str]:
    """Return a monotonic cache clock, including suspend time where available."""
    if hasattr(time, "CLOCK_BOOTTIME"):
        try:
            return time.clock_gettime(time.CLOCK_BOOTTIME), "boottime"
        except (OSError, ValueError) as exc:
            log.warning("CLOCK_BOOTTIME unavailable; falling back to monotonic: %s", exc)
    return time.monotonic(), "monotonic"


def _get_warp_status() -> Dict[str, Any] | None:
    try:
        request = URLRequest(
            f"{WARP_ROTATOR_URL.rstrip('/')}/status",
            headers={"Accept": "application/json"},
        )
        with urlopen(request, timeout=5) as response:
            payload = json.loads(response.read().decode("utf-8"))
    except (OSError, UnicodeDecodeError, ValueError) as exc:
        log.error("WARP status lookup from %s failed: %s", WARP_ROTATOR_URL, exc)
        return None
    return payload if isinstance(payload, dict) else None


def _proxy_is_warp(proxy: Dict[str, str] | None) -> bool:
    if not proxy:
        return False
    url = (proxy.get("https") or proxy.get("http") or "").lower()
    if WARP_PROXY_URL and url == WARP_PROXY_URL.lower():
        return True
    markers = (
        "warp-rotator",
        "warp_proxy",
        "127.0.0.1:40000",
        "localhost:40000",
        ":40001",
    )
    return any(marker in url for marker in markers)


def _outbound_kind(proxy: Dict[str, str] | None) -> str:
    if not proxy:
        return "none"
    if _proxy_is_warp(proxy):
        return "warp"
    if proxy_pool_size() > 0:
        return "pool"
    return "custom"


def _collect_network_diagnostics() -> Dict[str, Any]:
    """Measure every network scope independently.

    * host_ip: default route of this container (normally the Windows host's
      NAT address, i.e. the non-WARP path).
    * proxy_egress_ip: the address upstream actually sees, measured through
      the configured outbound proxy.
    * warp.egress_ipv4/ipv6: measured by the warp-rotator through its SOCKS
      listener, so it is independent from the proxy container.
    """
    host_ip = get_public_ip(4)
    host_location = get_ip_location(host_ip) if host_ip else {}

    proxy = get_diagnostic_proxy()
    outbound_kind = _outbound_kind(proxy)
    # When no outbound proxy exists the real egress is the direct route; do
    # not claim otherwise, and let direct_egress_detected expose the leak.
    egress_ip = get_public_ip(4, proxy=proxy) if proxy else host_ip
    egress_location = get_ip_location(egress_ip) if egress_ip else {}
    egress_trace = get_cloudflare_trace(proxy) if proxy else get_cloudflare_trace(None)

    warp = _get_warp_status()
    warp_ipv4 = warp.get("egress_ipv4") if warp else None
    warp_ipv6 = warp.get("egress_ipv6") if warp else None
    warp_tunnel = bool(warp and warp.get("tunnel_ok"))
    proxy_trace_warp = (egress_trace or {}).get("warp")
    egress_matches_warp = bool(warp_ipv4 and egress_ip and egress_ip == warp_ipv4)

    if outbound_kind == "none":
        direct_egress = True
    elif egress_ip and host_ip and egress_ip == host_ip and proxy_trace_warp != "on":
        direct_egress = True
    elif outbound_kind == "warp" and warp_ipv4 and egress_ip and egress_ip != warp_ipv4:
        direct_egress = True
    else:
        direct_egress = False

    return {
        "host_ip": host_ip,
        "host_location": host_location,
        "proxy_egress_ip": egress_ip,
        "proxy_egress_location": egress_location,
        "proxy_egress_warp": proxy_trace_warp,
        "outbound_proxy_configured": proxy is not None,
        "outbound_kind": outbound_kind,
        "direct_egress_detected": direct_egress,
        "egress_matches_warp": egress_matches_warp,
        "warp": {
            "service": "online" if warp else "unavailable",
            "connected": bool(warp and warp.get("connected")),
            "warp_cli_status": (warp or {}).get("warp_cli_status"),
            "tunnel_ok": warp_tunnel,
            "warp": (warp or {}).get("warp") or proxy_trace_warp,
            "current_ip": (warp or {}).get("current_ip") or warp_ipv4,
            "egress_ipv4": warp_ipv4,
            "egress_ipv6": warp_ipv6,
            "colo": (warp or {}).get("colo") or (egress_trace or {}).get("colo"),
            "last_rotation": (warp or {}).get("last_rotation"),
            "rotations": (warp or {}).get("rotations"),
            "probed_at": (warp or {}).get("probed_at"),
        },
        "probed_at": time.time(),
    }


def _get_network_diagnostics(force: bool = False) -> Dict[str, Any]:
    now, clock = _cache_clock()
    with _diagnostics_lock:
        cached = _diagnostics_cache.get("data")
        age = now - float(_diagnostics_cache.get("at") or 0)
        if (
            not force
            and cached is not None
            and _diagnostics_cache.get("clock") == clock
            and 0 <= age < DIAGNOSTICS_TTL
        ):
            return cached

    try:
        data = _collect_network_diagnostics()
    except Exception as exc:  # diagnostics must never break the dashboard
        data = {
            "host_ip": None,
            "host_location": {},
            "proxy_egress_ip": None,
            "proxy_egress_location": {},
            "proxy_egress_warp": None,
            "outbound_proxy_configured": False,
            "outbound_kind": "unknown",
            "direct_egress_detected": False,
            "egress_matches_warp": False,
            "warp": {
                "service": "unavailable",
                "connected": False,
                "tunnel_ok": False,
                "egress_ipv4": None,
                "egress_ipv6": None,
                "last_rotation": None,
            },
            "probed_at": time.time(),
            "error": str(exc),
        }

    cached_at, cache_clock = _cache_clock()
    with _diagnostics_lock:
        _diagnostics_cache["at"] = cached_at
        _diagnostics_cache["clock"] = cache_clock
        _diagnostics_cache["data"] = data
    return data


def _egress_is_ready(diagnostics: Dict[str, Any]) -> bool:
    egress_ip = diagnostics.get("proxy_egress_ip")
    if not egress_ip:
        return False
    if diagnostics.get("direct_egress_detected"):
        return False
    if diagnostics.get("outbound_kind") == "warp":
        return bool(
            diagnostics.get("egress_matches_warp")
            or diagnostics.get("proxy_egress_warp") == "on"
        )
    return diagnostics.get("outbound_kind") in ("pool", "custom")


@router.get("/health")
@router.get("/status")
async def health_check():
    models = get_discovered_models()
    # Liveness only; do not perform external probes on the event loop. The
    # background dashboard/egress checks fill the cache.
    network = _diagnostics_cache.get("data") or {}
    return {
        "status": "healthy",
        "timestamp": int(time.time()),
        "uptime_seconds": int(time.time() - STARTUP_TIME),
        "discovered_models_count": len(models),
        "direct_egress_detected": network.get("direct_egress_detected"),
        "outbound_kind": network.get("outbound_kind"),
    }


@router.get("/health/egress")
async def health_egress():
    """Readiness probe: service reachable AND real egress is not direct."""
    network = await asyncio.to_thread(_get_network_diagnostics)
    ready = _egress_is_ready(network)
    payload = {
        "status": "ready" if ready else "not_ready",
        "reason": (
            "egress through configured outbound path"
            if ready
            else (
                "no outbound proxy configured; upstream traffic uses the host IP"
                if network.get("outbound_kind") == "none"
                else "outbound egress does not match the WARP tunnel"
            )
        ),
        **network,
    }
    return JSONResponse(status_code=200 if ready else 503, content=payload)


@router.get("/metrics")
async def get_metrics(request: Request):
    accept = request.headers.get("accept", "")
    if "text/plain" in accept or "openmetrics" in accept:
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    network = await asyncio.to_thread(_get_network_diagnostics)
    warp = network.get("warp") or {}
    warp_rotations = warp.get("rotations")
    if not isinstance(warp_rotations, int) or isinstance(warp_rotations, bool):
        warp_rotations = None
    models = get_discovered_models()
    return {
        "total_requests": metrics["total_requests"],
        "successful_requests": metrics["successful_requests"],
        "rate_limited_requests": metrics["rate_limited_requests"],
        "quota_limited_requests": metrics.get("quota_limited_requests", 0),
        "failed_requests": metrics["failed_requests"],
        "rotation_count": warp_rotations if warp_rotations is not None else rotator.rotation_count,
        "outbound_proxy_count": proxy_pool_size(),
        "verified_public_ip": network.get("proxy_egress_ip"),
        "host_public_ip": network.get("host_ip"),
        "ip_probe_scope": "proxy_egress_after_outbound_proxy",
        "warp_reported_ip": warp.get("egress_ipv4"),
        "direct_egress_detected": network.get("direct_egress_detected"),
        "outbound_kind": network.get("outbound_kind"),
        "network": network,
        "location": network.get("proxy_egress_location") or {},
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
    network = await asyncio.to_thread(_get_network_diagnostics)
    models = get_discovered_models()
    warp = network.get("warp") or {}
    rotation_count = warp.get("rotations")
    if not isinstance(rotation_count, int) or isinstance(rotation_count, bool):
        rotation_count = None
    return {
        "verified_ip": network.get("proxy_egress_ip"),
        "host_ip": network.get("host_ip"),
        "ip_probe_scope": "proxy_egress_after_outbound_proxy",
        "warp_reported_ip": warp.get("egress_ipv4"),
        "location": network.get("proxy_egress_location") or {},
        "network": network,
        "total_requests": metrics["total_requests"],
        "successful_requests": metrics["successful_requests"],
        "rate_limited_requests": metrics["rate_limited_requests"],
        "quota_limited_requests": metrics.get("quota_limited_requests", 0),
        "rotation_count": rotation_count,
        "rotator_status": "online" if warp.get("service") == "online" else "unavailable",
        "last_rotation": warp.get("last_rotation"),
        "uptime_seconds": int(time.time() - STARTUP_TIME),
        "active_models_count": len(models),
        "models": models,
        "model_usage": await asyncio.to_thread(load_all_usage),
        "recent_ips": await asyncio.to_thread(get_recent_ips, 10),
    }
