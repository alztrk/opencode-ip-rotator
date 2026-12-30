import ctypes
import hmac
import json
import logging
import os
import shutil
import signal
import socket
import sqlite3
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Any, Dict, List, Optional
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

# -----------------------------------------------------------------------------
# Configuration
# -----------------------------------------------------------------------------
HOST = os.environ.get("HOST") or "127.0.0.1"
CHECK_ENDPOINT = os.environ.get("WARP_CHECK_ENDPOINT", "https://opencode.ai")
CHECK_INTERVAL = int(os.environ.get("WARP_CHECK_INTERVAL", "15"))
PERIODIC_ROTATION_INTERVAL = int(os.environ.get("WARP_ROTATION_INTERVAL", "300"))

INITIAL_RETRY_DELAY = int(os.environ.get("WARP_RETRY_DELAY", "3"))
MAX_RETRIES = int(os.environ.get("WARP_MAX_RETRIES", "5"))
AUTO_RECYCLE_THRESHOLD = int(os.environ.get("AUTO_RECYCLE_THRESHOLD", "50"))
CUSTOM_OUTBOUND_PROXY = os.environ.get("CUSTOM_OUTBOUND_PROXY", "").strip()

# WARP proxy mode: warp-cli exposes a SOCKS5 listener on loopback. Across
# Docker containers the warp-rotator entrypoint relays it on WARP_PROXY_PUBLIC_PORT.
WARP_PROXY_PORT = int(os.environ.get("WARP_PROXY_PORT", "40000"))
WARP_PROXY_URL = os.environ.get("WARP_PROXY_URL", "").strip()
WARP_STARTUP_TIMEOUT = int(os.environ.get("WARP_STARTUP_TIMEOUT", "20"))
WARP_RECONNECT_TIMEOUT = int(os.environ.get("WARP_RECONNECT_TIMEOUT", "20"))
WARP_REGISTRATION_ATTEMPTS = int(os.environ.get("WARP_REGISTRATION_ATTEMPTS", "6"))
WARP_ROTATION_ATTEMPTS = int(os.environ.get("WARP_ROTATION_ATTEMPTS", "2"))
WARP_STATUS_CACHE_TTL = float(os.environ.get("WARP_STATUS_CACHE_TTL", "10"))
# A rotation only counts when the public egress IP really changed and the
# Cloudflare trace reports warp=on. Opt out only for debugging/tests.
WARP_REQUIRE_IP_CHANGE = os.environ.get("WARP_REQUIRE_IP_CHANGE", "1").strip().lower() not in (
    "0",
    "false",
    "no",
    "off",
)

# Proxy Pool Configuration
DEFAULT_DATA_DIR = Path("/app/data") if Path("/.dockerenv").exists() else Path(__file__).resolve().parent / "data"
PROXY_LIST_FILE = os.environ.get("PROXY_LIST_FILE", str(DEFAULT_DATA_DIR / "proxies.txt"))
PROXY_LIST_ENV = os.environ.get("PROXY_LIST", "").strip()
_proxy_pool: List[str] = []
_proxy_index = 0
_proxy_lock = threading.Lock()
_last_proxy_mtimes: Dict[Path, float] = {}
_proxy_list_loaded = False

def load_proxy_list(force: bool = False) -> None:
    """Load proxy list from file and environment variable with hot-reloading."""
    global _proxy_pool, _proxy_index, _last_proxy_mtimes, _proxy_list_loaded
    with _proxy_lock:
        files_to_check = [Path(PROXY_LIST_FILE)]
        root_file = Path(__file__).resolve().parent / "proxies.txt"
        if root_file != files_to_check[0] and root_file.exists():
            files_to_check.append(root_file)

        # Per-file mtime tracking (a single shared mtime missed the second
        # file's changes and never cached when the pool was empty).
        changed = force or not _proxy_list_loaded
        current_mtimes: Dict[Path, float] = {}
        for proxy_file in files_to_check:
            if proxy_file.exists():
                try:
                    mtime = proxy_file.stat().st_mtime
                except OSError as exc:
                    log.error("Failed to stat proxy file %s: %s", proxy_file, exc)
                    continue
                current_mtimes[proxy_file] = mtime
                if _last_proxy_mtimes.get(proxy_file) != mtime:
                    changed = True
        if not changed:
            return

        lines = []
        for proxy_file in files_to_check:
            if proxy_file.exists():
                try:
                    with open(proxy_file, "r", encoding="utf-8") as f:
                        for line in f:
                            line = line.strip()
                            if line and not line.startswith("#"):
                                if "://" not in line:
                                    line = f"http://{line}"
                                lines.append(line)
                except Exception as e:
                    log.error(f"Error reading proxy list file {proxy_file}: {e}")

        if PROXY_LIST_ENV:
            for p in PROXY_LIST_ENV.split(","):
                p = p.strip()
                if p:
                    if "://" not in p:
                        p = f"http://{p}"
                    lines.append(p)

        _last_proxy_mtimes = current_mtimes
        _proxy_list_loaded = True
        _proxy_pool = list(dict.fromkeys(lines))
        _proxy_index = 0
        if _proxy_pool:
            log.info(f"Loaded {len(_proxy_pool)} proxies into rotation pool.")

def get_next_proxy() -> Optional[Dict[str, str]]:
    """Get the next proxy from the pool in round-robin fashion."""
    global _proxy_index
    load_proxy_list()
    with _proxy_lock:
        if not _proxy_pool:
            return None
        proxy_url = _proxy_pool[_proxy_index % len(_proxy_pool)]
        _proxy_index += 1
        return {"http": proxy_url, "https": proxy_url}

class JSONFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        log_entry = {
            "timestamp": self.formatTime(record, self.datefmt or "%Y-%m-%dT%H:%M:%S"),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        if record.exc_info and record.exc_info[0]:
            log_entry["exception"] = self.formatException(record.exc_info)
        return json.dumps(log_entry)

LOG_FORMAT = os.environ.get("LOG_FORMAT", "text").lower()
if LOG_FORMAT == "json":
    _handler = logging.StreamHandler()
    _handler.setFormatter(JSONFormatter())
    logging.basicConfig(level=logging.INFO, handlers=[_handler])
else:
    logging.basicConfig(
        format="%(asctime)s [%(name)s] %(levelname)s: %(message)s",
        level=logging.INFO,
        datefmt="%Y-%m-%d %H:%M:%S",
    )
log = logging.getLogger("rotator")

rotation_lock = threading.Lock()
_http_server_started = False  # True when THIS process serves /rotate on :8001
active_flows_count = 0
flow_lock = threading.Lock()
_current_ip: Optional[str] = None
rotation_count = 0
FLOW_LEASE_DB_PATH = Path(os.environ.get("METRICS_DB_PATH", str(DEFAULT_DATA_DIR / "metrics.db")))

# Last rotation result. Only a verified change of the WARP egress IP is a
# success; "warp-cli connect returned 0" alone is not.
last_rotation: Dict[str, Any] = {
    "attempted_at": None,
    "finished_at": None,
    "success": None,
    "reason": None,
    "previous_ip": None,
    "new_ip": None,
    "attempts": 0,
    "error": None,
}
rotation_state_lock = threading.Lock()

_warp_snapshot_cache: Dict[str, Any] = {"at": 0.0, "data": None}
_warp_snapshot_lock = threading.Lock()


def _record_rotation(
    *,
    success: bool,
    reason: str,
    previous_ip: Optional[str],
    new_ip: Optional[str],
    attempts: int,
    error: Optional[str] = None,
) -> None:
    with rotation_state_lock:
        last_rotation.update(
            {
                "attempted_at": last_rotation.get("attempted_at"),
                "finished_at": time.time(),
                "success": success,
                "reason": reason,
                "previous_ip": previous_ip,
                "new_ip": new_ip,
                "attempts": attempts,
                "error": error,
            }
        )


def _mark_rotation_started(reason: str, previous_ip: Optional[str]) -> None:
    with rotation_state_lock:
        last_rotation.update(
            {
                "attempted_at": time.time(),
                "finished_at": None,
                "success": None,
                "reason": reason,
                "previous_ip": previous_ip,
                "new_ip": None,
                "attempts": 0,
                "error": None,
            }
        )


def get_warp_snapshot(force: bool = False) -> Dict[str, Any]:
    """Probe WARP state, IPv4/IPv6 egress and the Cloudflare trace.

    Cached briefly because the dashboard polls every 10s and every probe is
    an external request.
    """
    now = time.time()
    with _warp_snapshot_lock:
        cached = _warp_snapshot_cache.get("data")
        if (
            not force
            and cached is not None
            and now - float(_warp_snapshot_cache.get("at") or 0) < WARP_STATUS_CACHE_TTL
        ):
            return cached

        proxy = get_warp_proxies()
        trace = get_cloudflare_trace(proxy) if proxy else get_cloudflare_trace(None)
        proxy_mode = proxy is not None
        egress_ipv4 = get_public_ip(4, proxy=proxy) if proxy else None
        egress_ipv6 = get_warp_ipv6() if proxy else None
        cli_status = warp_cli_status()

        # The trace is the authoritative tunnel signal. If it is unreachable
        # we can still report the last measured address but not "healthy".
        warp_on = bool(trace and trace.get("warp") == "on")
        if egress_ipv4 is None and trace:
            trace_ip = trace.get("ip")
            if trace_ip and ":" not in trace_ip:
                egress_ipv4 = trace_ip

        snapshot = {
            "service": "online",
            "warp_cli_status": cli_status,
            "connected": cli_status == "connected",
            "proxy_mode": proxy_mode,
            "proxy_port": WARP_PROXY_PORT,
            "warp": "on" if warp_on else ("off" if trace else "unknown"),
            "tunnel_ok": warp_on,
            "egress_ipv4": egress_ipv4,
            "egress_ipv6": egress_ipv6,
            "colo": (trace or {}).get("colo"),
            "trace_ip": (trace or {}).get("ip"),
            "direct_egress_ipv4": get_public_ip(4),
            "probed_at": time.time(),
        }
        _warp_snapshot_cache["at"] = now
        _warp_snapshot_cache["data"] = snapshot
        return snapshot


def get_last_rotation() -> Dict[str, Any]:
    with rotation_state_lock:
        return dict(last_rotation)


def _invalidate_warp_snapshot() -> None:
    with _warp_snapshot_lock:
        _warp_snapshot_cache["at"] = 0.0
        _warp_snapshot_cache["data"] = None


# -----------------------------------------------------------------------------
# Helpers
# -----------------------------------------------------------------------------
def _rotator_authorized(expected: str, provided: Optional[str]) -> bool:
    """Constant-time token check; unset expected token means open access."""
    if not expected:
        return True
    return hmac.compare_digest(expected.encode(), (provided or "").encode())


def has_active_flow_leases() -> bool:
    """Read proxy-owned stream leases from the shared metrics database."""
    if not FLOW_LEASE_DB_PATH.exists():
        return False
    try:
        conn = sqlite3.connect(str(FLOW_LEASE_DB_PATH), timeout=5)
        try:
            conn.execute("DELETE FROM active_flow_leases WHERE expires_at <= ?", (time.time(),))
            row = conn.execute("SELECT 1 FROM active_flow_leases LIMIT 1").fetchone()
            conn.commit()  # persist the expiry cleanup (was rolled back on close)
            return row is not None
        finally:
            conn.close()
    except sqlite3.OperationalError as exc:
        # A missing leases table means no lease was ever acquired (older DBs
        # created before init_db added the table), not that a flow is active.
        # Blocking rotation forever in that case made native rotation a no-op.
        if "no such table" in str(exc).lower():
            return False
        log.warning("Unable to inspect active stream leases: %s", exc)
        return True


def get_warp_proxy_url() -> Optional[str]:
    """Return the local/remote WARP SOCKS5 URL, or None for direct egress."""
    if WARP_PROXY_URL:
        return WARP_PROXY_URL
    # Inside the rotator container the entrypoint owns the proxy listener;
    # report the expected URL even during a brief reconnect so health can
    # explain "WARP down" instead of silently probing the host adapter.
    # Skip the TCP probe here: opening and closing a socket produces
    # "Socks greeting failed" warnings in the WARP daemon.
    if Path("/.dockerenv").exists():
        return f"socks5h://127.0.0.1:{WARP_PROXY_PORT}"
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.settimeout(0.3)
            if sock.connect_ex(("127.0.0.1", WARP_PROXY_PORT)) == 0:
                return f"socks5h://127.0.0.1:{WARP_PROXY_PORT}"
    except OSError:
        pass
    return None


def _as_proxies(proxy: Optional[Dict[str, str]]) -> Optional[Dict[str, str]]:
    return proxy or None


def _extract_ip(text: str) -> Optional[str]:
    text = (text or "").strip()
    if not text:
        return None
    try:
        data = json.loads(text)
    except (TypeError, ValueError):
        return text.split()[0] if text.split() else None
    if isinstance(data, dict):
        ip = data.get("ip") or data.get("origin")
        if isinstance(ip, str) and ip:
            return ip.split(",")[0].strip()
    return None


def _get_text(
    url: str,
    proxy: Optional[Dict[str, str]] = None,
    timeout: float = 5.0,
    verify: bool = True,
) -> Optional[str]:
    """HTTP GET with optional proxy.

    When a proxy is requested it is never bypassed: a failed WARP lookup must
    return None, not the direct host IP, otherwise diagnostics would claim the
    tunnel is healthy while traffic leaks around it.
    """
    try:
        from curl_cffi import requests as cffi_requests

        resp = cffi_requests.get(
            url,
            impersonate="chrome124",
            timeout=timeout,
            proxies=_as_proxies(proxy),
            verify=verify,
        )
        if resp.status_code == 200:
            return resp.text
    except Exception:
        pass
    if proxy is not None or not verify:
        return None
    try:
        req = Request(url, headers={"User-Agent": "Mozilla/5.0"})
        with urlopen(req, timeout=timeout) as resp:
            if resp.status == 200:
                return resp.read().decode("utf-8", errors="replace")
    except Exception:
        pass
    return None


def get_public_ip(
    version: int = 4,
    proxy: Optional[Dict[str, str]] = None,
) -> Optional[str]:
    """Fetch the public IP for the given address family.

    ``proxy`` selects the egress path. Without it the container/host default
    route is measured (used for the host-vs-proxy leak check).
    """
    if version == 6:
        urls = [
            "https://api6.ipify.org?format=json",
            "https://ipv6.icanhazip.com",
        ]
    else:
        urls = [
            "https://api4.ipify.org?format=json",
            "https://api.ipify.org?format=json",
            "https://ipv4.icanhazip.com",
        ]
    for url in urls:
        text = _get_text(url, proxy=proxy, timeout=5)
        ip = _extract_ip(text) if text else None
        if ip:
            return ip
    return None


def get_cloudflare_trace(proxy: Optional[Dict[str, str]] = None) -> Optional[Dict[str, str]]:
    """Return the parsed cloudflare.com/cdn-cgi/trace document.

    The ``warp=on|off`` and ``colo=`` fields are the authoritative signal for
    whether a request actually traversed the WARP tunnel.
    """
    text = _get_text("https://www.cloudflare.com/cdn-cgi/trace", proxy=proxy, timeout=6)
    if not text:
        return None
    trace: Dict[str, str] = {}
    for line in text.splitlines():
        if "=" in line:
            key, _, value = line.partition("=")
            trace[key.strip()] = value.strip()
    return trace or None


def get_warp_proxies() -> Optional[Dict[str, str]]:
    url = get_warp_proxy_url()
    if not url:
        return None
    return {"http": url, "https": url}


def get_warp_ipv4() -> Optional[str]:
    proxy = get_warp_proxies()
    if proxy is None:
        return None
    return get_public_ip(4, proxy=proxy)


def get_warp_ipv6() -> Optional[str]:
    """Measure the WARP IPv6 egress.

    Docker's embedded DNS often has no AAAA records even when the tunnel is
    dual-stack. Cloudflare's IPv6 edge answers the trace endpoint on a
    well-known literal, so no DNS is needed; the certificate is for the IP
    literal, hence verification is disabled for this probe only.
    """
    proxy = get_warp_proxies()
    if proxy is None:
        return None
    for url in (
        "https://[2606:4700:4700::1111]/cdn-cgi/trace",
        "https://[2606:4700:4700::1001]/cdn-cgi/trace",
    ):
        text = _get_text(url, proxy=proxy, timeout=6, verify=False)
        if not text:
            continue
        trace = {}
        for line in text.splitlines():
            if "=" in line:
                key, _, value = line.partition("=")
                trace[key.strip()] = value.strip()
        ip = trace.get("ip")
        if ip and ":" in ip:
            return ip
    return get_public_ip(6, proxy=proxy)


def warp_cli_status() -> str:
    """Parse `warp-cli status` into connected/disconnected/unavailable."""
    warp_bin = get_warp_bin()
    if not (shutil.which(warp_bin) or os.path.exists(warp_bin)):
        return "unavailable"
    try:
        result = subprocess.run(
            [warp_bin, "--accept-tos", "status"],
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
    except Exception:
        return "unavailable"
    output = f"{result.stdout}\n{result.stderr}".lower()
    if "disconnected" in output or "unable to connect" in output:
        return "disconnected"
    if "connected" in output:
        return "connected"
    return "unknown"


def _wait_for_warp(timeout: int) -> Optional[Dict[str, str]]:
    """Poll the WARP trace until warp=on or the timeout expires."""
    proxy = get_warp_proxies()
    if proxy is None:
        return None
    deadline = time.time() + max(1, timeout)
    while time.time() < deadline:
        trace = get_cloudflare_trace(proxy)
        if trace and trace.get("warp") == "on":
            return trace
        time.sleep(1)
    return None


def _ensure_warp_proxy_mode() -> bool:
    """Switch warp-cli to SOCKS proxy mode on the known port."""
    warp_bin = get_warp_bin()
    if not (shutil.which(warp_bin) or os.path.exists(warp_bin)):
        return False
    ok = True
    for args in (
        ["mode", "proxy"],
        ["proxy", "port", str(WARP_PROXY_PORT)],
    ):
        try:
            result = subprocess.run(
                [warp_bin, "--accept-tos", *args],
                capture_output=True,
                text=True,
                timeout=10,
                check=False,
            )
            if result.returncode != 0:
                ok = False
                log.warning(
                    "warp-cli %s failed: %s",
                    " ".join(args),
                    (result.stderr or result.stdout).strip(),
                )
        except Exception as exc:
            ok = False
            log.warning("warp-cli %s failed: %s", " ".join(args), exc)
    return ok


def _has_warp_registration(warp_bin: str) -> bool:
    try:
        result = subprocess.run(
            [warp_bin, "--accept-tos", "registration", "show"],
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
    except Exception:
        return False
    output = f"{result.stdout}\n{result.stderr}".lower()
    if "missing registration" in output or "registrationinfo: none" in output:
        return False
    return result.returncode == 0 and bool(output.strip())


def _register_warp(warp_bin: str) -> bool:
    """Create a registration, retrying transient API failures.

    ``warp-cli registration delete`` invalidates the device at Cloudflare.
    A single failed ``registration new`` (transient API/rate-limit error)
    therefore leaves the tunnel unusable; retry with backoff instead of
    connecting without a registration.
    """
    for attempt in range(1, max(1, WARP_REGISTRATION_ATTEMPTS) + 1):
        try:
            result = subprocess.run(
                [warp_bin, "--accept-tos", "registration", "new"],
                capture_output=True,
                text=True,
                timeout=20,
                check=False,
            )
            if result.returncode == 0:
                return True
            error = (result.stderr or result.stdout).strip()
        except Exception as exc:
            error = str(exc)
        # An existing registration is usable (e.g. delete was a no-op).
        if _has_warp_registration(warp_bin):
            return True
        delay = min(2 ** attempt, 10)
        log.warning(
            "WARP registration attempt %d/%d failed: %s; retrying in %ss",
            attempt,
            WARP_REGISTRATION_ATTEMPTS,
            error,
            delay,
        )
        time.sleep(delay)
    return False


def _ensure_warp_connected() -> bool:
    """Recover a disconnected/missing registration and verify warp=on."""
    warp_bin = get_warp_bin()
    if not (shutil.which(warp_bin) or os.path.exists(warp_bin)):
        return False
    if not _has_warp_registration(warp_bin):
        if not _register_warp(warp_bin):
            return False
    _ensure_warp_proxy_mode()
    try:
        subprocess.run(
            [warp_bin, "--accept-tos", "connect"],
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
    except Exception:
        pass
    return bool(_wait_for_warp(WARP_RECONNECT_TIMEOUT))


def get_public_ip_via_proxy(proxy: Dict[str, str]) -> Optional[str]:
    """Fetches current public IP using a specific proxy."""
    from curl_cffi import requests
    try:
        resp = requests.get("https://api.ipify.org?format=json", impersonate="chrome124", timeout=10, proxies=proxy)
        if resp.status_code == 200:
            ip = resp.json().get("ip")
            if ip:
                return ip
    except Exception as exc:
        log.error("Proxy IP lookup via ipify failed: %s", exc)
    try:
        resp = requests.get("https://ifconfig.me/ip", impersonate="chrome124", timeout=10, proxies=proxy)
        if resp.status_code == 200:
            return resp.text.strip() or None
    except Exception as exc:
        log.error("Proxy IP lookup via ifconfig failed: %s", exc)
    return None


ip_history: List[Dict[str, Any]] = []

def get_ip_location(ip: str) -> Dict[str, str]:
    """Fetches country, flag emoji, and location details for a given IP."""
    if not ip:
        return {"country": "Unknown", "countryCode": "UN", "flag": "🌐"}
    try:
        from urllib.parse import quote
        safe_ip = quote(str(ip), safe="")
        from curl_cffi import requests
        resp = requests.get(f"http://ip-api.com/json/{safe_ip}", impersonate="chrome124", timeout=5)
        if resp.status_code == 200:
            data = resp.json()
            country_code = data.get("countryCode", "UN")
            # Generate flag emoji from country code
            flag = "".join(chr(127397 + ord(c)) for c in country_code) if len(country_code) == 2 else "🌐"
            return {
                "country": data.get("country", "Unknown"),
                "countryCode": country_code,
                "city": data.get("city", ""),
                "flag": flag
            }
    except Exception as exc:
        log.error("IP location lookup failed for %s: %s", ip, exc)
    return {"country": "Unknown", "countryCode": "UN", "flag": "🌐"}

def is_admin() -> bool:
    if os.name != "nt":
        return True
    try:
        return ctypes.windll.shell32.IsUserAnAdmin() != 0
    except Exception as exc:
        log.error("Admin privilege check failed: %s", exc)
        return False

def elevate() -> None:
    if os.name == "nt" and not is_admin():
        log.info("Requesting administrative privileges...")
        params = subprocess.list2cmdline(sys.argv)
        try:
            ctypes.windll.shell32.ShellExecuteW(None, "runas", sys.executable, params, None, 1)
        except Exception as e:
            log.error(f"Failed to elevate: {e}")
        sys.exit()

def get_warp_bin() -> str:
    path = shutil.which("warp-cli")
    if path:
        return path
    candidates = [
        r"C:\Program Files\Cloudflare\Cloudflare WARP\warp-cli.exe",
        r"C:\Program Files (x86)\Cloudflare\Cloudflare WARP\warp-cli.exe",
        "/usr/bin/warp-cli",
        "/usr/local/bin/warp-cli",
        "/bin/warp-cli",
    ]
    for candidate in candidates:
        if os.path.exists(candidate):
            return candidate
    return "warp-cli"

# -----------------------------------------------------------------------------
# WARP Controller with IP Verification & Auto-Recycle Trigger
# -----------------------------------------------------------------------------
def rotate_warp(reason: str = "Triggered") -> bool:
    global _current_ip, rotation_count
    # Non-blocking acquire: bail out instead of queueing a duplicate
    # rotation (also avoids self-deadlock via the /rotate fallback below,
    # which can POST back into this same process).
    if not rotation_lock.acquire(blocking=False):
        log.info("IP rotation already in progress; skipping duplicate request (%s).", reason)
        return False
    try:
        with flow_lock:
            if active_flows_count > 0 or has_active_flow_leases():
                log.info("IP rotation skipped — an active streaming flow lease is in progress.")
                return False

            warp_proxy = get_warp_proxies()
            old_ip = _current_ip or (
                get_public_ip(4, proxy=warp_proxy) if warp_proxy else get_public_ip(4)
            )
            _mark_rotation_started(reason, old_ip)
            log.info(
                "Initiating verified IP rotation... (Reason: %s | Current IP: %s | WARP proxy: %s)",
                reason,
                old_ip,
                "on" if warp_proxy else "off",
            )

            attempts = 0
            errors: List[str] = []

            # Local WARP CLI rotation (the only owner of the registration in
            # Docker). A connect that leaves the egress IP unchanged is a
            # failure, not a successful rotation.
            warp_bin = get_warp_bin()
            if shutil.which(warp_bin) or os.path.exists(warp_bin):
                max_attempts = max(1, WARP_ROTATION_ATTEMPTS)
                for attempt in range(1, max_attempts + 1):
                    attempts = attempt
                    try:
                        log.info("WARP rotation attempt %d/%d...", attempt, max_attempts)
                        subprocess.run([warp_bin, "--accept-tos", "disconnect"], capture_output=True, text=True, timeout=10, check=False)
                        time.sleep(1)

                        subprocess.run([warp_bin, "--accept-tos", "registration", "delete"], capture_output=True, text=True, timeout=10, check=False)
                        for _ in range(10):
                            time.sleep(0.3)
                            chk = subprocess.run([warp_bin, "--accept-tos", "registration", "show"], capture_output=True, text=True, check=False)
                            if "Missing registration" in chk.stderr or "Missing registration" in chk.stdout:
                                break
                        if not _register_warp(warp_bin):
                            errors.append("WARP re-registration failed; tunnel left disconnected")
                            log.error(
                                "WARP re-registration failed after %d attempts; "
                                "the recovery loop will keep trying.",
                                WARP_REGISTRATION_ATTEMPTS,
                            )
                            break
                        time.sleep(0.5)
                        # Proxy mode keeps the SOCKS listener available to the
                        # proxy-server container; tunnel mode would only help
                        # this container's own default route.
                        if not _ensure_warp_proxy_mode():
                            errors.append("could not enable WARP proxy mode")
                        res = subprocess.run([warp_bin, "--accept-tos", "connect"], capture_output=True, text=True, timeout=10, check=False)
                        if res.returncode != 0:
                            errors.append(
                                f"warp-cli connect failed: {(res.stderr or res.stdout).strip()[:200]}"
                            )
                            time.sleep(1)
                            continue

                        trace = _wait_for_warp(WARP_RECONNECT_TIMEOUT)
                        if not trace:
                            errors.append("WARP did not report warp=on after reconnect")
                            log.warning("Attempt %d: WARP tunnel did not come up with warp=on.", attempt)
                            continue

                        trace_ip = trace.get("ip") or ""
                        new_ip = trace_ip if trace_ip and ":" not in trace_ip else get_warp_ipv4()
                        if not new_ip:
                            errors.append("WARP connected but the egress IP could not be verified")
                            continue

                        ip_changed = bool(old_ip and new_ip != old_ip)
                        if ip_changed or not WARP_REQUIRE_IP_CHANGE:
                            _current_ip = new_ip
                            rotation_count += 1
                            loc = get_ip_location(new_ip)
                            _record_rotation(
                                success=True,
                                reason=reason,
                                previous_ip=old_ip,
                                new_ip=new_ip,
                                attempts=attempts,
                            )
                            _invalidate_warp_snapshot()

                            timestamp_str = time.strftime("%H:%M:%S", time.localtime())
                            ip_history.append({
                                "ip": new_ip,
                                "country": loc.get("country", "Unknown"),
                                "flag": loc.get("flag", "🌐"),
                                "timestamp": timestamp_str,
                                "reason": reason,
                            })
                            if len(ip_history) > 20:
                                ip_history.pop(0)

                            try:
                                if FLOW_LEASE_DB_PATH.exists():
                                    conn = sqlite3.connect(str(FLOW_LEASE_DB_PATH))
                                    try:
                                        conn.execute(
                                            "INSERT INTO ip_history (ip, country, city, flag) VALUES (?, ?, ?, ?)",
                                            (new_ip, loc.get("country", "Unknown"), loc.get("city", ""), loc.get("flag", "🌐")),
                                        )
                                        conn.commit()
                                    finally:
                                        conn.close()
                            except Exception as err:
                                log.error("Failed to write IP rotation to SQLite DB: %s", err)

                            log.info(
                                "WARP IP rotation verified! New IP: %s %s (%s) [warp=%s colo=%s] (Total Rotations: %d)",
                                new_ip,
                                loc.get("flag"),
                                loc.get("country"),
                                trace.get("warp"),
                                trace.get("colo"),
                                rotation_count,
                            )

                            if rotation_count >= AUTO_RECYCLE_THRESHOLD:
                                log.warning("Auto-recycle threshold reached (%d/%d). Triggering container refresh...", rotation_count, AUTO_RECYCLE_THRESHOLD)
                                trigger_container_recycle()

                            return True

                        if not old_ip:
                            errors.append(f"no previous IP to compare; WARP reported {new_ip}")
                        else:
                            errors.append(f"assigned IP stayed {new_ip}")
                        log.warning(
                            "Attempt %d: WARP connected (warp=%s) but egress IP stayed %s (was %s). "
                            "Cloudflare did not assign a different address; retrying fresh registration...",
                            attempt,
                            trace.get("warp"),
                            new_ip,
                            old_ip,
                        )
                    except FileNotFoundError:
                        log.error("Cloudflare WARP CLI ('%s') was not found. Please install Cloudflare WARP and add warp-cli to PATH.", warp_bin)
                        errors.append("warp-cli not found")
                        break
                    except Exception as e:
                        log.error("Error during WARP rotation attempt %d: %s", attempt, e)
                        errors.append(str(e))
                        time.sleep(1)
            else:
                log.warning(
                    "WARP CLI ('warp-cli') not found locally. Native rotation needs "
                    "Cloudflare WARP installed (free, no Docker): "
                    "https://www.cloudflare.com/products/warp/ — then restart from "
                    "an Administrator terminal. Trying a remote rotator service..."
                )
                errors.append("warp-cli not found")

            # Try the remote rotator service only if this process does not
            # serve /rotate itself. Inside the warp-rotator container the
            # hostnames below resolve to this same process.
            if not _http_server_started:
                rotator_endpoints = []
                for base in (
                    os.environ.get("WARP_ROTATOR_URL", "http://warp-rotator:8001"),
                    "http://127.0.0.1:8001",
                ):
                    url = base.rstrip("/") + "/rotate"
                    if url not in rotator_endpoints:
                        rotator_endpoints.append(url)
                for endpoint in rotator_endpoints:
                    try:
                        req = Request(endpoint, data=b"", headers={"User-Agent": "rotator-fallback"}, method="POST")
                        with urlopen(req, timeout=60) as resp:
                            if resp.status != 200:
                                continue
                            res_data = json.loads(resp.read().decode("utf-8"))
                            if res_data.get("status") == "success":
                                verified = res_data.get("verified_ip")
                                if verified and (verified != old_ip or not WARP_REQUIRE_IP_CHANGE):
                                    _current_ip = verified
                                    rotation_count += 1
                                    _record_rotation(
                                        success=True,
                                        reason=f"{reason} (remote rotator)",
                                        previous_ip=old_ip,
                                        new_ip=verified,
                                        attempts=attempts,
                                    )
                                    _invalidate_warp_snapshot()
                                    log.info("Rotation via remote rotator (%s) verified new IP: %s", endpoint, verified)
                                    return True
                                errors.append(
                                    f"remote rotator returned unchanged IP {verified or 'unknown'}"
                                )
                    except Exception as exc:
                        log.error("Remote rotator endpoint %s failed: %s", endpoint, exc)

            # Try proxy rotation as final fallback.
            log.warning("WARP and remote rotator unavailable. Attempting proxy rotation...")
            proxy = get_next_proxy()
            if proxy:
                new_ip = get_public_ip_via_proxy(proxy)
                if new_ip and (new_ip != old_ip or not WARP_REQUIRE_IP_CHANGE):
                    _current_ip = new_ip
                    rotation_count += 1
                    loc = get_ip_location(new_ip)
                    _record_rotation(
                        success=True,
                        reason=f"{reason} (via proxy)",
                        previous_ip=old_ip,
                        new_ip=new_ip,
                        attempts=attempts,
                    )
                    _invalidate_warp_snapshot()

                    timestamp_str = time.strftime("%H:%M:%S", time.localtime())
                    ip_history.append({
                        "ip": new_ip,
                        "country": loc.get("country", "Unknown"),
                        "flag": loc.get("flag", "🌐"),
                        "timestamp": timestamp_str,
                        "reason": f"{reason} (via proxy)",
                    })
                    if len(ip_history) > 20:
                        ip_history.pop(0)

                    log.info("Proxy IP rotation successful! New Verified IP: %s %s (%s) (Total Rotations: %d)", new_ip, loc.get("flag"), loc.get("country"), rotation_count)
                    return True
                errors.append(
                    "proxy rotation failed to provide a different IP"
                    if new_ip
                    else "proxy rotation could not verify an egress IP"
                )
                log.warning("Proxy rotation failed to provide a different IP.")
            else:
                errors.append("no proxies available for rotation")
                log.warning("No proxies available for rotation.")

            error_summary = "; ".join(errors[-3:]) or "all rotation methods failed"
            _record_rotation(
                success=False,
                reason=reason,
                previous_ip=old_ip,
                new_ip=None,
                attempts=attempts,
                error=error_summary,
            )
            _invalidate_warp_snapshot()
            log.error("All IP rotation methods failed (WARP, remote rotator, proxy): %s", error_summary)
            log.error(
                "No verified rotation path is available: install Cloudflare WARP "
                "(native, no Docker) and run as Administrator, add proxies to "
                "proxies.txt, or run the warp-rotator container via Docker. "
                "Current IP %s stays unchanged until then.",
                old_ip,
            )
            return False
    finally:
        rotation_lock.release()

def trigger_container_recycle():
    """Auto-recycle threshold reached.

    The historical implementation spawned a manager.py that does not exist
    in this repo/image, so it silently did nothing. Until a real recycle
    mechanism exists, just reset the counter and tell the operator.
    """
    global rotation_count
    rotation_count = 0
    log.warning(
        "AUTO_RECYCLE_THRESHOLD reached; no recycle mechanism is configured. "
        "Restart the rotator container manually if a fresh WARP registration is needed."
    )

def _probe_http(url: str, proxy: Optional[Dict[str, str]], timeout: float = 10) -> tuple:
    """GET through the WARP proxy; returns (status, headers, body)."""
    from curl_cffi import requests as cffi_requests

    resp = cffi_requests.get(
        url,
        impersonate="chrome124",
        timeout=timeout,
        proxies=_as_proxies(proxy),
        allow_redirects=True,
    )
    body = resp.text[:4096] if resp.text else ""
    return resp.status_code, dict(resp.headers or {}), body


# -----------------------------------------------------------------------------
# Background Monitors
# -----------------------------------------------------------------------------
def health_check_loop(endpoint: str, interval: int, initial_delay: int, max_retries: int, stop_event: threading.Event) -> None:
    log.info("Health check monitor started. Endpoint: %s (Interval: %ss, via WARP proxy: %s)", endpoint, interval, bool(get_warp_proxies()))
    retry_count = 0

    while not stop_event.is_set():
        # Recover a tunnel left disconnected by a failed re-registration
        # before reporting health errors forever.
        if not rotation_lock.locked() and warp_cli_status() != "connected":
            if _ensure_warp_connected():
                log.info("WARP recovery succeeded; tunnel is connected again.")
            else:
                log.warning("WARP recovery did not restore warp=on yet; will retry.")
        try:
            status, headers, body = _probe_http(endpoint, get_warp_proxies())
            if 200 <= status < 300:
                retry_count = 0
            elif status == 429:
                text = body.lower()
                quota = any(
                    token in text
                    for token in (
                        "freeusagelimiterror",
                        "insufficient_quota",
                        "usage limit",
                        "quota exceeded",
                        "budget exceeded",
                    )
                )
                retry_after_text = headers.get("retry-after") or headers.get("Retry-After")
                try:
                    retry_after = int(float(retry_after_text)) if retry_after_text else None
                except (TypeError, ValueError):
                    retry_after = None
                if quota:
                    retry_count += 1
                    if retry_count <= max_retries:
                        # Rotate immediately: the quota is per egress IP, so
                        # waiting for a Retry-After that refers to the old IP
                        # would only delay recovery.
                        rotate_warp(reason="Health check quota 429")
                        if retry_after is not None:
                            stop_event.wait(max(1, min(retry_after, 300)))
                    else:
                        log.error("Maximum retry attempts (%d) reached. Pausing health check for 30s.", max_retries)
                        stop_event.wait(30)
                        retry_count = 0
                else:
                    # A generic throttle is not an exhausted per-IP quota;
                    # rotating would only add churn. Honour Retry-After.
                    delay = retry_after if retry_after is not None else initial_delay
                    log.warning(
                        "Health check got rate_limit 429 (not a quota); waiting %ss without rotating.",
                        delay,
                    )
                    stop_event.wait(max(1, min(delay, 300)))
            else:
                # e.g. Cloudflare 403 challenge: surface it instead of
                # silently looping forever thinking everything is fine.
                log.warning("Health check endpoint returned HTTP %s; not rotating on non-429.", status)
        except Exception as e:
            log.debug("Health check error: %s", e)

        stop_event.wait(interval)

def periodic_rotation_loop(interval: int, stop_event: threading.Event) -> None:
    if interval <= 0:
        return

    log.info(f"Periodic IP rotator started. (Interval: {interval}s)")
    while not stop_event.is_set():
        if stop_event.wait(interval):
            break
        if has_active_flow_leases():
            log.info("Scheduled IP rotation deferred — an active streaming flow lease is in progress.")
            continue
        rotate_warp(reason="Scheduled Interval")

def start_rotator_http_server():
    """Starts a lightweight HTTP server inside warp-rotator container on port 8001 to handle remote rotate requests."""
    global _http_server_started
    try:
        from fastapi import FastAPI, Request
        from fastapi.responses import JSONResponse
        import uvicorn
        
        rotator_app = FastAPI()

        @rotator_app.get("/health")
        def http_health():
            # Liveness only: the process answers. Use /health/ready to gate
            # on the actual WARP tunnel.
            snapshot = get_warp_snapshot()
            return {
                "status": "healthy",
                "service": "warp-rotator",
                "current_ip": _current_ip,
                "rotations": rotation_count,
                "warp": snapshot.get("warp"),
                "last_rotation": get_last_rotation(),
            }

        @rotator_app.get("/health/ready")
        def http_health_ready():
            # Readiness: service answers AND traffic really traverses WARP.
            snapshot = get_warp_snapshot(force=True)
            ready = bool(snapshot.get("tunnel_ok") and snapshot.get("egress_ipv4"))
            return JSONResponse(
                status_code=200 if ready else 503,
                content={
                    "status": "ready" if ready else "not_ready",
                    "current_ip": _current_ip,
                    **snapshot,
                },
            )

        @rotator_app.post("/rotate")
        def http_rotate(request: Request):
            # If ROTATOR_TOKEN is configured, require it (the proxy sends it
            # as X-Rotator-Token). Unset = open, for trusted docker networks.
            expected = os.environ.get("ROTATOR_TOKEN", "").strip()
            if not _rotator_authorized(expected, request.headers.get("x-rotator-token")):
                return JSONResponse(status_code=403, content={"status": "forbidden"})
            success = rotate_warp(reason="Remote HTTP Dashboard Trigger")
            result = get_last_rotation()
            return {
                "status": "success" if success else "failed",
                "verified_ip": result.get("new_ip") or _current_ip,
                "previous_ip": result.get("previous_ip"),
                "last_rotation": result,
                "rotations": rotation_count,
            }

        @rotator_app.get("/status")
        def http_status():
            snapshot = get_warp_snapshot()
            return {
                "service": "warp-rotator",
                "current_ip": _current_ip,
                "rotations": rotation_count,
                "history": ip_history,
                "last_rotation": get_last_rotation(),
                **snapshot,
            }

        _http_server_started = True
        uvicorn.run(rotator_app, host=HOST, port=8001, log_level="warning")
    except Exception as e:
        log.error(f"Failed to start rotator HTTP listener: {e}")

def _cleanup_warp():
    warp_bin = get_warp_bin()
    if not shutil.which(warp_bin) and not os.path.exists(warp_bin):
        return
    log.info("Disconnecting WARP and cleaning up...")
    try:
        subprocess.run([warp_bin, "--accept-tos", "disconnect"], capture_output=True, text=True, timeout=10, check=False)
        subprocess.run([warp_bin, "--accept-tos", "registration", "delete"], capture_output=True, text=True, timeout=10, check=False)
    except Exception as e:
        log.warning(f"Error during WARP cleanup: {e}")
    log.info("WARP cleanup complete.")

def main() -> None:
    elevate()
    load_proxy_list()
    global _current_ip
    logger = log

    # Make sure the SOCKS listener exists before the proxy container starts
    # sending traffic, then wait for warp=on instead of assuming connect is
    # enough. Fall back to the direct probe only for logging/context.
    if not _ensure_warp_proxy_mode():
        logger.warning(
            "Could not switch warp-cli to proxy mode; WARP egress measurement "
            "will rely on WARP_PROXY_URL=%s.",
            WARP_PROXY_URL or "(unset)",
        )
    trace = _wait_for_warp(WARP_STARTUP_TIMEOUT)
    if trace:
        trace_ip = trace.get("ip") or ""
        _current_ip = trace_ip if trace_ip and ":" not in trace_ip else get_warp_ipv4()
    if not _current_ip:
        _current_ip = get_warp_ipv4()
    snapshot = get_warp_snapshot(force=True)
    logger.info(
        "Starting IP Rotator Node... WARP=%s colo=%s WARP IPv4=%s IPv6=%s direct IPv4=%s",
        snapshot.get("warp"),
        snapshot.get("colo"),
        snapshot.get("egress_ipv4"),
        snapshot.get("egress_ipv6"),
        snapshot.get("direct_egress_ipv4"),
    )

    stop_event = threading.Event()

    def _handle_signal(signum, frame):
        log.warning(f"Received signal {signum}, shutting down rotator...")
        stop_event.set()
        _cleanup_warp()
        sys.exit(0)

    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    health_thread = threading.Thread(target=health_check_loop, args=(CHECK_ENDPOINT, CHECK_INTERVAL, INITIAL_RETRY_DELAY, MAX_RETRIES, stop_event), daemon=True)
    periodic_thread = threading.Thread(target=periodic_rotation_loop, args=(PERIODIC_ROTATION_INTERVAL, stop_event), daemon=True)
    http_thread = threading.Thread(target=start_rotator_http_server, daemon=True)

    health_thread.start()
    periodic_thread.start()
    http_thread.start()

    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        log.info("Shutting down Rotator...")
        stop_event.set()
        _cleanup_warp()

if __name__ == "__main__":
    main()
