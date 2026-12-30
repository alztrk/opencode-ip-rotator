import logging
import os
from pathlib import Path
import socket
import threading
from typing import Dict, List, Optional

from core.config import PROXY_LIST_FILE, WARP_PROXY_PORT

log = logging.getLogger("services.proxy_pool")
_proxy_pool: List[str] = []
_proxy_index = 0
_proxy_lock = threading.Lock()
_last_proxy_mtimes: Dict[Path, float] = {}
_proxy_list_loaded = False


def _normalize_proxy(line: str) -> str:
    line = line.strip()
    if line and "://" not in line:
        return f"http://{line}"
    return line


def load_proxy_list(force: bool = False) -> None:
    global _proxy_pool, _last_proxy_mtimes, _proxy_list_loaded
    with _proxy_lock:
        files_to_check = [PROXY_LIST_FILE]
        root_file = Path(__file__).resolve().parent.parent / "proxies.txt"
        if root_file != PROXY_LIST_FILE and root_file.exists():
            files_to_check.append(root_file)

        # Per-file mtime tracking: a single shared mtime made the cache
        # miss the second file and miss env-only changes on every call.
        changed = force or not _proxy_list_loaded
        current_mtimes: Dict[Path, float] = {}
        for p_file in files_to_check:
            if p_file.exists():
                try:
                    mtime = p_file.stat().st_mtime
                except OSError as exc:
                    log.error("Error stating proxy file %s: %s", p_file, exc)
                    continue
                current_mtimes[p_file] = mtime
                if _last_proxy_mtimes.get(p_file) != mtime:
                    changed = True
        if not changed:
            return

        proxies = []
        for p_file in files_to_check:
            if p_file.exists():
                try:
                    with open(p_file, "r", encoding="utf-8") as f:
                        for line in f:
                            line = line.strip()
                            if line and not line.startswith("#"):
                                proxies.append(_normalize_proxy(line))
                except Exception as e:
                    log.error("Error reading proxy file %s: %s", p_file, e)

        env_proxies = os.environ.get("PROXY_LIST", "").strip()
        if env_proxies:
            for p in env_proxies.split(","):
                p = p.strip()
                if p:
                    proxies.append(_normalize_proxy(p))

        _last_proxy_mtimes = current_mtimes
        _proxy_list_loaded = True
        _proxy_pool = list(dict.fromkeys(proxies))
        if _proxy_pool:
            log.info("Loaded %d proxies into outbound pool.", len(_proxy_pool))


def proxy_pool_size() -> int:
    load_proxy_list()
    with _proxy_lock:
        return len(_proxy_pool)


def _configured_fallback_proxy() -> Optional[str]:
    """Static outbound path used when the proxy pool is empty.

    ``CUSTOM_OUTBOUND_PROXY`` wins; otherwise an explicit ``WARP_PROXY_URL``
    (set by Docker Compose) is used so the proxy server egresses through the
    WARP tunnel instead of the host adapter.
    """
    custom_proxy = os.environ.get("CUSTOM_OUTBOUND_PROXY", "").strip()
    if custom_proxy:
        return custom_proxy
    from core.config import WARP_PROXY_URL

    return WARP_PROXY_URL or None


def _local_warp_proxy_url() -> Optional[str]:
    """Find a WARP SOCKS listener sharing this network namespace.

    Podman pods share localhost between containers. Docker Compose normally
    uses the explicit ``warp-rotator:40001`` relay instead, but probing here
    also supports a Podman pod without requiring a special container marker.
    """
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.settimeout(0.3)
            if sock.connect_ex(("127.0.0.1", WARP_PROXY_PORT)) == 0:
                return f"socks5h://127.0.0.1:{WARP_PROXY_PORT}"
    except OSError:
        pass
    return None


def get_diagnostic_proxy() -> Optional[Dict[str, str]]:
    """Return the egress path without advancing the round-robin index.

    Used by the dashboard/health probes; calling ``get_next_outbound_proxy``
    here would rotate the pool on every page refresh.
    """
    load_proxy_list()
    with _proxy_lock:
        if _proxy_pool:
            proxy_url = _proxy_pool[0]
            return {"http": proxy_url, "https": proxy_url}

    proxy_url = _configured_fallback_proxy()
    if proxy_url:
        return {"http": proxy_url, "https": proxy_url}

    local_warp_proxy = _local_warp_proxy_url()
    if local_warp_proxy:
        return {"http": local_warp_proxy, "https": local_warp_proxy}
    return None


def get_next_outbound_proxy() -> Optional[Dict[str, str]]:
    global _proxy_index
    load_proxy_list()
    with _proxy_lock:
        if _proxy_pool:
            proxy_url = _proxy_pool[_proxy_index % len(_proxy_pool)]
            _proxy_index += 1
            return {"http": proxy_url, "https": proxy_url}

    custom_proxy = _configured_fallback_proxy()
    if custom_proxy:
        return {"http": custom_proxy, "https": custom_proxy}

    local_warp_proxy = _local_warp_proxy_url()
    if local_warp_proxy:
        return {"http": local_warp_proxy, "https": local_warp_proxy}

    log.warning(
        "No outbound proxy configured; upstream request will egress via the "
        "host IP directly. Set proxies.txt / PROXY_LIST / "
        "CUSTOM_OUTBOUND_PROXY, or REQUIRE_OUTBOUND_PROXY=1 to fail closed."
    )
    return None
