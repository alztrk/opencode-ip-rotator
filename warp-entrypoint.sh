#!/bin/bash
set -u

WARP_PROXY_PORT="${WARP_PROXY_PORT:-40000}"
WARP_PROXY_PUBLIC_PORT="${WARP_PROXY_PUBLIC_PORT:-40001}"

log() { echo "[warp-entrypoint] $*"; }

service dbus start || true
warp-svc &
sleep 3

# Register once; an existing registration is fine after a container restart.
for _ in 1 2 3 4 5; do
    if warp-cli --accept-tos registration new; then
        break
    fi
    if warp-cli --accept-tos registration show >/dev/null 2>&1; then
        break
    fi
    sleep 2
done

# Proxy mode makes WARP expose a loopback SOCKS5 listener. The proxy-server
# container uses this instead of sharing a bridge and hoping the tunnel is
# shared too. Keep the mode explicit after every restart/re-registration.
warp-cli --accept-tos mode proxy || log "warning: could not set proxy mode"
warp-cli --accept-tos proxy port "${WARP_PROXY_PORT}" || log "warning: could not set proxy port"
warp-cli --accept-tos connect || log "warning: warp-cli connect failed"
sleep 3

# WARP binds 127.0.0.1 only. Relay the SOCKS listener on the Docker network so
# the proxy-server container can use it, while keeping it off the host.
socat "TCP-LISTEN:${WARP_PROXY_PUBLIC_PORT},fork,reuseaddr,bind=0.0.0.0" \
      "TCP:127.0.0.1:${WARP_PROXY_PORT}" &

exec python3 rotator.py
