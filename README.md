# OpenCode IP Rotator & Proxy Server

[![GitHub release](https://img.shields.io/github/v/release/alztrk/opencode-ip-rotator?style=flat-square&color=blue)](https://github.com/alztrk/opencode-ip-rotator)
[![Docker](https://img.shields.io/badge/docker-compose-blue.svg?style=flat-square&logo=docker)](https://github.com/alztrk/opencode-ip-rotator)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg?style=flat-square)](https://opensource.org/licenses/MIT)
[![Python 3.10+](https://img.shields.io/badge/python-3.10+-brightgreen.svg?style=flat-square&logo=python)](https://python.org)

A modular, lightweight proxy server for OpenCode's free inference tier. It handles upstream protocol requirements, TLS cipher matching, model auto-discovery, SSE streaming, and outbound IP rotation.

![OpenCode IP Rotator Dashboard Preview](docs/dashboard_preview.jpg)

---

## Features

- **OpenAI & Anthropic Compatible:** Exposes `/v1/chat/completions`, `/v1/messages`, and `/v1/models` for OpenCode, Claude clients, Cursor, or standard SDKs.
- **Protocol & TLS Compatibility:** Injects required OpenCode session headers and environment markers, and selects a measured upstream TLS profile from the OpenCode client version.
- **Dynamic Model Discovery:** Periodically checks OpenCode's catalog and automatically exposes all free models (including `big-pickle`) without manual configuration.
- **IP Rotation & Proxy Pool:** Rotates egress IPs via Cloudflare WARP or through a custom proxy pool defined in `proxies.txt`.
- **Verified Rotation:** A rotation is reported as successful only when the Cloudflare trace confirms `warp=on` *and* the public egress IP actually changed; unchanged IPs are recorded as failures.
- **Independent Network Diagnostics:** The dashboard reports the host IP, proxy egress IP, WARP IPv4/IPv6, tunnel state, and the last rotation result separately, and flags direct (non-WARP) egress.
- **Automatic OpenCode Limit Reset:** Watches for OpenCode free-tier usage limits (HTTP 429 / `FreeUsageLimitError`) and rotates your public IP via WARP the moment one is hit, giving you a fresh IP and a fresh free limit automatically. Generic throttles keep their `Retry-After` and do not trigger needless rotation.
- **Stream Safety:** Protects active SSE streaming sessions from IP rotation interruptions until generation completes.
- **Web Dashboard & Metrics:** Real-time web UI at `/dashboard` displaying token counts, verified public IP, active connections, and SQLite history.

---

## Project Structure

```
opencode-ip-rotator/
├── server.py              # FastAPI application entrypoint
├── rotator.py             # Cloudflare WARP IP rotation service
├── core/
│   ├── config.py          # Centralized configuration and timeouts
│   ├── db.py              # SQLite storage for IP history and token metrics
│   └── metrics.py         # In-memory and Prometheus metrics
├── routes/
│   ├── chat.py            # /v1/chat/completions, /v1/messages, /v1/responses
│   ├── models.py          # /v1/models catalog endpoint
│   └── system.py          # /health, /status, /metrics, /dashboard
├── services/
│   ├── discovery.py       # OpenCode free model auto-discovery
│   ├── proxy_pool.py      # Round-robin outbound proxy rotation
│   └── upstream.py        # OpenCode HTTP transport, TLS ciphers & stream handling
├── proxies.txt            # Optional list of custom outbound proxies
├── docker-compose.yml     # Multi-container Docker deployment
└── tests/                 # Automated unit and integration tests
```

---

## Quickstart

### Method 1: Docker (Recommended)

1. Clone and start the containers:
   ```bash
   docker compose up -d --build
   ```

2. Open the dashboard:
   Navigate to `http://localhost:8000/dashboard`

3. Stop the services:
   ```bash
   docker compose down
   ```

#### How Docker routing works

Sharing a Docker bridge network does **not** share an internet egress path.
The proxy container therefore does not rely on `WARP_ROTATOR_URL` for routing:
that URL only controls rotation.

Instead:

1. `warp-rotator` runs Cloudflare WARP in **proxy mode**. WARP exposes a
   SOCKS5 listener on loopback (`127.0.0.1:40000`).
2. The container entrypoint (`warp-entrypoint.sh`) relays that listener on
   port `40001` of the internal `rotator-net` network. It is not published to
   the host.
3. `proxy-server` sets
   `CUSTOM_OUTBOUND_PROXY=socks5h://warp-rotator:40001` and
   `REQUIRE_OUTBOUND_PROXY=1`, so every upstream request is sent through the
   WARP tunnel — or fails closed instead of silently using the host IP.
4. `proxy-server` joins `warp-rotator` only after its
   `/health/ready` probe confirms `warp=on`.

If you add proxies to `proxies.txt` or set `PROXY_LIST`, those take priority
over the WARP proxy for upstream requests.

`docker compose ps` exposes the result through two readiness checks:

```bash
curl http://127.0.0.1:8001/health/ready   # WARP tunnel + verified egress
curl http://127.0.0.1:8000/health/egress  # proxy egress is not direct
```

Both return HTTP 503 with the failing scope when traffic would bypass WARP.
This works on Windows Docker Desktop as long as the `warp-rotator` container
receives `privileged: true` and `/dev/net/tun` (already configured above).

#### Podman pods

Build both images from the same checkout. Avoid `docker.io/library/...` for
the proxy image; that refers to Docker Hub's official-image namespace:

```bash
podman build -f Dockerfile.warp -t localhost/opencode-ip-rotator-warp-rotator:latest .
podman build -f Dockerfile.proxy -t localhost/opencode-ip-rotator-proxy-server:latest .
```

Containers in one Podman pod share a network namespace. Configure the proxy
to use the WARP SOCKS listener on that shared loopback, and make it fail
closed rather than silently using direct egress:

```bash
-e WARP_ROTATOR_URL=http://127.0.0.1:8001 \
-e WARP_PROXY_URL=socks5h://127.0.0.1:40000 \
-e CUSTOM_OUTBOUND_PROXY=socks5h://127.0.0.1:40000 \
-e REQUIRE_OUTBOUND_PROXY=1
```

Mount the same `/app/data` volume into both containers so stream leases and
metrics are shared; keep the Cloudflare registration volume mounted only in
`warp-rotator`. Verify from the proxy container:

```bash
podman exec proxy-server curl -fsS http://127.0.0.1:8001/health/ready
podman exec proxy-server curl -fsS http://127.0.0.1:8000/health/egress
```

`/v1/models` only lists models; it does not rotate the IP or switch models.
Rotation happens on a quota 429 or an explicit `POST /rotate`.

### Method 2: Local Native Run (single command)

The quickest way to start everything (proxy server + WARP rotator + automatic
OpenCode limit reset) is with `uv`:

```bash
uv run --no-project main.py
```

`main.py` is self-contained (it declares its dependencies inline), so no
separate `pip install` or activated virtualenv is required. It starts:

* the FastAPI proxy server on `http://127.0.0.1:8000`,
* the Cloudflare WARP IP rotator (health checks, periodic rotation, remote
  rotate endpoint on port 8001),
* an **OpenCode free-tier limit watchdog** that automatically rotates your
  public IP the moment it detects you've hit your OpenCode usage limit
  (upstream HTTP 429 / `FreeUsageLimitError`). Because OpenCode limits its free
  tier per public IP, a fresh WARP IP gives you a fresh limit — effectively
  resetting your OpenCode limit automatically.

Open the dashboard at `http://localhost:8000/dashboard`.

Stop with `Ctrl+C`.

### Method 3: Local Native Run (separate processes)

1. Install dependencies:
   ```bash
   pip install -r requirements.txt
   ```

2. Start the proxy server:
   ```bash
   python server.py
   ```

3. (Optional) Run the Cloudflare WARP rotator if `warp-cli` is installed locally:
   ```bash
   python rotator.py
   ```

---

## Client Configuration

### OpenCode (`~/.config/opencode/opencode.jsonc`)

#### Modern Schema (`providers`)

Add the local proxy using the current OpenCode provider schema:

```jsonc
{
  "$schema": "https://opencode.ai/config.json",
  "providers": {
    "opencode-ip-rotator": {
      "name": "OpenCode IP Rotator",
      "package": "@opencode/ai/providers/openai-compatible",
      "settings": {
        "baseURL": "http://127.0.0.1:8000/v1"
      },
      "models": {
        "big-pickle": {
          "name": "Big Pickle"
        }
      }
    }
  }
}
```

#### Legacy Schema (`provider`)

For older OpenCode installations using the deprecated `@ai-sdk` schema:

```jsonc
{
  "provider": {
    "opencode-ip-rotator": {
      "npm": "@ai-sdk/openai-compatible",
      "options": {
        "baseURL": "http://127.0.0.1:8000/v1",
        "apiKey": "any"
      },
      "name": "OpenCode IP Rotator"
    }
  }
}
```

Or configure it as an Anthropic provider:

```jsonc
{
  "provider": {
    "my-anthropic-proxy": {
      "npm": "@ai-sdk/anthropic",
      "options": {
        "baseURL": "http://127.0.0.1:8000",
        "apiKey": "any"
      }
    }
  }
}
```

---

## Outbound Proxy Pool

If you have residential or datacenter proxies, you can route upstream requests through them:

1. Add your proxies to `data/proxies.txt` (one per line; override path with `PROXY_LIST_FILE`):
   ```text
   http://username:password@proxy1.example.com:8080
   socks5://proxy2.example.com:1080
   ```

   A root-level `proxies.txt` is also read as a fallback when running natively.
   This fallback does not work inside Docker: the proxy container mounts only `./data`.

2. Or set the `PROXY_LIST` environment variable:
   ```bash
   PROXY_LIST="http://proxy1:8080,socks5://proxy2:1080" docker compose up -d
   ```

Requests rotate across the pool in round-robin order.
The default file is `data/proxies.txt` (override it with `PROXY_LIST_FILE`).
Native runs also read a root-level `proxies.txt` as a fallback; Docker only
mounts `./data`, so put Docker proxy lists in `data/proxies.txt`.

---

## Endpoints

| Endpoint | Method | Description |
| :--- | :--- | :--- |
| `/v1/chat/completions` | `POST` | OpenAI-compatible chat completion (streaming and non-streaming) |
| `/v1/messages` | `POST` | Anthropic-compatible chat completion |
| `/v1/models` | `GET` | Currently active free models with their full OpenCode catalog metadata |
| `/dashboard` | `GET` | Web management dashboard |
| `/metrics` | `GET` | Public IP, token metrics, and operational stats (JSON) |
| `/health` | `GET` | Liveness probe (service availability only) |
| `/health/egress` | `GET` | Readiness probe: egress is not the direct host path (503 when it is) |

---

## Environment Variables

| Variable | Default | Description |
| :--- | :--- | :--- |
| `OPENCODE_ZEN_TARGET_BASE` | `https://opencode.ai/inference/openai/v1` | OpenAI-compatible upstream base URL |
| `OPENCODE_ANTHROPIC_URL` | `https://opencode.ai/inference/anthropic/v1/messages` | Anthropic-compatible upstream URL |
| `OPENCODE_MODELS_URL` | `https://opencode.ai/inference/v1/models` | Free-model catalog URL |
| `OPENCODE_CLIENT_NAME` | `cli` | Client identity name sent upstream |
| `OPENCODE_CLIENT_VERSION` | `2.5.1` | Client version sent upstream |
| `OPENCODE_CLIENT_CHANNEL` | `latest` | Client release channel sent upstream |
| `OPENCODE_FREE_WORKSPACE` | `/workspace` | Workspace marker injected into free-tier requests |
| `DEFAULT_MODEL` | `big-pickle` | Fallback model if omitted by the client |
| `OPENCODE_DEFAULT_MODEL` | `""` | Non-empty value overrides `DEFAULT_MODEL` |
| `MODEL_DISCOVERY_INTERVAL` | `300` | Interval in seconds to refresh free models |
| `STREAM_TIMEOUT` | `600` | Maximum timeout for upstream streaming requests |
| `STREAM_READ_WORKERS` | `8` | Thread pool size for streaming reads |
| `HOST` | `127.0.0.1` | Bind address for the proxy and rotator HTTP endpoints |
| `PORT` | `8000` | Port for the proxy server |
| `LOG_LEVEL` | `INFO` | Proxy server log level |
| `CORS_ALLOW_ORIGINS` | `""` | Comma-separated browser origins; empty disables cross-origin access |
| `METRICS_DB_PATH` | `data/metrics.db` | SQLite metrics DB path (Docker: `/app/data/metrics.db`) |
| `PROXY_LIST_FILE` | `data/proxies.txt` | Path to custom proxy pool file |
| `PROXY_LIST` | `""` | Comma-separated proxy URLs; read alongside proxy files |
| `CUSTOM_OUTBOUND_PROXY` | `""` | Single static outbound proxy URL |
| `WARP_ROTATOR_URL` | `http://warp-rotator:8001` | Internal URL for the WARP rotator control API (not an egress route) |
| `WARP_PROXY_URL` | `""` | SOCKS5 URL of the WARP listener (Docker Compose sets `socks5h://warp-rotator:40001`) |
| `WARP_PROXY_PORT` | `40000` | Loopback SOCKS5 port used by `warp-cli mode proxy` |
| `WARP_CHECK_ENDPOINT` | `https://opencode.ai` | Connectivity check URL through WARP |
| `WARP_CHECK_INTERVAL` | `15` | Seconds between WARP health checks |
| `WARP_ROTATION_INTERVAL` | `300` (Compose: `0`) | Periodic rotation seconds; `0` disables it. Compose disables periodic churn and rotates on demand instead |
| `WARP_RETRY_DELAY` | `3` | Base retry delay in seconds for WARP operations |
| `WARP_MAX_RETRIES` | `5` | Maximum retries for WARP operations |
| `WARP_REGISTRATION_ATTEMPTS` | `6` | Retries for `warp-cli registration new` after a transient Cloudflare API failure |
| `WARP_ROTATION_ATTEMPTS` | `2` | Fresh-registration attempts per rotation; each attempt briefly reconnects the tunnel |
| `WARP_REQUIRE_IP_CHANGE` | `1` | Only report a rotation as successful when the verified egress IP changed |
| `REQUIRE_OUTBOUND_PROXY` | `0` (Compose: `1`) | Fail closed with HTTP 502 instead of direct egress when no outbound proxy exists |
| `ROTATE_ON_429` | `1` | Trigger egress IP rotation and retry once on an upstream 429 (`0` disables) |
| `ROTATE_ON_429_COOLDOWN` | `30` | Minimum seconds between rotation triggers from upstream 429s |
| `ROTATE_ON_429_FAILURE_COOLDOWN` | `300` | Backoff after a rotation that did not verify a new IP (avoids tearing down WARP repeatedly) |
| `AUTO_RECYCLE_THRESHOLD` | `50` | Successful rotations before the counter resets and a warning is logged; does not recycle the container |
| `LOG_FORMAT` | `text` | Rotator log format (`text` or `json`) |
| `ROTATOR_TOKEN` | `""` | Shared secret for the rotator control endpoint; empty leaves it open, so configure a strong token in production |
| `LIMIT_WATCHDOG_INTERVAL` | `3` | Seconds between rate-limit counter polls in `main.py` |
| `PROXY_URL` | `http://127.0.0.1:8000` | Target URL for the `test.py` smoke test |
| `OPENCODE_CLIENT_VERSION` | auto (fallback: `2.6.7`) | Optional version override. When unset, the upstream request version is detected from `x-opencode-version` or an OpenCode `User-Agent`; the version selects the TLS profile |

TLS profiles follow the tagged OpenCode runtime history: Go 1.24 through
`v0.0.52`, Bun 1.2.x before `v0.15.0`, Bun 1.3.0–1.3.13 for
`v0.15.0–v1.15.4`, Bun 1.3.14 for `v1.15.5–v1.19.3`, Bun 1.4.2 for
`v2.0.0–v2.1.2`, and Bun 1.4.4 for `v1.19.4–v1.19.6` and `v2.1.3+`.
Probes found two JA3s in the early Bun family: `50027c67…` (Bun 1.2.x,
with padding) and `44f88fca…` (Bun 1.3.0–1.3.13, without padding). Both
include ECH extension `65037`, which the custom `curl_cffi` profile cannot
emit. The selector preserves the two version-specific variants and uses the
closest supported no-ECH profiles; BoringSSL may auto-add padding when ECH is
absent.

---

## Troubleshooting

### Proxy IP still matches the host IP in Docker

Check both readiness endpoints from the host:

```bash
curl -i http://127.0.0.1:8001/health/ready
curl -i http://127.0.0.1:8000/health/egress
```

* `proxy-server` must log `Loaded ... proxies` **or** use the WARP SOCKS
  fallback. If it logs `No outbound proxy configured`, the Compose
  environment was not applied.
* `WARP_PROXY_URL` must point at the relayed port (`40001` in Compose), while
  `warp-rotator` itself uses loopback `40000`.
* Do not publish or reuse port `40001` on the host.

### Rotation says “failed” or “IP stayed”

`warp-cli connect` succeeding only means the tunnel is up. Cloudflare may
assign the same egress address again. The rotator now verifies the address
through the tunnel and records `success: false` with the unchanged IP instead
of claiming a successful rotation. This is expected and visible in the
dashboard and in `last_rotation`.

### The database previously logged `no such column: city`

`init_db()` now runs an idempotent, transactional migration that adds the
missing `ip_history.city` column without deleting existing rows. Concurrent
container startup is serialized, so the proxy and rotator can both initialize
the shared database safely.

### HTTP 429 handling

* `FreeUsageLimitError` / quota responses are treated as a per-IP free-tier
  quota: the proxy rotates once and retries only after a verified IP change.
* Generic throttles (`RateLimitError`, token-per-minute limits) do **not**
  trigger rotation. Their `Retry-After` value is preserved on the response and
  the proxy stops retrying so the provider's limits are respected.
* Network failures return `upstream_connect_error` / HTTP 502, separate from
  quota errors.

Native runs bind `127.0.0.1` by default; set `HOST=0.0.0.0` for LAN access.

---

## External IP & Geo Lookups (Privacy)

Public IP and location display performs outbound requests to third-party services:

- Public IP lookup: `api.ipify.org` (ipify), `ifconfig.me`, `api4.my-ip.io`, `httpbin.org/ip`
- IP geolocation: `ip-api.com` (country, city, and flag for the displayed IP)

These hosts receive the queried IP address (the proxy's public egress IP, or a proxy IP) and may log requests. They are contacted when IP/location data is fetched (for example by the dashboard and `/metrics`). Disable or firewall these lookups if you do not want IP information sent to third parties.

---

## Testing

Install test dependencies, then run unit and integration tests:

```bash
pip install -r requirements.txt pytest httpx
pytest
```

Run end-to-end smoke tests against a live instance:

```bash
python test.py
```

---

## License

This project is licensed under the [MIT License](LICENSE).
