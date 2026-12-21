# OpenCode IP Rotator & Proxy Server (Rust)

[![GitHub release](https://img.shields.io/github/v/release/ahmedtohamy1/opencode-ip-rotator-rust?style=flat-square&color=blue)](https://github.com/ahmedtohamy1/opencode-ip-rotator-rust)
[![Docker](https://img.shields.io/badge/docker-compose-blue.svg?style=flat-square&logo=docker)](https://github.com/ahmedtohamy1/opencode-ip-rotator-rust)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg?style=flat-square)](https://opensource.org/licenses/MIT)
[![Rust 1.89+](https://img.shields.io/badge/rust-1.89+-orange.svg?style=flat-square&logo=rust)](https://www.rust-lang.org)

A modular, lightweight proxy server and Cloudflare WARP IP rotator for OpenCode's
free inference tier, written in Rust. It handles upstream protocol requirements,
pinned TLS 1.2 compatibility, dynamic model discovery, SSE streaming/aggregation,
outbound proxy pools, and automatic IP rotation on free-tier usage limits.

This is a Rust port of the original Python project, preserving its HTTP API,
configuration variables, dashboard, rotation behavior, and test coverage.

![OpenCode IP Rotator Dashboard Preview](docs/dashboard_preview.jpg)

---

## Features

- **OpenAI, Anthropic & Responses compatible:** exposes `/v1/chat/completions`,
  `/v1/messages`, `/v1/responses`, and `/v1/models`.
- **Protocol & TLS compatibility:** injects OpenCode session/affinity/parent
  headers, environment markers, and the required tool set; pins HTTP/1.1 and
  TLS 1.2 with the ECDHE cipher suites expected by Cloudflare-fronted upstreams.
- **Dynamic model discovery:** periodically fetches OpenCode's catalog and
  exposes every free chat model with its full catalog metadata.
- **Automatic IP rotation:** rotates egress IPs through Cloudflare WARP, a
  remote rotator service, or a round-robin proxy pool. Upstream HTTP 429 /
  `FreeUsageLimitError` responses trigger rotation and a single retry.
- **Stream safety:** active SSE streams hold leases so rotation waits for
  in-flight generations to complete.
- **Dashboard & observability:** `/dashboard` web UI, JSON stats, Prometheus
  text exposition via `/metrics`, and SQLite persistence for IP history and
  per-model usage.

---

## Project Structure

```
opencode-ip-rotator/
├── Cargo.toml / Cargo.lock
├── src/
│   ├── main.rs          # CLI modes, logging, background tasks, shutdown
│   ├── lib.rs           # Library exports
│   ├── config.rs        # Environment-driven configuration
│   ├── context.rs       # Shared application context
│   ├── server.rs        # Axum routers, CORS, graceful serving
│   ├── discovery.rs     # Free model catalog discovery/filtering
│   ├── proxy_pool.rs    # Round-robin outbound proxy pool
│   ├── client.rs        # TLS-pinned, proxy-aware reqwest client factory
│   ├── rotator.rs       # WARP rotation, health checks, periodic rotation
│   ├── watchdog.rs      # Free-tier limit watchdog (all mode)
│   ├── db.rs            # SQLite IP history, leases and model usage
│   ├── metrics.rs       # Counters, histograms and Prometheus exposition
│   ├── routes/
│   │   ├── chat.rs      # /v1/chat/completions, /v1/messages, /v1/responses
│   │   ├── models.rs    # /v1/models
│   │   ├── system.rs    # /health, /status, /metrics, /dashboard*
│   │   └── rotator_http.rs  # Rotator control listener (/health, /status, /rotate)
│   ├── upstream/
│   │   ├── protocol.rs  # Session ids, headers, user agent
│   │   ├── shape.rs     # OpenCode free-tier request shaping
│   │   ├── errors.rs    # Error extraction/classification, Retry-After
│   │   ├── sse.rs       # SSE parsing and non-streaming aggregation
│   │   └── transport.rs # Forwarding, 429 rotation/retry, streaming pass-through
│   └── bin/smoke.rs     # Live integration smoke-test binary
├── templates/dashboard.html  # Embedded dashboard UI
├── docker/warp-entrypoint.sh # WARP container startup script
├── tests/               # Rust integration tests
├── Dockerfile.proxy     # Proxy server image
├── Dockerfile.warp      # WARP rotator image
└── docker-compose.yml   # Multi-container deployment
```

---

## Quickstart

### Requirements

- Rust 1.89+ (stable toolchain, Cargo)
- Optional: Cloudflare WARP (`warp-cli`) for native IP rotation
- Optional: Docker + Docker Compose for the container deployment

### Docker (recommended)

```bash
docker compose up -d --build
```

- Proxy server + dashboard: <http://localhost:8000/dashboard>
- Rotator control API: <http://127.0.0.1:8001/status>

The deployment runs two services: `proxy-server` (proxy + model discovery) and
`warp-rotator` (WARP client + rotator control listener). Stop with:

```bash
docker compose down
```

For Docker, place outbound proxies in `data/proxies.txt` on the host (mounted at
`/app/data/proxies.txt`) or set `PROXY_LIST` in the environment.

### Native single-command run

```bash
cargo run --release -- all
```

`all` is the default mode. It starts:

- the proxy server on `http://127.0.0.1:8000`,
- an in-process Cloudflare WARP rotator (health checks, periodic rotation and
  the port 8001 control listener), and
- the OpenCode free-tier limit watchdog that rotates your IP when a 429 /
  `FreeUsageLimitError` is detected.

Open the dashboard at <http://localhost:8000/dashboard> and stop with `Ctrl+C`.

Native WARP operations require administrator/root privileges. On Windows,
starting in `rotator` mode requests UAC elevation automatically
(`opencode-ip-rotator rotator`); for `all` mode, run from an Administrator
terminal if you want native WARP rotation. Without WARP or proxies, the proxy
still works and simply uses the host egress IP.

### Native separate processes

```bash
# Build once
cargo build --release --locked

# Terminal 1: proxy server + model discovery
./target/release/opencode-ip-rotator proxy

# Terminal 2 (optional, if warp-cli is installed): WARP rotator
./target/release/opencode-ip-rotator rotator
```

### CLI modes

```
opencode-ip-rotator [MODE] [OPTIONS]

Modes:
  all      Proxy server + WARP rotator + limit watchdog (default)
  proxy    Proxy server + model discovery only
  rotator  WARP rotator + health checks + control API only

Options:
  --mode <MODE>   Select run mode (all, proxy, rotator)
  -h, --help      Show help
  -V, --version   Show version
```

`--mode=proxy` is also accepted. Unknown options or modes exit with code 2.

---

## Client Configuration

### OpenCode (`~/.config/opencode/opencode.jsonc`)

Modern schema (`providers`):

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

Legacy schema (`provider`):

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

As an Anthropic provider:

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

Route upstream requests through residential, datacenter, or SOCKS5 proxies.

1. Add proxies to `proxies.txt` in the project root, or to `data/proxies.txt`,
   one per line (blank lines and `#` comments are ignored; entries without a
   scheme default to `http://`):

   ```text
   http://username:password@proxy1.example.com:8080
   socks5://proxy2.example.com:1080
   1.2.3.4:3128
   ```

2. Or set `PROXY_LIST`:

   ```bash
   PROXY_LIST="http://proxy1:8080,socks5://proxy2:1080" cargo run --release -- proxy
   ```

The pool is also hot-reloaded when file modification times change, and
requests rotate in round-robin order. `CUSTOM_OUTBOUND_PROXY` supplies a single
static proxy when the pool is empty; `REQUIRE_OUTBOUND_PROXY=1` returns HTTP
502 instead of falling back to the host's direct connection. On native hosts
(not Docker), the rotator can also use a local WARP proxy on `127.0.0.1:40000`
as a last-resort outbound proxy.

---

## Endpoints

### Proxy server (default port 8000)

| Endpoint | Method | Description |
| :--- | :--- | :--- |
| `/v1/chat/completions` | `POST` | OpenAI-compatible chat completions (streaming pass-through and non-streaming aggregation) |
| `/v1/messages` | `POST` | Anthropic-compatible messages API |
| `/v1/responses` | `POST` | OpenAI Responses API |
| `/v1/models` | `GET` | Active free models with full OpenCode catalog metadata |
| `/health` / `/status` | `GET` | Health probe with uptime and discovered model count |
| `/metrics` | `GET` | JSON operational metrics; Prometheus text when `Accept` includes `text/plain` or `openmetrics` |
| `/dashboard` | `GET` | Embedded web dashboard |
| `/dashboard/stats` | `GET` | JSON used by the dashboard (IP, location, usage, recent IPs) |

Requests to the completion endpoints must be JSON objects of at most 2 MB and
return FastAPI-style errors (`{"detail": "..."}`). Unknown paths return JSON
404 responses and unsupported methods return JSON 405 responses.

### Rotator control listener (default port 8001)

| Endpoint | Method | Description |
| :--- | :--- | :--- |
| `/health` | `GET` | Rotator health, current IP and rotation count |
| `/status` | `GET` | Current IP, rotation count and rotation history |
| `/rotate` | `POST` | Trigger a WARP rotation; requires `X-Rotator-Token` when `ROTATOR_TOKEN` is set (mismatch returns `403 {"status":"forbidden"}`) |

The proxy's 429 handler calls `/rotate` on `WARP_ROTATOR_URL` (and then
`http://127.0.0.1:8001`), forwarding `ROTATOR_TOKEN` when configured. If this
process itself serves the rotator listener (native `all`/`rotator` mode), the
metrics and dashboard endpoints fall back to local rotator state when the
configured URL is unreachable.

---

## Environment Variables

### Server & upstream

| Variable | Default | Description |
| :--- | :--- | :--- |
| `PORT` | `8000` | Proxy server listen port |
| `ROTATOR_PORT` | `8001` | Rotator control listener port |
| `OPENCODE_ZEN_TARGET_BASE` | `https://opencode.ai/inference/openai/v1` | Base URL for chat completions and responses upstreams |
| `OPENCODE_ANTHROPIC_URL` | `https://opencode.ai/inference/anthropic/v1/messages` | Anthropic messages upstream URL |
| `OPENCODE_MODELS_URL` | `https://opencode.ai/inference/v1/models` | Free model catalog URL |
| `OPENCODE_CLIENT_CHANNEL` | `latest` | OpenCode client channel in `User-Agent` |
| `OPENCODE_CLIENT_VERSION` | `2.5.1` | OpenCode client version in `User-Agent` (bumped for 426 retries) |
| `OPENCODE_CLIENT_NAME` | `cli` | OpenCode client name in `User-Agent` / `x-opencode-client` |
| `OPENCODE_FREE_WORKSPACE` | `/workspace` | Fallback workspace path in the env marker |
| `DEFAULT_MODEL` | `big-pickle` | Fallback model when the client omits or uses an unknown model |
| `OPENCODE_DEFAULT_MODEL` | `""` | Non-empty override that always wins as default model |
| `MODEL_DISCOVERY_INTERVAL` | `300` | Catalog refresh interval in seconds |
| `STREAM_TIMEOUT` | `600` | Upstream streaming read timeout in seconds |
| `METRICS_DB_PATH` | `data/metrics.db` (`/app/data/metrics.db` in Docker) | SQLite database path |
| `PROXY_LIST_FILE` | `data/proxies.txt` (`/app/data/proxies.txt` in Docker) | Outbound proxy list file |
| `PROXY_LIST` | `""` | Comma-separated outbound proxies added to the pool |
| `CUSTOM_OUTBOUND_PROXY` | `""` | Single fallback outbound proxy URL |
| `REQUIRE_OUTBOUND_PROXY` | `0` | Fail with HTTP 502 when no outbound proxy is available |
| `CORS_ALLOW_ORIGINS` | `""` | Comma-separated allowed origins; CORS layer disabled when empty |

### Rotation & observability

| Variable | Default | Description |
| :--- | :--- | :--- |
| `WARP_ROTATOR_URL` | `http://warp-rotator:8001` | Remote rotator base URL for rotation triggers and status |
| `ROTATOR_TOKEN` | `""` | Shared secret required on `/rotate` and sent by rotation triggers |
| `ROTATE_ON_429` | `1` | Rotate and retry once on upstream 429 (`0` disables) |
| `ROTATE_ON_429_COOLDOWN` | `30` | Minimum seconds between 429-triggered rotations |
| `WARP_CHECK_ENDPOINT` | `https://opencode.ai` | Endpoint probed by the health monitor |
| `WARP_CHECK_INTERVAL` | `15` | Health check interval in seconds |
| `WARP_ROTATION_INTERVAL` | `300` | Periodic rotation interval in seconds |
| `WARP_RETRY_DELAY` | `3` | Initial retry delay for health checks in seconds |
| `WARP_MAX_RETRIES` | `5` | Health check retries before marking WARP unhealthy |
| `AUTO_RECYCLE_THRESHOLD` | `50` | Rotation count threshold that triggers the recycle warning/reset |
| `LIMIT_WATCHDOG_INTERVAL` | `3` | Watchdog polling interval in seconds (`all` mode) |
| `LOG_LEVEL` | `INFO` | `TRACE`, `DEBUG`, `INFO`, `WARN`/`WARNING`, `ERROR`/`CRITICAL`/`FATAL` |
| `LOG_FORMAT` | text | Set to `json` for JSON log lines (flattened event fields, local time) |

Booleans accept `0`, `false`, `no`, `off`, or empty as false.

---

## Protocol & Transport Notes

- Upstream requests use HTTP/1.1 only with automatic decompression disabled so
  SSE bytes pass through untouched.
- TLS is pinned to TLS 1.2 using `rustls` with the `ring` provider and the ECDHE
  cipher suites from the original compatibility list. Static-RSA CBC suites from
  the original OpenSSL list are not supported by `rustls`; modern Cloudflare
  upstreams negotiate the ECDHE suites.
- Free-tier request shaping adds the environment marker system message, the
  required tool quartet (`bash`, `shell`, `glob`, `grep`, `read`, without
  duplicating existing tools), and forces streaming upstream. Non-streaming
  client requests are aggregated back into OpenAI chat, Anthropic message, or
  Responses API JSON.
- Session IDs use the `ses_` + 12 hex timestamp + 14 seeded base62 format and
  are validated before being forwarded; missing or invalid session/affinity
  IDs are generated fresh.
- Known upstream errors (`FreeTierError`, quota types/codes) are classified and
  returned with structured errors; unknown 4xx upstream errors preserve their
  status and body. `Retry-After` (delta seconds or HTTP-date) is parsed and
  capped at 24 hours.

---

## Testing

Run the unit/integration test suite:

```bash
cargo test
```

The suite covers session IDs and headers, request shaping, error and 429
classification, Retry-After parsing, SSE aggregation (chat, Anthropic,
Responses), model catalog filtering/fetching, SQLite leases/history/usage,
proxy pool behavior, rotation trigger cooldowns, and proxy/rotator HTTP routes.

Run the live smoke test against a running proxy:

```bash
# Terminal 1
cargo run --release -- proxy

# Terminal 2
cargo run --release --bin smoke-test
```

Set `PROXY_URL` to target another address (default `http://127.0.0.1:8000`).
The smoke test checks `/health`, `/v1/models`, `/metrics` and, when models are
available, chat completions (streaming and non-streaming), Anthropic messages
and Responses API requests.

---

## License

This project is licensed under the [MIT License](LICENSE).
