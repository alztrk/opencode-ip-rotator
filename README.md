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
- **Protocol & TLS Compatibility:** Injects required OpenCode session headers, environment markers, and matches OpenSSL TLS 1.2 ciphers expected by upstream Cloudflare gates.
- **Dynamic Model Discovery:** Periodically checks OpenCode's catalog and automatically exposes all free models (including `big-pickle`) without manual configuration.
- **IP Rotation & Proxy Pool:** Rotates egress IPs via Cloudflare WARP or through a custom proxy pool defined in `proxies.txt`.
- **Automatic OpenCode Limit Reset:** Watches for OpenCode free-tier usage limits (HTTP 429 / `FreeUsageLimitError`) and rotates your public IP via WARP the moment one is hit, giving you a fresh IP and a fresh free limit automatically.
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

---

## Endpoints

| Endpoint | Method | Description |
| :--- | :--- | :--- |
| `/v1/chat/completions` | `POST` | OpenAI-compatible chat completion (streaming and non-streaming) |
| `/v1/messages` | `POST` | Anthropic-compatible chat completion |
| `/v1/models` | `GET` | Currently active free models with their full OpenCode catalog metadata |
| `/dashboard` | `GET` | Web management dashboard |
| `/metrics` | `GET` | Public IP, token metrics, and operational stats (JSON) |
| `/health` | `GET` | Health check probe |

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
| `ROTATE_ON_429` | `1` | Trigger egress IP rotation and retry once on an upstream 429 (`0` disables) |
| `ROTATE_ON_429_COOLDOWN` | `30` | Minimum seconds between rotation triggers from upstream 429s |
| `HOST` | `127.0.0.1` | Bind address for the proxy and rotator HTTP endpoints |
| `PORT` | `8000` | Port for the proxy server |
| `LOG_LEVEL` | `INFO` | Proxy server log level |
| `CORS_ALLOW_ORIGINS` | `""` | Comma-separated browser origins; empty disables cross-origin access |
| `METRICS_DB_PATH` | `data/metrics.db` | SQLite metrics DB path (Docker: `/app/data/metrics.db`) |
| `PROXY_LIST_FILE` | `data/proxies.txt` | Path to custom proxy pool file |
| `PROXY_LIST` | `""` | Comma-separated proxy URLs; read alongside `proxies.txt` |
| `CUSTOM_OUTBOUND_PROXY` | `""` | Single static outbound proxy URL |
| `REQUIRE_OUTBOUND_PROXY` | `0` | Fail closed when no outbound proxy is available (`1`/`true`/`yes`) |
| `WARP_ROTATOR_URL` | `http://warp-rotator:8001` | Internal URL for the WARP rotator service |
| `WARP_CHECK_ENDPOINT` | `https://opencode.ai` | Connectivity check URL through WARP |
| `WARP_CHECK_INTERVAL` | `15` | Seconds between WARP health checks |
| `WARP_ROTATION_INTERVAL` | `300` | Seconds between periodic WARP rotations |
| `WARP_RETRY_DELAY` | `3` | Base retry delay in seconds for WARP operations |
| `WARP_MAX_RETRIES` | `5` | Maximum retries for WARP operations |
| `AUTO_RECYCLE_THRESHOLD` | `50` | Successful rotations before the rotator resets its counter and logs a warning (no automatic container recycle) |
| `LOG_FORMAT` | `text` | Rotator log format (`text` or `json`) |
| `ROTATOR_TOKEN` | `""` | Shared secret for the rotator HTTP control endpoint; empty = open access |
| `LIMIT_WATCHDOG_INTERVAL` | `3` | Seconds between rate-limit counter polls in `main.py` |
| `PROXY_URL` | `http://127.0.0.1:8000` | Target URL for the `test.py` smoke test |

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
