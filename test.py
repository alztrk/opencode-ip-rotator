import json
import os
import sys
import time
from urllib.request import Request, urlopen
from urllib.error import HTTPError, URLError

PROXY_URL = os.environ.get("PROXY_URL", "http://127.0.0.1:8000").rstrip("/")

# Localized OS error text (e.g. Turkish WinError messages) may not be
# encodable in the console code page; never crash while printing it.
try:
    sys.stdout.reconfigure(errors="replace")
except Exception:
    pass

def log(msg, status="INFO"):
    print(f"[{status}] {msg}")

def check_server_reachable():
    """Fail fast with an actionable message if the proxy server isn't up.

    Without this, a refused connection surfaces as a raw WinError 10061
    on every endpoint and the run misleadingly ends with 'Completed!'.
    """
    log(f"Checking proxy server at {PROXY_URL} (GET /health)...")
    try:
        req = Request(f"{PROXY_URL}/health", headers={"User-Agent": "OpenCode-Tester/1.0"})
        with urlopen(req, timeout=5) as resp:
            if resp.status == 200:
                log("Server is reachable.", "OK")
                return True
    except Exception as e:
        log(f"FAILED to reach server at {PROXY_URL}: {e}", "ERROR")
        print()
        print("  The proxy server does not appear to be running. Start it first,")
        print("  in a separate terminal, from the project root:")
        print()
        print("      python server.py")
        print()
        print("  Then re-run:  python test.py")
        print()
        print(f"  If the server listens elsewhere, point this script at it:")
        print(f"      set PROXY_URL=http://127.0.0.1:<PORT>   (Windows cmd)")
        print(f"      $env:PROXY_URL='http://127.0.0.1:<PORT>' (PowerShell)")
        print()
    return False

def test_models_endpoint():
    log("Testing GET /v1/models (Dynamic Model Discovery)...")
    try:
        req = Request(f"{PROXY_URL}/v1/models", headers={"User-Agent": "OpenCode-Tester/1.0"})
        with urlopen(req, timeout=10) as resp:
            if resp.status == 200:
                data = json.loads(resp.read().decode("utf-8"))
                models = [m.get("id") for m in data.get("data", [])]
                log(f"SUCCESS: Fetched {len(models)} active model(s): {', '.join(models[:3])}...", "OK")
                return models
    except Exception as e:
        log(f"FAILED to fetch models: {e}", "ERROR")
        return []

LAST_METRICS = {}

def test_metrics_endpoint():
    log("Testing GET /metrics (Observability & Location Data)...")
    try:
        req = Request(f"{PROXY_URL}/metrics", headers={"User-Agent": "OpenCode-Tester/1.0"})
        with urlopen(req, timeout=10) as resp:
            if resp.status == 200:
                data = json.loads(resp.read().decode("utf-8"))
                LAST_METRICS.update(data)
                ip = data.get("verified_public_ip", "Unknown")
                loc = data.get("location", {})
                flag = loc.get("flag", "")
                country = loc.get("country", "")
                log(f"SUCCESS: Verified Public IP: {ip} ({country})", "OK")
                return True
    except Exception as e:
        log(f"FAILED to fetch metrics: {e}", "ERROR")
        return False

def test_completion_request(model_name):
    log(f"Testing POST /v1/chat/completions (Model: {model_name})...")
    payload = {
        "model": model_name,
        "messages": [{"role": "user", "content": "Say hello in 3 words."}],
        "stream": False
    }
    try:
        req = Request(
            f"{PROXY_URL}/v1/chat/completions",
            data=json.dumps(payload).encode("utf-8"),
            headers={"Content-Type": "application/json", "Authorization": "Bearer public"},
            method="POST"
        )
        with urlopen(req, timeout=30) as resp:
            if resp.status == 200:
                data = json.loads(resp.read().decode("utf-8"))
                content = data.get("choices", [{}])[0].get("message", {}).get("content", "")
                log(f"SUCCESS: Model Response -> '{content.strip()}'", "OK")
                return True
    except Exception as e:
        log(f"FAILED completion request: {e}", "ERROR")
        return False

def test_messages_endpoint(model_name):
    log(f"Testing POST /v1/messages (Anthropic format, Model: {model_name})...")
    payload = {
        "model": model_name,
        "messages": [{"role": "user", "content": "Say hello in 3 words."}],
        "stream": False,
        "max_tokens": 100,
    }
    try:
        req = Request(
            f"{PROXY_URL}/v1/messages",
            data=json.dumps(payload).encode("utf-8"),
            headers={
                "Content-Type": "application/json",
                "x-api-key": "public",
                "anthropic-version": "2023-06-01",
            },
            method="POST",
        )
        with urlopen(req, timeout=30) as resp:
            if resp.status == 200:
                data = json.loads(resp.read().decode("utf-8"))
                content = ""
                if "content" in data:
                    blocks = data["content"]
                    if blocks and isinstance(blocks, list):
                        content = blocks[0].get("text", "")
                log(f"SUCCESS: Anthropic Response -> '{content.strip()}'", "OK")
                return True
    except Exception as e:
        log(f"FAILED messages request: {e}", "ERROR")
        return False

def test_responses_endpoint(model_name):
    log(f"Testing POST /v1/responses (Responses API, Model: {model_name})...")
    payload = {
        "model": model_name,
        "input": "Say hello in 3 words.",
    }
    try:
        req = Request(
            f"{PROXY_URL}/v1/responses",
            data=json.dumps(payload).encode("utf-8"),
            headers={
                "Content-Type": "application/json",
                "Authorization": "Bearer public",
            },
            method="POST",
        )
        with urlopen(req, timeout=30) as resp:
            if resp.status == 200:
                data = json.loads(resp.read().decode("utf-8"))
                log(f"SUCCESS: Responses API got status 200", "OK")
                return True
    except Exception as e:
        log(f"FAILED responses request: {e}", "ERROR")
        return False

def test_streaming_completion(model_name):
    log(f"Testing POST /v1/chat/completions with stream=True (Model: {model_name})...")
    payload = {
        "model": model_name,
        "messages": [{"role": "user", "content": "Count from 1 to 5."}],
        "stream": True
    }
    try:
        req = Request(
            f"{PROXY_URL}/v1/chat/completions",
            data=json.dumps(payload).encode("utf-8"),
            headers={"Content-Type": "application/json", "Authorization": "Bearer public"},
            method="POST"
        )
        with urlopen(req, timeout=30) as resp:
            if resp.status == 200:
                chunks = 0
                for line in resp:
                    if line.strip():
                        chunks += 1
                log(f"SUCCESS: Stream completed cleanly with {chunks} stream data lines.", "OK")
                return True
    except Exception as e:
        log(f"FAILED streaming completion request: {e}", "ERROR")
        return False

def main():
    print("=" * 60)
    print("    OpenCode IP Rotator & Proxy Integration Test (test.py)")
    print("=" * 60)

    if not check_server_reachable():
        print("=" * 60)
        print(" Aborted: proxy server unreachable (see hint above).")
        print("=" * 60)
        sys.exit(1)

    models = test_models_endpoint()
    metrics_ok = test_metrics_endpoint()

    results = [bool(models), bool(metrics_ok)]
    if models:
        results.append(test_completion_request(models[0]))
        results.append(test_streaming_completion(models[0]))
        results.append(test_messages_endpoint(models[0]))
        results.append(test_responses_endpoint(models[0]))

    print("=" * 60)
    if all(results):
        print(" All Diagnostic Tests Completed! (all passed)")
        print("=" * 60)
    else:
        passed = sum(1 for r in results if r)
        print(f" Completed with failures: {passed}/{len(results)} checks passed.")
        if len(results) > 2 and not all(results[2:]):
            print()
            print("  NOTE: completion requests failing with HTTP 429 usually means the")
            print("  free-tier daily quota for your current egress IP is exhausted")
            print("  (quota is per public IP and resets at 00:00 UTC). The proxy can")
            print("  only recover by rotating the egress IP:")
            print("    - install Cloudflare WARP (free, native — no Docker needed)")
            print("      and run the server from an Administrator terminal, or")
            print("    - add outbound proxies to proxies.txt.")
            print("  (Toggling a public VPN usually does not help: shared VPN exit")
            print("   IPs have their daily quota exhausted by other users.)")
            print(f"  Current verified IP: {LAST_METRICS.get('verified_public_ip', 'Unknown')}"
                  f" | outbound proxies loaded: {LAST_METRICS.get('outbound_proxy_count', '?')}")
        print("=" * 60)
        sys.exit(1)

if __name__ == "__main__":
    main()
