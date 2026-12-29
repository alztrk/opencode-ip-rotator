import asyncio
import unittest
from unittest.mock import AsyncMock, patch

from fastapi import HTTPException
from fastapi.testclient import TestClient
from starlette.requests import Request

from routes import system as system_routes
from routes.chat import _read_payload
from server import app


class RouteTests(unittest.TestCase):
    def setUp(self):
        self.client = TestClient(app)

    def test_health_check(self):
        resp = self.client.get("/health")
        self.assertEqual(resp.status_code, 200)
        data = resp.json()
        self.assertEqual(data["status"], "healthy")
        self.assertIn("discovered_models_count", data)

    def test_list_models_format(self):
        resp = self.client.get("/v1/models")
        self.assertEqual(resp.status_code, 200)
        data = resp.json()
        self.assertEqual(data["object"], "list")
        self.assertIsInstance(data["data"], list)

    def test_list_models_returns_all_upstream_model_fields(self):
        model = {
            "id": "big-pickle",
            "object": "model",
            "created": 1793661778,
            "owned_by": "opencode",
            "name": "Big Pickle",
            "type": "chat",
            "limit": {"context": 200000, "output": 32000},
            "capabilities": {"tools": {"supported": True}},
        }

        with patch("routes.models.get_discovered_models", return_value=[model]):
            resp = self.client.get("/v1/models")

        self.assertEqual(resp.status_code, 200)
        self.assertEqual(resp.json(), {"object": "list", "data": [model]})

    def test_chat_completions_requires_json(self):
        resp = self.client.post(
            "/v1/chat/completions",
            content="not-json",
            headers={"Content-Type": "application/json"},
        )
        self.assertEqual(resp.status_code, 400)

    def test_messages_requires_json(self):
        resp = self.client.post(
            "/v1/messages",
            content="not-json",
            headers={"Content-Type": "application/json"},
        )
        self.assertEqual(resp.status_code, 400)

    def test_responses_requires_json(self):
        resp = self.client.post(
            "/v1/responses",
            content="not-json",
            headers={"Content-Type": "application/json"},
        )
        self.assertEqual(resp.status_code, 400)

    def test_proxy_pool_normalization(self):
        from services.proxy_pool import _normalize_proxy
        self.assertEqual(_normalize_proxy("1.2.3.4:8080"), "http://1.2.3.4:8080")
        self.assertEqual(_normalize_proxy("http://1.2.3.4:8080"), "http://1.2.3.4:8080")
        self.assertEqual(_normalize_proxy("socks5://1.2.3.4:1080"), "socks5://1.2.3.4:1080")


class PayloadLimitTests(unittest.TestCase):
    def setUp(self):
        self.client = TestClient(app)

    def test_oversized_content_length_rejected(self):
        resp = self.client.post(
            "/v1/chat/completions",
            content=b"x" * 2_000_001,
            headers={"Content-Type": "application/json"},
        )
        self.assertEqual(resp.status_code, 413)

    def test_chunked_body_over_limit_rejected(self):
        chunks = (b"x" * 1000 for _ in range(2100))
        resp = self.client.post(
            "/v1/chat/completions",
            content=chunks,
            headers={"Content-Type": "application/json"},
        )
        self.assertEqual(resp.status_code, 413)

    def test_malformed_content_length_rejected(self):
        async def receive():
            return {"type": "http.request", "body": b"{}", "more_body": False}

        scope = {
            "type": "http",
            "http_version": "1.1",
            "method": "POST",
            "scheme": "http",
            "path": "/v1/chat/completions",
            "raw_path": b"/v1/chat/completions",
            "query_string": b"",
            "headers": [
                (b"content-length", b"abc"),
                (b"content-type", b"application/json"),
            ],
            "server": ("testserver", 80),
            "client": ("testclient", 50000),
        }
        request = Request(scope, receive)
        with self.assertRaises(HTTPException) as ctx:
            asyncio.run(_read_payload(request))
        self.assertEqual(ctx.exception.status_code, 400)

    def test_valid_json_still_accepted(self):
        with patch(
            "routes.chat.forward_upstream_request",
            new=AsyncMock(return_value={"ok": True}),
        ):
            resp = self.client.post(
                "/v1/chat/completions",
                json={"model": "big-pickle", "messages": []},
            )
        self.assertEqual(resp.status_code, 200)


class IpCacheTests(unittest.TestCase):
    def setUp(self):
        system_routes._ip_cache = None

    def tearDown(self):
        system_routes._ip_cache = None

    def test_lookup_cached_within_ttl(self):
        loc = {"country": "Testland", "countryCode": "TL"}
        with (
            patch("routes.system.get_public_ip", return_value="1.2.3.4") as ip_mock,
            patch("routes.system.get_ip_location", return_value=loc) as loc_mock,
            patch("routes.system._cache_clock", return_value=(1000.0, "boottime")),
        ):
            first = system_routes._get_ip_and_location()
            system_routes._get_ip_and_location()

        self.assertEqual(first, ("1.2.3.4", loc))
        self.assertEqual(ip_mock.call_count, 1)
        self.assertEqual(loc_mock.call_count, 1)

    def test_lookup_refreshed_after_ttl(self):
        with (
            patch("routes.system.get_public_ip", return_value="1.2.3.4") as ip_mock,
            patch("routes.system.get_ip_location", return_value={}),
            patch("routes.system._cache_clock") as clock_mock,
        ):
            clock_mock.return_value = (1000.0, "boottime")
            system_routes._get_ip_and_location()
            clock_mock.return_value = (1010.0, "boottime")
            system_routes._get_ip_and_location()
            self.assertEqual(ip_mock.call_count, 1)
            clock_mock.return_value = (1016.0, "boottime")
            system_routes._get_ip_and_location()
            self.assertEqual(ip_mock.call_count, 2)

    def test_clock_source_change_invalidates_cache(self):
        with (
            patch("routes.system.get_public_ip", return_value="1.2.3.4") as ip_mock,
            patch("routes.system.get_ip_location", return_value={}),
            patch("routes.system._cache_clock") as clock_mock,
        ):
            clock_mock.side_effect = [(1000.0, "boottime"), (500.0, "monotonic")]
            system_routes._get_ip_and_location()
            system_routes._get_ip_and_location()
            self.assertEqual(ip_mock.call_count, 2)
