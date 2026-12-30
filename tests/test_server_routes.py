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

    def test_egress_readiness_rejects_direct_traffic(self):
        from routes.system import _egress_is_ready

        self.assertFalse(
            _egress_is_ready(
                {
                    "proxy_egress_ip": "31.223.62.214",
                    "outbound_kind": "none",
                    "direct_egress_detected": True,
                }
            )
        )
        self.assertFalse(
            _egress_is_ready(
                {
                    "proxy_egress_ip": "31.223.62.214",
                    "outbound_kind": "custom",
                    "direct_egress_detected": True,
                }
            )
        )

    def test_egress_readiness_requires_warp_match(self):
        from routes.system import _egress_is_ready

        self.assertFalse(
            _egress_is_ready(
                {
                    "proxy_egress_ip": "203.0.113.9",
                    "outbound_kind": "warp",
                    "direct_egress_detected": False,
                    "egress_matches_warp": False,
                    "proxy_egress_warp": "off",
                }
            )
        )
        self.assertTrue(
            _egress_is_ready(
                {
                    "proxy_egress_ip": "104.28.244.150",
                    "outbound_kind": "warp",
                    "direct_egress_detected": False,
                    "egress_matches_warp": True,
                    "proxy_egress_warp": "on",
                }
            )
        )

    def test_dashboard_stats_separates_network_scopes(self):
        diagnostics = {
            "host_ip": "31.223.62.214",
            "host_location": {"country": "Türkiye", "city": "Istanbul"},
            "proxy_egress_ip": "104.28.244.150",
            "proxy_egress_location": {"country": "Türkiye", "city": "Istanbul"},
            "proxy_egress_warp": "on",
            "outbound_proxy_configured": True,
            "outbound_kind": "warp",
            "direct_egress_detected": False,
            "egress_matches_warp": True,
            "warp": {
                "service": "online",
                "connected": True,
                "warp": "on",
                "tunnel_ok": True,
                "egress_ipv4": "104.28.244.150",
                "egress_ipv6": "2a09:bac1:72a0:f00::3d6:6b",
                "colo": "IST",
                "rotations": 3,
                "last_rotation": {"success": True, "new_ip": "104.28.244.150"},
            },
        }
        with patch("routes.system._get_network_diagnostics", return_value=diagnostics), patch(
            "routes.system.get_recent_ips", return_value=[]
        ), patch("routes.system.load_all_usage", return_value={}):
            resp = self.client.get("/dashboard/stats")

        self.assertEqual(resp.status_code, 200)
        data = resp.json()
        self.assertEqual(data["verified_ip"], "104.28.244.150")
        self.assertEqual(data["host_ip"], "31.223.62.214")
        self.assertEqual(data["warp_reported_ip"], "104.28.244.150")
        self.assertEqual(data["rotation_count"], 3)
        self.assertFalse(data["network"]["direct_egress_detected"])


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


class DiagnosticsCacheTests(unittest.TestCase):
    def setUp(self):
        system_routes._diagnostics_cache.update({"at": 0.0, "clock": None, "data": None})

    def tearDown(self):
        system_routes._diagnostics_cache.update({"at": 0.0, "clock": None, "data": None})

    def test_lookup_cached_within_ttl(self):
        with (
            patch(
                "routes.system._collect_network_diagnostics",
                return_value={"probe": 1},
            ) as collect_mock,
            patch(
                "routes.system._cache_clock",
                side_effect=[
                    (1000.0, "boottime"),
                    (1000.0, "boottime"),
                    (1005.0, "boottime"),
                ],
            ),
        ):
            first = system_routes._get_network_diagnostics()
            second = system_routes._get_network_diagnostics()

        self.assertEqual(first, {"probe": 1})
        self.assertEqual(second, first)
        self.assertEqual(collect_mock.call_count, 1)

    def test_lookup_refreshed_after_ttl(self):
        with (
            patch(
                "routes.system._collect_network_diagnostics",
                side_effect=[{"probe": 1}, {"probe": 2}],
            ) as collect_mock,
            patch(
                "routes.system._cache_clock",
                side_effect=[
                    (1000.0, "boottime"),
                    (1000.0, "boottime"),
                    (1009.0, "boottime"),
                    (1011.0, "boottime"),
                    (1011.0, "boottime"),
                ],
            ),
        ):
            system_routes._get_network_diagnostics()
            cached = system_routes._get_network_diagnostics()
            refreshed = system_routes._get_network_diagnostics()

        self.assertEqual(cached, {"probe": 1})
        self.assertEqual(refreshed, {"probe": 2})
        self.assertEqual(collect_mock.call_count, 2)

    def test_clock_source_change_invalidates_cache(self):
        with (
            patch(
                "routes.system._collect_network_diagnostics",
                side_effect=[{"probe": 1}, {"probe": 2}],
            ) as collect_mock,
            patch(
                "routes.system._cache_clock",
                side_effect=[
                    (1000.0, "boottime"),
                    (1000.0, "boottime"),
                    (500.0, "monotonic"),
                    (500.0, "monotonic"),
                ],
            ),
        ):
            system_routes._get_network_diagnostics()
            refreshed = system_routes._get_network_diagnostics()

        self.assertEqual(refreshed, {"probe": 2})
        self.assertEqual(collect_mock.call_count, 2)

    def test_clock_rollback_does_not_keep_cache_fresh(self):
        with (
            patch(
                "routes.system._collect_network_diagnostics",
                side_effect=[{"probe": 1}, {"probe": 2}],
            ) as collect_mock,
            patch(
                "routes.system._cache_clock",
                side_effect=[
                    (1000.0, "monotonic"),
                    (1000.0, "monotonic"),
                    (900.0, "monotonic"),
                    (900.0, "monotonic"),
                ],
            ),
        ):
            system_routes._get_network_diagnostics()
            refreshed = system_routes._get_network_diagnostics()

        self.assertEqual(refreshed, {"probe": 2})
        self.assertEqual(collect_mock.call_count, 2)
