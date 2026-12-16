import unittest
from unittest.mock import patch

from fastapi.testclient import TestClient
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


