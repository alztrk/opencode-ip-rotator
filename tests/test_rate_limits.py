import json
import time
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import rotator
import services.upstream as upstream
from services.upstream import classify_upstream_429


class FakeResponse:
    def __init__(self, payload, retry_after=None):
        self._payload = payload
        self.headers = {"retry-after": retry_after} if retry_after else {}
        self.text = "rate limited"

    def json(self):
        return self._payload


class RateLimitClassificationTests(unittest.TestCase):
    def test_quota_preserves_retry_after(self):
        response = FakeResponse({"error": {"type": "FreeUsageLimitError", "message": "quota"}}, "3600")
        category, retry_after, payload = classify_upstream_429(response)
        self.assertEqual(category, "quota")
        self.assertEqual(retry_after, 3600)
        self.assertEqual(payload["error"]["type"], "FreeUsageLimitError")

    def test_general_rate_limit_is_not_misclassified_as_ip_block(self):
        response = FakeResponse({"error": {"type": "RateLimitError", "message": "slow down"}}, "60")
        category, retry_after, _ = classify_upstream_429(response)
        self.assertEqual(category, "rate_limit")
        self.assertEqual(retry_after, 60)

    def test_invalid_retry_after_is_ignored(self):
        response = FakeResponse({"error": {"type": "RateLimitError"}}, "not-a-number")
        _, retry_after, _ = classify_upstream_429(response)
        self.assertIsNone(retry_after)

    def test_unknown_error_type_uses_generic_rate_limit_category(self):
        response = FakeResponse({"error": {"type": "unknown_limit"}})
        category, _, _ = classify_upstream_429(response)
        self.assertEqual(category, "rate_limit")

    def test_string_or_null_error_does_not_crash_classification(self):
        # Regression: {"error": "..."} / {"error": null} used to raise
        # AttributeError before the session was closed (leak + 500).
        for payload in ({"error": "plain string"}, {"error": None}, {"error": 42}):
            category, _, _ = classify_upstream_429(FakeResponse(payload))
            self.assertEqual(category, "rate_limit")

    def test_quota_codes_and_text_classify_as_quota(self):
        # Mirrors upstream QUOTA_CODES / QUOTA_TEXT.
        for payload in (
            {"error": {"type": "insufficient_quota", "message": "x"}},
            {"error": {"type": "RateLimitError", "message": "usage limit reached"}},
            {"error": {"type": "BudgetLimitError", "message": "x"}},
        ):
            category, _, _ = classify_upstream_429(FakeResponse(payload))
            self.assertEqual(category, "quota", payload)
        # token_quota_exceeded is a throttle, not an account cap.
        category, _, _ = classify_upstream_429(
            FakeResponse({"error": {"type": "RateLimitError", "message": "token_quota_exceeded"}})
        )
        self.assertEqual(category, "rate_limit")

    def test_unknown_4xx_preserves_status_instead_of_502(self):
        from services.upstream import upstream_status_response

        class Resp:
            status_code = 400
            headers = {}
            text = "prompt is too long"
            content = None

            def json(self):
                return {"error": {"type": "invalid_request_error", "message": "prompt is too long"}}

        result = upstream_status_response(Resp(), "big-pickle")
        self.assertEqual(result.status_code, 400)

    def test_upstream_quota_response_preserves_safe_diagnostics(self):
        class Resp:
            status_code = 429
            headers = {
                "retry-after": "4352",
                "cf-ray": "test-ray-IST",
                "x-request-id": "test-request",
                "content-type": "application/json",
                "authorization": "must-not-forward",
            }
            text = ""
            content = None

            def json(self):
                return {
                    "error": {
                        "type": "FreeUsageLimitError",
                        "message": "Free usage limit reached.",
                    }
                }

        result = upstream.upstream_status_response(Resp(), "big-pickle")
        self.assertEqual(result.status_code, 429)
        self.assertEqual(result.headers["cf-ray"], "test-ray-IST")
        self.assertEqual(result.headers["x-request-id"], "test-request")
        self.assertEqual(result.headers["retry-after"], "4352")
        self.assertNotIn("authorization", result.headers)

    def test_retry_after_parsing_and_caps(self):
        from services.upstream import parse_retry_after

        self.assertEqual(parse_retry_after("60"), 60)
        self.assertEqual(parse_retry_after("999999999"), 24 * 3600)
        self.assertIsNone(parse_retry_after("not-a-date"))
        self.assertIsNone(parse_retry_after(None))

    def test_inc_metric_is_thread_safe(self):
        import threading

        from core.metrics import inc_metric, metrics

        before = metrics.get("total_requests", 0)

        def hammer():
            for _ in range(500):
                inc_metric("total_requests")

        threads = [threading.Thread(target=hammer) for _ in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(metrics["total_requests"] - before, 4000)

    def test_bumped_user_agent_increments_minor(self):
        import services.upstream as free_tier

        original = free_tier.OPENCODE_VERSION
        try:
            free_tier.OPENCODE_VERSION = "2.5.1"
            ua = free_tier._bumped_user_agent()
            self.assertIn("/2.6.0/", ua)
            self.assertTrue(ua.startswith("opencode/"))
        finally:
            free_tier.OPENCODE_VERSION = original

    def test_stream_executor_is_shared_singleton(self):
        import services.upstream as free_tier

        ex1 = free_tier._get_stream_executor()
        ex2 = free_tier._get_stream_executor()
        self.assertIs(ex1, ex2)

    def test_quota_tools_quartet_guaranteed(self):
        import services.upstream as free_tier

        body = {"messages": [{"role": "user", "content": "hi"}]}
        free_tier.apply_free_request_shape(body, "chat")
        names = {t["function"]["name"] for t in body["tools"]}
        self.assertEqual(names, {"shell", "glob", "grep", "read"})

    def test_missing_lease_table_does_not_block_rotation(self):
        # DBs created before active_flow_leases existed have no such table;
        # that must not be read as "a flow is active" (it blocked native
        # rotation forever - issue #6).
        with TemporaryDirectory() as directory:
            original_path = rotator.FLOW_LEASE_DB_PATH
            try:
                rotator.FLOW_LEASE_DB_PATH = Path(directory) / "metrics.db"
                self.assertFalse(rotator.has_active_flow_leases())
                connection = rotator.sqlite3.connect(str(rotator.FLOW_LEASE_DB_PATH))
                connection.execute("CREATE TABLE ip_history (id INTEGER)")
                connection.commit()
                connection.close()
                self.assertFalse(rotator.has_active_flow_leases())
                # A fresh lease blocks, an expired one does not.
                connection = rotator.sqlite3.connect(str(rotator.FLOW_LEASE_DB_PATH))
                connection.execute(
                    "CREATE TABLE active_flow_leases (id TEXT PRIMARY KEY, expires_at REAL NOT NULL)"
                )
                connection.execute(
                    "INSERT INTO active_flow_leases VALUES ('live', ?)", (time.time() + 60,)
                )
                connection.commit()
                connection.close()
                self.assertTrue(rotator.has_active_flow_leases())
            finally:
                rotator.FLOW_LEASE_DB_PATH = original_path

    def test_rotator_proxy_pool_is_not_cleared_after_load(self):
        # Regression: a dead `if False:` branch emptied the pool on every load.
        original = (
            rotator._proxy_pool,
            rotator._proxy_index,
            rotator.PROXY_LIST_ENV,
            rotator._last_proxy_mtimes,
            rotator._proxy_list_loaded,
        )
        try:
            rotator.PROXY_LIST_ENV = "http://proxy1:8080,http://proxy2:8080"
            rotator._proxy_pool, rotator._proxy_index = [], 0
            rotator._last_proxy_mtimes, rotator._proxy_list_loaded = {}, False
            rotator.load_proxy_list(force=True)
            self.assertEqual(len(rotator._proxy_pool), 2)
            self.assertEqual(
                rotator.get_next_proxy(),
                {"http": "http://proxy1:8080", "https": "http://proxy1:8080"},
            )
        finally:
            (
                rotator._proxy_pool,
                rotator._proxy_index,
                rotator.PROXY_LIST_ENV,
                rotator._last_proxy_mtimes,
                rotator._proxy_list_loaded,
            ) = original


class FakeHTTPResponse:
    def __init__(self, payload):
        self.status = 200
        self._payload = payload

    def read(self):
        return json.dumps(self._payload).encode("utf-8")

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False


class RotationTriggerTests(unittest.TestCase):
    def setUp(self):
        upstream._last_rotation_trigger_at = 0.0
        upstream._rotation_blocked_until = 0.0

    def tearDown(self):
        upstream._last_rotation_trigger_at = 0.0
        upstream._rotation_blocked_until = 0.0

    def test_trigger_posts_rotate_and_reports_success(self):
        with patch("urllib.request.urlopen", return_value=FakeHTTPResponse({"status": "success", "verified_ip": "1.2.3.4"})) as mock_open:
            self.assertTrue(upstream.trigger_ip_rotation())
            self.assertTrue(mock_open.call_args[0][0].full_url.endswith("/rotate"))

    def test_trigger_cooldown_suppresses_duplicate_calls(self):
        with patch("urllib.request.urlopen", return_value=FakeHTTPResponse({"status": "success"})) as mock_open:
            self.assertTrue(upstream.trigger_ip_rotation())
            calls = mock_open.call_count
            self.assertFalse(upstream.trigger_ip_rotation())
            self.assertEqual(mock_open.call_count, calls)

    def test_trigger_disabled_by_env(self):
        with patch.dict("os.environ", {"ROTATE_ON_429": "0"}), patch("urllib.request.urlopen") as mock_open:
            self.assertFalse(upstream.trigger_ip_rotation())
            mock_open.assert_not_called()

    def test_trigger_returns_false_when_rotator_unreachable(self):
        # HTTP endpoints down AND in-process fallback fails (mocked, so the
        # test never runs a real WARP rotation).
        with patch("urllib.request.urlopen", side_effect=OSError("refused")), patch(
            "rotator.rotate_warp", return_value=False
        ):
            self.assertFalse(upstream.trigger_ip_rotation())

    def test_failed_rotation_respects_cooldown_on_immediate_retry(self):
        with patch("urllib.request.urlopen", side_effect=OSError("refused")) as mock_open, patch(
            "rotator.rotate_warp", return_value=False
        ) as mock_rotate:
            self.assertFalse(upstream.trigger_ip_rotation())
            calls = mock_open.call_count
            self.assertFalse(upstream.trigger_ip_rotation())
            self.assertEqual(mock_open.call_count, calls)
            mock_rotate.assert_called_once()

    def test_trigger_falls_back_to_inprocess_rotation(self):
        with patch("urllib.request.urlopen", side_effect=OSError("refused")), patch(
            "rotator.rotate_warp", return_value=True
        ) as mock_rotate:
            self.assertTrue(upstream.trigger_ip_rotation())
            mock_rotate.assert_called_once()

    def test_failed_rotation_sets_failure_backoff(self):
        with patch("urllib.request.urlopen", side_effect=OSError("refused")), patch(
            "rotator.rotate_warp", return_value=False
        ) as mock_rotate:
            self.assertFalse(upstream.trigger_ip_rotation())
            self.assertFalse(upstream.trigger_ip_rotation())
            mock_rotate.assert_called_once()



class FlowLeaseDbTests(unittest.TestCase):
    def test_init_db_creates_lease_table_and_roundtrip(self):
        import core.db as db

        with TemporaryDirectory() as directory:
            original = db.METRICS_DB_PATH
            try:
                db.METRICS_DB_PATH = Path(directory) / "metrics.db"
                db.init_db()
                rows = db.db_fetchall(
                    "SELECT name FROM sqlite_master WHERE type='table' AND name='active_flow_leases'"
                )
                self.assertEqual(len(rows), 1)
                db.acquire_flow_lease("lease-1", 120)
                rows = db.db_fetchall("SELECT id FROM active_flow_leases")
                self.assertEqual(rows[0][0], "lease-1")
                db.release_flow_lease("lease-1")
                self.assertEqual(db.db_fetchall("SELECT id FROM active_flow_leases"), [])
            finally:
                db.METRICS_DB_PATH = original


class RotationVerificationTests(unittest.TestCase):
    def setUp(self):
        self._original = {
            "ip": rotator._current_ip,
            "count": rotator.rotation_count,
            "last": dict(rotator.last_rotation),
            "db": rotator.FLOW_LEASE_DB_PATH,
            "server": rotator._http_server_started,
        }
        rotator._current_ip = "1.2.3.4"
        rotator.rotation_count = 0
        rotator._http_server_started = False
        rotator.last_rotation.update(
            {
                "attempted_at": None,
                "finished_at": None,
                "success": None,
                "reason": None,
                "previous_ip": None,
                "new_ip": None,
                "attempts": 0,
                "error": None,
            }
        )

    def tearDown(self):
        rotator._current_ip = self._original["ip"]
        rotator.rotation_count = self._original["count"]
        rotator.last_rotation.clear()
        rotator.last_rotation.update(self._original["last"])
        rotator.FLOW_LEASE_DB_PATH = self._original["db"]
        rotator._http_server_started = self._original["server"]

    def _run_rotation(self, trace):
        class Completed:
            returncode = 0
            stdout = ""
            stderr = ""

        with TemporaryDirectory() as directory, patch(
            "rotator.get_warp_bin", return_value="warp-cli"
        ), patch("rotator.shutil.which", return_value="warp-cli"), patch(
            "rotator.subprocess.run", return_value=Completed()
        ), patch(
            "rotator._wait_for_warp", return_value=trace
        ), patch(
            "rotator._ensure_warp_proxy_mode", return_value=True
        ), patch(
            "rotator.get_warp_proxies", return_value={"https": "socks5h://warp"}
        ), patch(
            "rotator.get_warp_ipv4", return_value=trace.get("ip")
        ), patch(
            "rotator.get_public_ip", return_value="1.2.3.4"
        ), patch(
            "rotator.get_ip_location",
            return_value={"country": "X", "city": "Y", "flag": "🏳"},
        ), patch(
            "rotator.time.sleep"
        ), patch(
            "rotator.urlopen", side_effect=OSError("refused")
        ), patch(
            "rotator.get_next_proxy", return_value=None
        ):
            rotator.FLOW_LEASE_DB_PATH = Path(directory) / "missing.db"
            return rotator.rotate_warp(reason="test")

    def test_unchanged_ip_is_not_reported_as_success(self):
        success = self._run_rotation({"ip": "1.2.3.4", "warp": "on", "colo": "FRA"})
        self.assertFalse(success)
        self.assertEqual(rotator.rotation_count, 0)
        self.assertFalse(rotator.get_last_rotation()["success"])
        self.assertEqual(rotator.get_last_rotation()["previous_ip"], "1.2.3.4")
        self.assertIn("stayed", rotator.get_last_rotation()["error"])

    def test_changed_warp_ip_is_reported_as_success(self):
        success = self._run_rotation({"ip": "5.6.7.8", "warp": "on", "colo": "IST"})
        self.assertTrue(success)
        self.assertEqual(rotator.rotation_count, 1)
        self.assertEqual(rotator._current_ip, "5.6.7.8")
        self.assertTrue(rotator.get_last_rotation()["success"])
        self.assertEqual(rotator.get_last_rotation()["new_ip"], "5.6.7.8")

    def test_tunnel_down_does_not_satisfy_wait_for_warp(self):
        with patch(
            "rotator.get_warp_proxies", return_value={"https": "socks5h://warp"}
        ), patch(
            "rotator.get_cloudflare_trace", return_value={"ip": "5.6.7.8", "warp": "off"}
        ), patch(
            "rotator.time.sleep"
        ), patch(
            "rotator.time.time", side_effect=[0, 0, 0, 1]
        ):
            self.assertIsNone(rotator._wait_for_warp(1))

    def test_warp_ipv6_uses_literal_trace_without_dns(self):
        trace_text = "warp=on\nip=2a09:bac1:72a0:f00::3d6:6b\ncolo=IST\n"
        with patch(
            "rotator.get_warp_proxies", return_value={"https": "socks5h://warp"}
        ), patch("rotator._get_text", return_value=trace_text) as get_text:
            self.assertEqual(
                rotator.get_warp_ipv6(), "2a09:bac1:72a0:f00::3d6:6b"
            )
            self.assertIn("[2606:4700:4700::1111]", get_text.call_args[0][0])

class RotatorAuthTests(unittest.TestCase):
    def test_empty_expected_allows(self):
        self.assertTrue(rotator._rotator_authorized("", None))
        self.assertTrue(rotator._rotator_authorized("", "anything"))

    def test_matching_token_true(self):
        self.assertTrue(rotator._rotator_authorized("s3cret", "s3cret"))

    def test_mismatch_false(self):
        self.assertFalse(rotator._rotator_authorized("s3cret", "wrong"))
        self.assertFalse(rotator._rotator_authorized("s3cret", None))

    def test_non_ascii_safe(self):
        self.assertTrue(rotator._rotator_authorized("tøken-é", "tøken-é"))
        self.assertFalse(rotator._rotator_authorized("tøken-é", "tøken-e"))


if __name__ == "__main__":
    unittest.main()
