import asyncio
import unittest
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace
from unittest.mock import Mock, patch

from curl_cffi import CurlHttpVersion

import services.upstream as upstream


class TLSProfileSelectionTests(unittest.TestCase):
    def test_release_boundaries_select_the_measured_runtime_family(self):
        cases = (
            ("0.0.52", upstream.GO_1_24_TLS_PROFILE),
            ("0.0.53", upstream.BUN_1_2_TLS_PROFILE),
            ("0.14.99", upstream.BUN_1_2_TLS_PROFILE),
            ("0.15.0", upstream.BUN_1_3_EARLY_TLS_PROFILE),
            ("1.15.4", upstream.BUN_1_3_EARLY_TLS_PROFILE),
            ("1.15.5", upstream.BUN_1_3_14_TLS_PROFILE),
            ("1.19.3", upstream.BUN_1_3_14_TLS_PROFILE),
            ("1.19.4", upstream.BUN_1_4_4_TLS_PROFILE),
            ("2.0.0", upstream.BUN_1_4_2_TLS_PROFILE),
            ("2.1.2", upstream.BUN_1_4_2_TLS_PROFILE),
            ("2.1.3", upstream.BUN_1_4_4_TLS_PROFILE),
            ("2.7.0", upstream.BUN_1_4_4_TLS_PROFILE),
        )
        for version, expected in cases:
            with self.subTest(version=version):
                self.assertIs(upstream.tls_profile_for_opencode_version(version), expected)

    def test_early_bun_observed_profiles_remain_distinct(self):
        self.assertIn("-43-21,", upstream.BUN_1_2_TLS_PROFILE.ja3)
        self.assertIn("-43,29-23-24,0", upstream.BUN_1_3_EARLY_TLS_PROFILE.ja3)

    def test_invalid_version_uses_configured_default_profile(self):
        with patch.object(upstream, "OPENCODE_VERSION", "1.15.5"):
            self.assertIs(
                upstream.tls_profile_for_opencode_version("not-a-version"),
                upstream.BUN_1_3_14_TLS_PROFILE,
            )

    def test_client_version_is_read_from_opencode_user_agent(self):
        request = SimpleNamespace(
            headers={
                "user-agent": "opencode/latest/2.1.2/cli",
            }
        )
        self.assertEqual(upstream.opencode_version_for_request(request), "2.1.2")

    def test_unrelated_or_invalid_user_agent_uses_default_version(self):
        request = SimpleNamespace(
            headers={"user-agent": "python-requests/2.31.0"}
        )
        with patch.object(upstream, "OPENCODE_VERSION", "1.15.5"):
            self.assertEqual(upstream.opencode_version_for_request(request), "1.15.5")

    def test_explicit_version_header_takes_priority_over_user_agent(self):
        request = SimpleNamespace(
            headers={
                "x-opencode-version": "v1.15.5",
                "user-agent": "opencode/latest/2.1.2/cli",
            }
        )
        self.assertEqual(upstream.opencode_version_for_request(request), "1.15.5")

    def test_detected_version_is_used_for_the_upstream_user_agent(self):
        request = SimpleNamespace(
            headers={"user-agent": "opencode/latest/1.15.5/cli"}
        )
        headers = upstream.build_upstream_headers(request, "chat")
        self.assertEqual(headers["User-Agent"], "opencode/latest/1.15.5/cli")

    def test_session_uses_selected_http_and_tls_fingerprint(self):
        with patch.object(upstream, "Session") as session_factory:
            upstream.create_upstream_session(opencode_version="2.1.2")

        kwargs = session_factory.call_args.kwargs
        self.assertEqual(kwargs["http_version"], CurlHttpVersion.V1_1)
        self.assertEqual(kwargs["ja3"], upstream.BUN_1_4_4_JA3)
        self.assertEqual(
            kwargs["extra_fp"]["tls_signature_algorithms"],
            list(upstream.BUN_CLASSIC_SIGNATURE_ALGORITHMS),
        )

    def test_go_profile_offers_http2_and_hybrid_key_share(self):
        with patch.object(upstream, "Session") as session_factory:
            upstream.create_upstream_session(opencode_version="0.0.52")

        kwargs = session_factory.call_args.kwargs
        self.assertEqual(kwargs["http_version"], CurlHttpVersion.V2TLS)
        self.assertEqual(kwargs["ja3"], upstream.GO_1_24_CURL_JA3)
        self.assertEqual(
            kwargs["extra_fp"]["tls_signature_algorithms"],
            list(upstream.GO_1_24_SIGNATURE_ALGORITHMS),
        )

    def test_go_transport_headers_are_http2_compatible(self):
        headers = upstream._opencode_transport_headers(
            {"User-Agent": "opencode/latest/0.0.52/cli"},
            "https://opencode.ai/inference/openai/v1/chat/completions",
            opencode_version="0.0.52",
        )
        self.assertEqual(headers["Accept-Encoding"], "gzip")
        self.assertNotIn("Connection", headers)

    def test_426_bump_can_select_a_new_tls_profile(self):
        bumped = upstream._bumped_user_agent("1.15.4")
        bumped_version = upstream._version_from_user_agent(bumped)
        self.assertEqual(bumped_version, "1.16.0")
        self.assertIs(
            upstream.tls_profile_for_opencode_version(bumped_version),
            upstream.BUN_1_3_14_TLS_PROFILE,
        )

    def test_forward_reselects_profile_for_426_retry(self):
        response_426 = SimpleNamespace(status_code=426, headers={}, close=Mock())
        response_ok = SimpleNamespace(status_code=200, headers={}, close=Mock())
        session_426 = SimpleNamespace(
            post=Mock(return_value=response_426),
            close=Mock(),
        )
        session_ok = SimpleNamespace(
            post=Mock(return_value=response_ok),
            close=Mock(),
        )
        request = SimpleNamespace(
            headers={"user-agent": "opencode/latest/1.15.4/cli"}
        )
        with (
            ThreadPoolExecutor(max_workers=1) as executor,
            patch.object(upstream, "get_discovered_models", return_value=[]),
            patch.object(upstream, "get_default_model", return_value="test-model"),
            patch.object(upstream, "get_next_outbound_proxy", return_value=None),
            patch.object(
                upstream,
                "create_upstream_session",
                side_effect=[session_426, session_ok],
            ) as session_factory,
            patch.object(upstream, "_get_stream_executor", return_value=executor),
            patch.object(upstream, "acquire_flow_lease", return_value=True),
            patch.object(upstream, "release_flow_lease"),
            patch.object(upstream, "record_usage"),
            patch.object(upstream, "inc_metric"),
            patch.object(upstream, "prom_requests_total"),
            patch.object(upstream, "prom_requests_success"),
            patch.object(upstream, "prom_request_duration"),
        ):
            result = asyncio.run(
                upstream.forward_upstream_request(
                    "chat",
                    "https://opencode.ai/inference/openai/v1/chat/completions",
                    {"model": "test-model"},
                    request,
                    collector_func=lambda _response, _model: {"choices": []},
                    client_wants_stream=False,
                )
            )

        self.assertEqual(result.status_code, 200)
        self.assertEqual(
            [
                call.kwargs["opencode_version"]
                for call in session_factory.call_args_list
            ],
            ["1.15.4", "1.16.0"],
        )
        self.assertEqual(
            session_ok.post.call_args.kwargs["headers"]["User-Agent"],
            "opencode/latest/1.16.0/cli",
        )


if __name__ == "__main__":
    unittest.main()
