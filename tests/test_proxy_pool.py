from unittest.mock import patch

from services import proxy_pool


class _OpenSocket:
    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        return False

    def settimeout(self, timeout):
        self.timeout = timeout

    def connect_ex(self, address):
        self.address = address
        return 0


class TestLocalWarpProxy:
    def test_detects_warp_listener_on_shared_pod_loopback(self):
        fake_socket = _OpenSocket()
        with patch.object(proxy_pool, "load_proxy_list"), patch.object(
            proxy_pool, "_proxy_pool", []
        ), patch.object(
            proxy_pool, "_configured_fallback_proxy", return_value=None
        ), patch.object(
            proxy_pool.socket, "socket", return_value=fake_socket
        ):
            actual = proxy_pool.get_next_outbound_proxy()

        expected = f"socks5h://127.0.0.1:{proxy_pool.WARP_PROXY_PORT}"
        assert actual == {"http": expected, "https": expected}
        assert fake_socket.address == ("127.0.0.1", proxy_pool.WARP_PROXY_PORT)

    def test_diagnostics_use_the_shared_pod_warp_listener(self):
        fake_socket = _OpenSocket()
        with patch.object(proxy_pool, "load_proxy_list"), patch.object(
            proxy_pool, "_proxy_pool", []
        ), patch.object(
            proxy_pool, "_configured_fallback_proxy", return_value=None
        ), patch.object(
            proxy_pool.socket, "socket", return_value=fake_socket
        ):
            actual = proxy_pool.get_diagnostic_proxy()

        expected = f"socks5h://127.0.0.1:{proxy_pool.WARP_PROXY_PORT}"
        assert actual == {"http": expected, "https": expected}
