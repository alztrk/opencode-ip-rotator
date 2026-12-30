import threading
import unittest
from unittest.mock import patch

import main


class ProxyThreadTests(unittest.TestCase):
    def test_runtime_error_is_logged_and_sets_stop_event(self):
        stop_event = threading.Event()
        with patch.object(main, "run_proxy_server", side_effect=RuntimeError("boom")):
            with self.assertLogs("opencode-ip-rotator", level="ERROR") as cm:
                main.run_proxy_server_thread(stop_event)
        self.assertIn("boom", "\n".join(cm.output))
        self.assertIn("failed", "\n".join(cm.output))
        self.assertTrue(stop_event.is_set())

    def test_system_exit_is_logged_and_sets_stop_event(self):
        stop_event = threading.Event()
        with patch.object(main, "run_proxy_server", side_effect=SystemExit(1)):
            with self.assertLogs("opencode-ip-rotator", level="ERROR") as cm:
                main.run_proxy_server_thread(stop_event)
        self.assertIn("failed", "\n".join(cm.output))
        self.assertTrue(stop_event.is_set())

    def test_runtime_error_sets_failure_event(self):
        stop_event = threading.Event()
        failure_event = threading.Event()
        with patch.object(main, "run_proxy_server", side_effect=RuntimeError("boom")):
            with self.assertLogs("opencode-ip-rotator", level="ERROR"):
                main.run_proxy_server_thread(stop_event, failure_event)
        self.assertTrue(stop_event.is_set())
        self.assertTrue(failure_event.is_set())

    def test_system_exit_sets_failure_event(self):
        stop_event = threading.Event()
        failure_event = threading.Event()
        with patch.object(main, "run_proxy_server", side_effect=SystemExit(1)):
            with self.assertLogs("opencode-ip-rotator", level="ERROR"):
                main.run_proxy_server_thread(stop_event, failure_event)
        self.assertTrue(stop_event.is_set())
        self.assertTrue(failure_event.is_set())

    def test_normal_exit_does_not_set_events(self):
        stop_event = threading.Event()
        with patch.object(main, "run_proxy_server", return_value=None):
            main.run_proxy_server_thread(stop_event)
        self.assertFalse(stop_event.is_set())

    def test_normal_exit_with_failure_event_leaves_it_unset(self):
        stop_event = threading.Event()
        failure_event = threading.Event()
        with patch.object(main, "run_proxy_server", return_value=None):
            main.run_proxy_server_thread(stop_event, failure_event)
        self.assertFalse(stop_event.is_set())
        self.assertFalse(failure_event.is_set())
