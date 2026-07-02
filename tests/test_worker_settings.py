"""Regression coverage for worker runtime environment parsing."""

from __future__ import annotations

from unittest import TestCase
from unittest.mock import patch

from runtime.worker_settings import WorkerRuntimeSettings


class WorkerRuntimeSettingsTests(TestCase):
    """Cover the worker's control-plane base URL and env normalization rules."""

    @patch.dict(
        "os.environ",
        {
            "TENARIE_CORE_BASE_URL": "https://tenant.example.com",
            "TENARIE_WORKER_API_TOKEN": "worker-token",
            "TENARIE_WORKER_ID": "worker-1",
            "TENARIE_WORKER_CAPABILITY_KEYS": "custom_api:get_json",
        },
        clear=False,
    )
    def test_from_env_accepts_https_tenarie_base_url(self):
        settings = WorkerRuntimeSettings.from_env()

        self.assertEqual(settings.tenarie_core_base_url, "https://tenant.example.com")
        self.assertFalse(settings.allow_insecure_dev_core_transport)

    @patch.dict(
        "os.environ",
        {
            "DJANGO_DEBUG": "True",
            "TENARIE_ALLOW_INSECURE_DEV_CORE_TRANSPORT": "True",
            "TENARIE_CORE_BASE_URL": "http://127.0.0.1:8000",
            "TENARIE_WORKER_API_TOKEN": "worker-token",
            "TENARIE_WORKER_ID": "worker-1",
            "TENARIE_WORKER_CAPABILITY_KEYS": "custom_api:get_json",
        },
        clear=False,
    )
    def test_from_env_accepts_local_http_tenarie_base_url_in_debug_when_flagged(self):
        settings = WorkerRuntimeSettings.from_env()

        self.assertEqual(settings.tenarie_core_base_url, "http://127.0.0.1:8000")
        self.assertTrue(settings.allow_insecure_dev_core_transport)
        self.assertEqual(settings.insecure_dev_core_hosts, [])

    @patch.dict(
        "os.environ",
        {
            "DJANGO_DEBUG": "True",
            "TENARIE_ALLOW_INSECURE_DEV_CORE_TRANSPORT": "True",
            "TENARIE_INSECURE_DEV_CORE_HOSTS": "192.168.1.25,host.docker.internal",
            "TENARIE_CORE_BASE_URL": "http://192.168.1.25:8000",
            "TENARIE_WORKER_API_TOKEN": "worker-token",
            "TENARIE_WORKER_ID": "worker-1",
            "TENARIE_WORKER_CAPABILITY_KEYS": "custom_api:get_json",
        },
        clear=False,
    )
    def test_from_env_accepts_explicit_dev_http_ip_when_allowlisted(self):
        settings = WorkerRuntimeSettings.from_env()

        self.assertEqual(settings.tenarie_core_base_url, "http://192.168.1.25:8000")
        self.assertTrue(settings.allow_insecure_dev_core_transport)
        self.assertEqual(
            settings.insecure_dev_core_hosts,
            ["192.168.1.25", "host.docker.internal"],
        )

    @patch.dict(
        "os.environ",
        {
            "TENARIE_CORE_BASE_URL": "http://tenant.example.com",
            "TENARIE_WORKER_API_TOKEN": "worker-token",
            "TENARIE_WORKER_ID": "worker-1",
            "TENARIE_WORKER_CAPABILITY_KEYS": "custom_api:get_json",
        },
        clear=False,
    )
    def test_from_env_rejects_non_https_tenarie_base_url(self):
        with self.assertRaises(ValueError) as exc:
            WorkerRuntimeSettings.from_env()

        self.assertIn("https://", str(exc.exception))

    @patch.dict(
        "os.environ",
        {
            "DJANGO_DEBUG": "True",
            "TENARIE_ALLOW_INSECURE_DEV_CORE_TRANSPORT": "True",
            "TENARIE_CORE_BASE_URL": "http://tenant.example.com",
            "TENARIE_WORKER_API_TOKEN": "worker-token",
            "TENARIE_WORKER_ID": "worker-1",
            "TENARIE_WORKER_CAPABILITY_KEYS": "custom_api:get_json",
        },
        clear=False,
    )
    def test_from_env_rejects_remote_http_tenarie_base_url_even_in_debug(self):
        with self.assertRaises(ValueError) as exc:
            WorkerRuntimeSettings.from_env()

        self.assertIn("TENARIE_INSECURE_DEV_CORE_HOSTS", str(exc.exception))
