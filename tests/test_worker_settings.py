from __future__ import annotations

from unittest import TestCase
from unittest.mock import patch

from runtime.worker_settings import WorkerRuntimeSettings


class WorkerRuntimeSettingsTests(TestCase):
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
