from __future__ import annotations

from unittest import TestCase
from unittest.mock import patch

from runtime.healthchecks import build_health_payload, check_broker_connection


class _FakeBrokerConnection:
    def __init__(self) -> None:
        self.ensure_calls = []

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def ensure_connection(self, *, max_retries):
        self.ensure_calls.append(max_retries)


class HealthcheckTests(TestCase):
    @patch.dict(
        "os.environ",
        {
            "TENARIE_CORE_BASE_URL": "https://tenant.example.com",
            "TENARIE_WORKER_API_TOKEN": "worker-token",
            "TENARIE_WORKER_ID": "worker-1",
            "TENARIE_WORKER_CAPABILITY_KEYS": "custom_api:get_json,custom_api:linear_steps",
        },
        clear=False,
    )
    def test_build_health_payload_returns_minimal_status_only(self):
        payload = build_health_payload()

        self.assertEqual(payload["status"], "ok")
        self.assertEqual(payload, {"status": "ok"})

    @patch("runtime.healthchecks.celery_app.connection_for_read")
    def test_check_broker_connection_uses_celery_connection(self, connection_factory):
        fake_connection = _FakeBrokerConnection()
        connection_factory.return_value = fake_connection

        check_broker_connection()

        connection_factory.assert_called_once_with()
        self.assertEqual(fake_connection.ensure_calls, [1])

    @patch("runtime.healthchecks.celery_app.connection_for_read")
    def test_check_broker_connection_raises_clear_error_when_transport_support_is_missing(
        self,
        connection_factory,
    ):
        connection_factory.side_effect = AttributeError("'NoneType' object has no attribute 'Redis'")

        with self.assertRaises(RuntimeError) as exc:
            check_broker_connection()

        self.assertIn("missing Redis broker support", str(exc.exception))
