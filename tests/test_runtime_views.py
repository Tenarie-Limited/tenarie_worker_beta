from __future__ import annotations

import json
from unittest import TestCase
from unittest.mock import patch

from runtime.views import health_view


class RuntimeViewTests(TestCase):
    @patch("runtime.views.build_health_payload", return_value={"status": "ok"})
    def test_health_view_returns_minimal_payload(self, _mock_build_health_payload):
        response = health_view(None)

        self.assertEqual(response.status_code, 200)
        self.assertEqual(json.loads(response.content), {"status": "ok"})

    @patch("runtime.views.build_health_payload", side_effect=ValueError("bad env"))
    def test_health_view_hides_runtime_error_details(self, _mock_build_health_payload):
        response = health_view(None)

        self.assertEqual(response.status_code, 500)
        self.assertEqual(
            json.loads(response.content),
            {"status": "error", "message": "Healthcheck failed."},
        )
