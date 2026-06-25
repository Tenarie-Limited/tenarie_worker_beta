from __future__ import annotations

from unittest import TestCase

from observability.redaction import (
    REDACTED_VALUE,
    sanitize_error_details,
    summarize_auth_payload,
    summarize_source_payload,
)


class RedactionHelperTests(TestCase):
    def test_summarize_source_payload_redacts_secret_material(self):
        summary = summarize_source_payload(
            {
                "capability_key": "custom_api:get_json",
                "connector_family": "custom_api",
                "base_url": "https://user:pass@api.example.com/path?token=secret",
                "request": {
                    "path": "/findings",
                    "query_params": {"status": "open", "token": "secret"},
                },
                "limits": {"timeout_seconds": 30, "max_response_bytes": 2048},
                "auth": {
                    "mode": "bearer_token",
                    "secret_backend": "environment",
                    "reference_key": "CONNECTOR_AUTH_PRIMARY",
                },
            }
        )

        self.assertEqual(summary["base_url"], "https://api.example.com")
        self.assertEqual(summary["request"]["query_param_keys"], ["status", "token"])
        self.assertEqual(summary["auth"]["reference_key"], "CONNECTOR_AUTH_PRIMARY")
        self.assertNotIn("bearer_token", summary["auth"])

    def test_summarize_auth_payload_redacts_api_key_header_mode(self):
        summary = summarize_auth_payload(
            {
                "mode": "api_key_header",
                "secret_backend": "environment",
                "reference_key": "CONNECTOR_AUTH_HEADER",
                "header_name": "X-API-Key",
            }
        )

        self.assertEqual(summary["reference_key"], "CONNECTOR_AUTH_HEADER")
        self.assertEqual(summary["header_name"], "X-API-Key")

    def test_summarize_auth_payload_redacts_api_key_query_mode(self):
        summary = summarize_auth_payload(
            {
                "mode": "api_key_query",
                "secret_backend": "environment",
                "reference_key": "CONNECTOR_AUTH_QUERY",
                "query_param_name": "api_key",
            }
        )

        self.assertEqual(summary["reference_key"], "CONNECTOR_AUTH_QUERY")
        self.assertEqual(summary["query_param_name"], "api_key")

    def test_summarize_auth_payload_redacts_basic_auth_mode(self):
        summary = summarize_auth_payload(
            {
                "mode": "basic_auth",
                "secret_backend": "environment",
                "reference_key": "CONNECTOR_AUTH_PASSWORD",
                "username": "api-user",
            }
        )

        self.assertEqual(summary["reference_key"], "CONNECTOR_AUTH_PASSWORD")
        self.assertEqual(summary["username"], "api-user")

    def test_sanitize_error_details_redacts_nested_sensitive_fields(self):
        sanitized = sanitize_error_details(
            {
                "api_key": "secret-1",
                "nested": {
                    "bearer_token": "secret-2",
                    "header_name": "X-API-Key",
                },
                "list_items": [{"token": "secret-3"}],
            }
        )

        self.assertEqual(sanitized["api_key"], REDACTED_VALUE)
        self.assertEqual(sanitized["nested"]["bearer_token"], REDACTED_VALUE)
        self.assertEqual(sanitized["nested"]["header_name"], "X-API-Key")
        self.assertEqual(sanitized["list_items"][0]["token"], REDACTED_VALUE)
