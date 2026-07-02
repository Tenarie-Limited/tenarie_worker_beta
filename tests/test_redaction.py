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
                    "strategy": "static_bearer",
                    "secret_backend": "environment",
                    "secret_bindings": {"token": "CONNECTOR_AUTH_PRIMARY"},
                    "public_config": {},
                },
            }
        )

        self.assertEqual(summary["base_url"], "https://api.example.com")
        self.assertEqual(summary["request"]["query_param_keys"], ["status", "token"])
        self.assertEqual(summary["auth"]["strategy"], "static_bearer")
        self.assertEqual(summary["auth"]["secret_binding_keys"], ["token"])
        self.assertNotIn("secret_bindings", summary["auth"])

    def test_summarize_auth_payload_redacts_api_key_header_mode(self):
        summary = summarize_auth_payload(
            {
                "strategy": "static_header",
                "secret_backend": "environment",
                "secret_bindings": {"secret": "CONNECTOR_AUTH_HEADER"},
                "public_config": {"header_name": "X-API-Key"},
            }
        )

        self.assertEqual(summary["secret_binding_keys"], ["secret"])
        self.assertEqual(summary["public_config"]["header_name"], "X-API-Key")

    def test_summarize_auth_payload_redacts_api_key_query_mode(self):
        summary = summarize_auth_payload(
            {
                "strategy": "static_query",
                "secret_backend": "environment",
                "secret_bindings": {"secret": "CONNECTOR_AUTH_QUERY"},
                "public_config": {"query_param_name": "api_key"},
            }
        )

        self.assertEqual(summary["secret_binding_keys"], ["secret"])
        self.assertEqual(summary["public_config"]["query_param_name"], "api_key")

    def test_summarize_auth_payload_redacts_basic_auth_mode(self):
        summary = summarize_auth_payload(
            {
                "strategy": "basic_auth",
                "secret_backend": "environment",
                "secret_bindings": {"password": "CONNECTOR_AUTH_PASSWORD"},
                "public_config": {"username": "api-user"},
            }
        )

        self.assertEqual(summary["secret_binding_keys"], ["password"])
        self.assertEqual(summary["public_config"]["username"], "api-user")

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
