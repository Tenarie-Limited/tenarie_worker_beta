"""Redaction helpers for worker diagnostics and structured logs."""

from __future__ import annotations

from typing import Any
from urllib.parse import urlparse

SENSITIVE_FIELD_NAMES = {
    "api_key",
    "api_token",
    "authorization",
    "bearer_token",
    "password",
    "secret",
    "secret_value",
    "token",
}

REDACTED_VALUE = "[REDACTED]"


def summarize_source_payload(source_payload: dict[str, Any]) -> dict[str, Any]:
    """Return a log-safe source summary without auth material or raw params."""
    request_payload = source_payload.get("request", {}) or {}
    limits_payload = source_payload.get("limits", {}) or {}
    auth_payload = source_payload.get("auth", {}) or {}

    return {
        "capability_key": str(source_payload.get("capability_key") or "").strip(),
        "connector_family": str(source_payload.get("connector_family") or "").strip(),
        "base_url": _sanitize_base_url(source_payload.get("base_url")),
        "request": {
            "path": str(request_payload.get("path") or "").strip(),
            "query_param_keys": sorted((request_payload.get("query_params", {}) or {}).keys()),
        },
        "limits": {
            "timeout_seconds": limits_payload.get("timeout_seconds"),
            "max_response_bytes": limits_payload.get("max_response_bytes"),
        },
        "auth": summarize_auth_payload(auth_payload),
    }


def summarize_auth_payload(auth_payload: dict[str, Any]) -> dict[str, Any]:
    """Return a log-safe auth summary without secret material."""
    auth_mode = str(auth_payload.get("mode") or "").strip()
    if auth_mode in {"", "none"}:
        return {"mode": "none"}
    if auth_mode == "bearer_token":
        summary = {
            "mode": "bearer_token",
            "secret_backend": auth_payload.get("secret_backend", ""),
            "reference_key": auth_payload.get("reference_key")
            or auth_payload.get("env_var", ""),
        }
        if auth_payload.get("bearer_token"):
            summary["bearer_token"] = REDACTED_VALUE
        return summary
    if auth_mode == "api_key_header":
        summary = {
            "mode": "api_key_header",
            "secret_backend": auth_payload.get("secret_backend", ""),
            "reference_key": auth_payload.get("reference_key")
            or auth_payload.get("env_var", ""),
            "header_name": auth_payload.get("header_name", ""),
        }
        if auth_payload.get("api_key"):
            summary["api_key"] = REDACTED_VALUE
        return summary
    if auth_mode == "api_key_query":
        summary = {
            "mode": "api_key_query",
            "secret_backend": auth_payload.get("secret_backend", ""),
            "reference_key": auth_payload.get("reference_key")
            or auth_payload.get("env_var", ""),
            "query_param_name": auth_payload.get("query_param_name", ""),
        }
        if auth_payload.get("api_key"):
            summary["api_key"] = REDACTED_VALUE
        return summary
    if auth_mode == "basic_auth":
        summary = {
            "mode": "basic_auth",
            "secret_backend": auth_payload.get("secret_backend", ""),
            "reference_key": auth_payload.get("reference_key")
            or auth_payload.get("env_var", ""),
            "username": auth_payload.get("username", ""),
        }
        if auth_payload.get("password"):
            summary["password"] = REDACTED_VALUE
        return summary
    return {"mode": auth_mode or "unknown"}


def sanitize_error_details(details: dict[str, Any] | None) -> dict[str, Any]:
    """Return a log-safe error-details object with sensitive fields redacted."""
    return _sanitize_mapping(details or {})


def _sanitize_mapping(payload: dict[str, Any]) -> dict[str, Any]:
    """Recursively redact sensitive key/value pairs in one mapping."""
    sanitized: dict[str, Any] = {}
    for key, value in payload.items():
        normalized_key = str(key or "").strip().lower()
        if normalized_key in SENSITIVE_FIELD_NAMES:
            sanitized[str(key)] = REDACTED_VALUE
            continue
        if isinstance(value, dict):
            sanitized[str(key)] = _sanitize_mapping(value)
            continue
        if isinstance(value, list):
            sanitized[str(key)] = [_sanitize_list_item(item) for item in value]
            continue
        sanitized[str(key)] = value
    return sanitized


def _sanitize_list_item(item: Any) -> Any:
    """Sanitize one list item recursively when it contains mappings."""
    if isinstance(item, dict):
        return _sanitize_mapping(item)
    return item


def _sanitize_base_url(base_url: Any) -> str:
    """Strip userinfo, query, and fragments from a log-safe base URL."""
    parsed = urlparse(str(base_url or "").strip())
    if not parsed.scheme or not parsed.netloc:
        return str(base_url or "").strip()
    host = parsed.hostname or ""
    port = f":{parsed.port}" if parsed.port else ""
    return f"{parsed.scheme}://{host}{port}"
