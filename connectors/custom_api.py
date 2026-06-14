"""Safe `custom_api:get_json` execution helpers for the worker runtime."""

from __future__ import annotations

from dataclasses import dataclass, field
from hashlib import sha256
import ipaddress
import json
import os
import re
import socket
from typing import Any
from urllib.parse import urljoin, urlparse

import requests

BLOCKED_HOSTNAMES = {
    "localhost",
    "metadata.google.internal",
    "host.docker.internal",
}
VARIABLE_TOKEN_PATTERN = re.compile(r"\{\{\s*([a-zA-Z0-9_.]+)\s*\}\}")
ENVIRONMENT_REFERENCE_PATTERN = re.compile(r"^[A-Z][A-Z0-9_]{1,254}$")


@dataclass(frozen=True)
class WorkerExecutionError(Exception):
    """Structured execution error for worker result callbacks."""

    category: str
    message: str
    retryable: bool
    details: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class CustomApiExecutionResult:
    """Normalized execution result returned by the safe custom API executor."""

    records: list[dict[str, Any]]
    summary: dict[str, Any]
    evidence: dict[str, Any]


@dataclass(frozen=True)
class _ConnectorStepExecutionResult:
    """Internal execution result for one connector step."""

    records: list[dict[str, Any]]
    summary: dict[str, Any]
    response_hash: str


def execute_custom_api_get(
    source_payload: dict[str, Any],
    *,
    connect_timeout_seconds: int,
    read_timeout_seconds: int,
    session: requests.Session | None = None,
) -> CustomApiExecutionResult:
    """Execute one safe outbound `GET` call for the current Phase 1 source contract."""
    base_url = str(source_payload.get("base_url") or "").strip()
    request_payload = source_payload.get("request", {}) or {}
    limits = source_payload.get("limits", {}) or {}
    auth_payload = source_payload.get("auth", {}) or {}

    path = str(request_payload.get("path") or "").strip()
    query_params = request_payload.get("query_params", {}) or {}
    max_response_bytes = int(limits.get("max_response_bytes", 1048576))
    timeout_seconds = int(limits.get("timeout_seconds", read_timeout_seconds))

    if not isinstance(query_params, dict):
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="Worker request query parameters must be a JSON object.",
            retryable=False,
        )
    if not base_url:
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="Worker source configuration requires a base URL.",
            retryable=False,
        )
    if not path.startswith("/"):
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="Worker source path must begin with '/'.",
            retryable=False,
        )

    step_result = _execute_custom_api_request(
        method="GET",
        base_url=base_url,
        path=path,
        query_params=query_params,
        body_json=None,
        auth_payload=auth_payload,
        max_response_bytes=max_response_bytes,
        connect_timeout_seconds=connect_timeout_seconds,
        timeout_seconds=timeout_seconds,
        session=session,
    )

    return CustomApiExecutionResult(
        records=step_result.records,
        summary={
            "http_status": step_result.summary.get("http_status", 200),
            "records_count": len(step_result.records),
            **step_result.summary,
        },
        evidence={
            "raw_response_stored": False,
            "response_hash": f"sha256:{step_result.response_hash}",
            "redacted_sample": [],
        },
    )


def execute_custom_api_linear_steps(
    source_payload: dict[str, Any],
    *,
    connect_timeout_seconds: int,
    read_timeout_seconds: int,
    session: requests.Session | None = None,
) -> CustomApiExecutionResult:
    """Execute one linear `GET -> POST` style connector step chain."""
    base_url = str(source_payload.get("base_url") or "").strip()
    auth_payload = source_payload.get("auth", {}) or {}
    connector_steps = source_payload.get("connector_steps", []) or []
    final_output_alias = str(source_payload.get("final_output_alias") or "").strip()

    if not connector_steps or not isinstance(connector_steps, list):
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="Worker source configuration requires connector steps.",
            retryable=False,
        )

    execution_context: dict[str, Any] = {}
    executed_steps: list[dict[str, Any]] = []
    step_hashes: list[dict[str, str]] = []

    for connector_step in connector_steps:
        step_type = str(connector_step.get("step_type") or "").strip()
        step_key = str(connector_step.get("step_key") or "").strip()
        output_alias = str(connector_step.get("output_alias") or step_key).strip()
        request_payload = connector_step.get("request", {}) or {}
        limits = connector_step.get("limits", {}) or {}
        max_response_bytes = int(limits.get("max_response_bytes", 1048576))
        timeout_seconds = int(limits.get("timeout_seconds", read_timeout_seconds))

        rendered_path = _render_template_value(
            str(request_payload.get("path") or "").strip(),
            context=execution_context,
        )
        rendered_query_params = _render_template_value(
            request_payload.get("query_params", {}) or {},
            context=execution_context,
        )
        rendered_body_json = None
        method = "GET"
        if step_type == "connector_post":
            method = "POST"
            rendered_body_json = _render_template_value(
                request_payload.get("body_json", {}) or {},
                context=execution_context,
            )

        step_result = _execute_custom_api_request(
            method=method,
            base_url=base_url,
            path=str(rendered_path or ""),
            query_params=rendered_query_params,
            body_json=rendered_body_json,
            auth_payload=auth_payload,
            max_response_bytes=max_response_bytes,
            connect_timeout_seconds=connect_timeout_seconds,
            timeout_seconds=timeout_seconds,
            session=session,
        )

        execution_context[output_alias] = {
            "records": step_result.records,
            "summary": step_result.summary,
            "first": step_result.records[0] if step_result.records else {},
            "record_count": len(step_result.records),
        }
        executed_steps.append(
            {
                "step_key": step_key,
                "step_type": step_type,
                "output_alias": output_alias,
                "http_status": step_result.summary.get("http_status", 200),
                "records_count": len(step_result.records),
            }
        )
        step_hashes.append(
            {"step_key": step_key, "response_hash": f"sha256:{step_result.response_hash}"}
        )

    resolved_final_output_alias = final_output_alias or str(
        connector_steps[-1].get("output_alias") or connector_steps[-1].get("step_key") or ""
    ).strip()
    final_context = execution_context.get(resolved_final_output_alias)
    if not isinstance(final_context, dict):
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="Worker final output alias could not be resolved from the connector step chain.",
            retryable=False,
        )

    final_records = final_context.get("records", [])
    final_summary = final_context.get("summary", {})

    return CustomApiExecutionResult(
        records=final_records,
        summary={
            "http_status": final_summary.get("http_status", 200),
            "records_count": len(final_records),
            "final_output_alias": resolved_final_output_alias,
            "executed_steps": executed_steps,
            **final_summary,
        },
        evidence={
            "raw_response_stored": False,
            "response_hash": step_hashes[-1]["response_hash"],
            "step_hashes": step_hashes,
            "redacted_sample": [],
        },
    )


def _build_request_url(*, base_url: str, path: str) -> str:
    """Build one absolute request URL from the connector base URL and path."""
    normalized_base = str(base_url or "").strip().rstrip("/") + "/"
    return urljoin(normalized_base, path.lstrip("/"))


def _execute_custom_api_request(
    *,
    method: str,
    base_url: str,
    path: str,
    query_params: dict[str, Any],
    body_json: dict[str, Any] | None,
    auth_payload: dict[str, Any],
    max_response_bytes: int,
    connect_timeout_seconds: int,
    timeout_seconds: int,
    session: requests.Session | None = None,
) -> _ConnectorStepExecutionResult:
    """Execute one safe outbound request for a compiled connector step."""
    request_url = _build_request_url(base_url=base_url, path=path)
    _validate_destination_url(request_url)
    headers = _build_auth_headers(auth_payload)
    transport = session or requests.Session()

    request_kwargs = {
        "params": query_params,
        "headers": headers,
        "timeout": (connect_timeout_seconds, timeout_seconds),
        "allow_redirects": False,
    }
    if method.upper() == "GET":
        response = transport.get(request_url, **request_kwargs)
    elif method.upper() == "POST":
        response = transport.post(request_url, json=body_json or {}, **request_kwargs)
    else:
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="Worker connector step uses an unsupported HTTP method.",
            retryable=False,
        )

    _raise_for_error_response(response)

    content_length = _parse_content_length_header(response.headers.get("Content-Length"))
    if content_length is not None and content_length > max_response_bytes:
        raise WorkerExecutionError(
            category="response_too_large",
            message="Remote API response exceeded the configured size limit.",
            retryable=False,
        )

    response_bytes = response.content
    if len(response_bytes) > max_response_bytes:
        raise WorkerExecutionError(
            category="response_too_large",
            message="Remote API response exceeded the configured size limit.",
            retryable=False,
        )

    content_type = str(response.headers.get("Content-Type") or "").lower()
    if "application/json" not in content_type:
        raise WorkerExecutionError(
            category="invalid_response_content_type",
            message="Remote API response must be JSON.",
            retryable=False,
            details={"content_type": content_type},
        )

    try:
        payload = response.json()
    except json.JSONDecodeError as exc:
        raise WorkerExecutionError(
            category="invalid_response_json",
            message="Remote API response could not be parsed as JSON.",
            retryable=False,
        ) from exc

    records, payload_summary = _normalize_records(payload)
    response_hash = sha256(response_bytes).hexdigest()
    return _ConnectorStepExecutionResult(
        records=records,
        summary={
            "http_status": response.status_code,
            "records_count": len(records),
            **payload_summary,
        },
        response_hash=response_hash,
    )


def _parse_content_length_header(content_length: Any) -> int | None:
    """Parse one Content-Length header into an integer byte count."""
    if content_length in {None, ""}:
        return None
    try:
        parsed_length = int(str(content_length).strip())
    except (TypeError, ValueError) as exc:
        raise WorkerExecutionError(
            category="invalid_response_headers",
            message="Remote API response returned an invalid Content-Length header.",
            retryable=False,
            details={"header": "Content-Length"},
        ) from exc
    if parsed_length < 0:
        raise WorkerExecutionError(
            category="invalid_response_headers",
            message="Remote API response returned an invalid Content-Length header.",
            retryable=False,
            details={"header": "Content-Length"},
        )
    return parsed_length


def _raise_for_error_response(response: requests.Response) -> None:
    """Raise structured worker errors for non-success HTTP responses."""
    if 300 <= response.status_code < 400:
        raise WorkerExecutionError(
            category="redirect_not_allowed",
            message="Redirect responses are not allowed for custom API connector jobs.",
            retryable=False,
        )
    if response.status_code == 401:
        raise WorkerExecutionError(
            category="source_authentication_failed",
            message="Remote API returned HTTP 401.",
            retryable=False,
        )
    if response.status_code == 403:
        raise WorkerExecutionError(
            category="source_authorization_failed",
            message="Remote API returned HTTP 403.",
            retryable=False,
        )
    if response.status_code == 429:
        raise WorkerExecutionError(
            category="source_rate_limited",
            message="Remote API returned HTTP 429.",
            retryable=True,
        )
    if 500 <= response.status_code <= 599:
        raise WorkerExecutionError(
            category="source_unavailable",
            message=f"Remote API returned HTTP {response.status_code}.",
            retryable=True,
        )
    if response.status_code >= 400:
        raise WorkerExecutionError(
            category="source_request_failed",
            message=f"Remote API returned HTTP {response.status_code}.",
            retryable=False,
        )


def _render_template_value(value: Any, *, context: dict[str, Any]) -> Any:
    """Render a template-like value against the current connector-step context."""
    if isinstance(value, dict):
        return {
            str(key): _render_template_value(nested_value, context=context)
            for key, nested_value in value.items()
        }
    if isinstance(value, list):
        return [_render_template_value(item, context=context) for item in value]
    if not isinstance(value, str):
        return value

    match = VARIABLE_TOKEN_PATTERN.fullmatch(value.strip())
    if match:
        return _resolve_context_reference(match.group(1), context=context)

    def _replace_token(token_match: re.Match[str]) -> str:
        resolved = _resolve_context_reference(token_match.group(1), context=context)
        if isinstance(resolved, (dict, list)):
            return json.dumps(resolved)
        return str(resolved)

    return VARIABLE_TOKEN_PATTERN.sub(_replace_token, value)


def _resolve_context_reference(reference: str, *, context: dict[str, Any]) -> Any:
    """Resolve one dotted template reference from the connector-step context."""
    current: Any = context
    for segment in [part for part in str(reference or "").strip().split(".") if part]:
        if isinstance(current, dict):
            if segment not in current:
                raise WorkerExecutionError(
                    category="invalid_request_configuration",
                    message=f"Worker template reference '{reference}' could not be resolved.",
                    retryable=False,
                )
            current = current[segment]
            continue
        if isinstance(current, list) and segment.isdigit():
            index = int(segment)
            if index >= len(current):
                raise WorkerExecutionError(
                    category="invalid_request_configuration",
                    message=f"Worker template reference '{reference}' could not be resolved.",
                    retryable=False,
                )
            current = current[index]
            continue
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message=f"Worker template reference '{reference}' could not be resolved.",
            retryable=False,
        )
    return current


def _build_auth_headers(auth_payload: dict[str, Any]) -> dict[str, str]:
    """Return the outbound auth headers for one worker request."""
    auth_mode = str(auth_payload.get("mode") or "").strip()
    if auth_mode in {"", "none"}:
        return {"Accept": "application/json"}
    if auth_mode == "bearer_token":
        secret_value = _resolve_auth_secret_value(auth_payload)
        return {
            "Accept": "application/json",
            "Authorization": f"Bearer {secret_value}",
        }
    if auth_mode == "api_key_header":
        header_name = str(auth_payload.get("header_name") or "").strip()
        if not header_name:
            raise WorkerExecutionError(
                category="invalid_request_configuration",
                message="API key header auth requires a header name.",
                retryable=False,
            )
        secret_value = _resolve_auth_secret_value(auth_payload)
        return {
            "Accept": "application/json",
            header_name: secret_value,
        }
    raise WorkerExecutionError(
        category="unsupported_auth_mode",
        message="The worker runtime does not support this auth mode.",
        retryable=False,
    )


def _resolve_auth_secret_value(auth_payload: dict[str, Any]) -> str:
    """Resolve one secret value locally from the worker environment."""
    secret_backend = str(auth_payload.get("secret_backend") or "environment").strip().lower()
    if secret_backend not in {"", "environment"}:
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="The worker runtime does not support this secret backend.",
            retryable=False,
            details={"secret_backend": secret_backend},
        )

    reference_key = _normalize_environment_reference_key(
        auth_payload.get("reference_key") or auth_payload.get("env_var") or ""
    )
    secret_value = str(os.getenv(reference_key, "") or "")
    if not secret_value:
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="Worker auth configuration points at a missing local secret reference.",
            retryable=False,
            details={"reference_key": reference_key},
        )
    return secret_value


def _normalize_environment_reference_key(reference_key: Any) -> str:
    """Require environment-backed auth references to use an upper-case env-var key."""
    normalized_reference_key = str(reference_key or "").strip()
    if not normalized_reference_key:
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="Worker auth configuration is missing a secret reference key.",
            retryable=False,
        )
    if not ENVIRONMENT_REFERENCE_PATTERN.fullmatch(normalized_reference_key):
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="Worker auth reference keys must be valid upper-case environment variable names.",
            retryable=False,
            details={"reference_key": normalized_reference_key},
        )
    return normalized_reference_key


def _validate_destination_url(request_url: str) -> None:
    """Fail closed when a request URL violates the outbound safety contract."""
    parsed = urlparse(request_url)
    if parsed.scheme.lower() != "https":
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="Worker requests must use HTTPS.",
            retryable=False,
        )
    if parsed.username or parsed.password:
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="Worker URLs must not include embedded credentials.",
            retryable=False,
        )

    host = str(parsed.hostname or "").strip().lower()
    if not host:
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="Worker request URL must include a host.",
            retryable=False,
        )
    if host in BLOCKED_HOSTNAMES:
        raise WorkerExecutionError(
            category="blocked_destination",
            message="Worker request host is not allowed.",
            retryable=False,
        )

    try:
        _validate_public_ip(ipaddress.ip_address(host))
        return
    except ValueError:
        pass

    try:
        address_info = socket.getaddrinfo(host, parsed.port or 443, type=socket.SOCK_STREAM)
    except socket.gaierror as exc:
        raise WorkerExecutionError(
            category="destination_resolution_failed",
            message="Worker could not resolve the request host.",
            retryable=True,
        ) from exc

    for entry in address_info:
        resolved_ip = entry[4][0]
        _validate_public_ip(ipaddress.ip_address(resolved_ip))


def _validate_public_ip(ip_address: ipaddress.IPv4Address | ipaddress.IPv6Address) -> None:
    """Reject loopback, private, link-local, reserved, and unspecified IPs."""
    if (
        ip_address.is_private
        or ip_address.is_loopback
        or ip_address.is_link_local
        or ip_address.is_multicast
        or ip_address.is_reserved
        or ip_address.is_unspecified
    ):
        raise WorkerExecutionError(
            category="blocked_destination",
            message="Worker request resolved to a non-public address.",
            retryable=False,
        )


def _normalize_records(payload: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Normalize a JSON response into the current core `output.records` contract."""
    if isinstance(payload, dict):
        records = payload.get("records")
        if isinstance(records, list):
            normalized_records = [_normalize_record(record) for record in records]
            summary = payload.get("summary") if isinstance(payload.get("summary"), dict) else {}
            return normalized_records, summary
        return [_normalize_record(payload)], {}

    if isinstance(payload, list):
        return [_normalize_record(record) for record in payload], {}

    raise WorkerExecutionError(
        category="invalid_response_shape",
        message="Remote API response must be a JSON object or array.",
        retryable=False,
    )


def _normalize_record(record: Any) -> dict[str, Any]:
    """Normalize one response record into an object-shaped payload."""
    if isinstance(record, dict):
        return record
    return {"value": record}
