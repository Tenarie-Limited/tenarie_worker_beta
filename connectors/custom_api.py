"""Safe `custom_api:get_json` execution helpers for the worker runtime."""

from __future__ import annotations

import base64
from contextlib import contextmanager
from contextvars import ContextVar
from copy import deepcopy
from dataclasses import dataclass, field
from hashlib import sha256
import ipaddress
import json
import os
import re
import socket
from time import monotonic
from typing import Any
from urllib.parse import urljoin, urlparse

import requests
from requests.adapters import HTTPAdapter

from .constants import (
    MAX_CONTINUATION_PARTITIONS_PER_EXECUTION,
    MAX_FIELD_ALLOWLIST_ENTRIES_PER_STEP,
    MAX_ITERATION_SOURCE_RECORDS_PER_STEP,
    MAX_OAUTH_TOKEN_RESPONSE_BYTES,
    MAX_OUTPUT_RECORDS_PER_STEP,
    MAX_PRESERVED_PARENT_FIELDS_PER_STEP,
)

BLOCKED_HOSTNAMES = {
    "localhost",
    "metadata.google.internal",
    "host.docker.internal",
}
VARIABLE_TOKEN_PATTERN = re.compile(r"\{\{\s*([a-zA-Z0-9_.]+)\s*\}\}")
ENVIRONMENT_REFERENCE_PATTERN = re.compile(r"^[A-Z][A-Z0-9_]{1,254}$")
GITHUB_API_VERSION_PATTERN = re.compile(r"^\d{4}-\d{2}-\d{2}$")
GENERIC_API_EXECUTION_PLAN_CONTRACT_VERSION = "generic_api.v1"
MAX_STATIC_REQUEST_HEADERS = 4
MAX_STATIC_REQUEST_HEADER_VALUE_LENGTH = 255
SUPPORTED_STATIC_REQUEST_HEADERS = {
    "accept": "Accept",
    "x-github-api-version": "X-GitHub-Api-Version",
}
SUPPORTED_ACCEPT_HEADER_VALUES = {
    "application/json",
    "application/vnd.api+json",
    "application/vnd.github+json",
}
SUPPORTED_JSON_RESPONSE_MEDIA_TYPES = {
    "application/json",
    "application/vnd.api+json",
}
_MISSING = object()
_ACTIVE_EXECUTION_BUDGET: ContextVar["_ExecutionBudget | None"] = ContextVar(
    "active_custom_api_execution_budget",
    default=None,
)
_ACTIVE_STATIC_REQUEST_HEADERS: ContextVar[dict[str, str]] = ContextVar(
    "active_custom_api_static_request_headers",
    default={},
)


@dataclass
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


@dataclass(frozen=True)
class _JsonRequestResult:
    """Validated JSON response details for one outbound request."""

    payload: Any
    status_code: int
    response_hash: str


@dataclass
class _ExecutionBudget:
    """Track one worker execution's elapsed time and outbound requests."""

    max_requests: int
    max_seconds: int
    started_at: float = field(default_factory=monotonic)
    requests_started: int = 0

    def check_time(self) -> None:
        """Fail once the monotonic execution deadline has been reached."""
        if monotonic() - self.started_at >= self.max_seconds:
            raise WorkerExecutionError(
                category="execution_time_budget_exceeded",
                message="Connector execution exceeded its time budget.",
                retryable=False,
                details={"max_seconds": self.max_seconds},
            )

    def reserve_request(self) -> None:
        """Reserve one outbound provider request before DNS resolution begins."""
        self.check_time()
        if self.requests_started >= self.max_requests:
            raise WorkerExecutionError(
                category="execution_request_budget_exceeded",
                message="Connector execution exceeded its request budget.",
                retryable=False,
                details={"max_requests": self.max_requests},
            )
        self.requests_started += 1

    def clamp_timeout(self, timeout_seconds: int) -> float:
        """Return a request timeout that cannot exceed the remaining budget."""
        self.check_time()
        remaining_seconds = self.max_seconds - (monotonic() - self.started_at)
        return max(0.1, min(float(timeout_seconds), remaining_seconds))


@contextmanager
def custom_api_execution_budget(*, max_requests: int, max_seconds: int):
    """Apply one shared budget across every request in a source execution."""
    budget = _ExecutionBudget(
        max_requests=max(1, int(max_requests)),
        max_seconds=max(1, int(max_seconds)),
    )
    token = _ACTIVE_EXECUTION_BUDGET.set(budget)
    try:
        yield budget
        budget.check_time()
    finally:
        _ACTIVE_EXECUTION_BUDGET.reset(token)


@contextmanager
def custom_api_request_headers(headers: object):
    """Apply one validated static-header set to provider requests."""
    normalized_headers = _normalize_static_request_headers(headers)
    token = _ACTIVE_STATIC_REQUEST_HEADERS.set(normalized_headers)
    try:
        yield
    finally:
        _ACTIVE_STATIC_REQUEST_HEADERS.reset(token)


@dataclass(frozen=True)
class _ResolvedDestination:
    """Validated host identity and one pinned public connection address."""

    hostname: str
    port: int
    ip_address: str


class _PinnedHTTPSAdapter(HTTPAdapter):
    """Connect to one validated IP while preserving HTTPS hostname identity."""

    def __init__(self, *, destination: _ResolvedDestination) -> None:
        self.destination = destination
        super().__init__()

    def get_connection_with_tls_context(
        self,
        request,
        verify,
        proxies=None,
        cert=None,
    ):
        """Return a pool bound to the validated IP and original TLS hostname."""
        parsed = urlparse(str(request.url or ""))
        request_host = str(parsed.hostname or "").strip().lower()
        request_port = parsed.port or 443
        if (
            parsed.scheme.lower() != "https"
            or request_host != self.destination.hostname
            or request_port != self.destination.port
        ):
            raise requests.exceptions.InvalidURL(
                "Pinned connector transport received an unexpected destination."
            )

        _host_params, pool_kwargs = self.build_connection_pool_key_attributes(
            request,
            verify,
            cert,
        )
        pool_kwargs.update(
            {
                "assert_hostname": self.destination.hostname,
                "server_hostname": self.destination.hostname,
            }
        )
        return self.poolmanager.connection_from_host(
            host=self.destination.ip_address,
            port=self.destination.port,
            scheme="https",
            pool_kwargs=pool_kwargs,
        )


def _raise_step_record_limit_exceeded(*, details: dict[str, Any]) -> None:
    """Raise one structured non-retryable error for excessive record fan-out."""
    raise WorkerExecutionError(
        category="response_limit_exceeded",
        message="Remote API response exceeded the per-step record cap.",
        retryable=False,
        details={
            "max_records": MAX_OUTPUT_RECORDS_PER_STEP,
            **details,
        },
    )


def _extend_bounded_step_records(
    *,
    combined_records: list[dict[str, Any]],
    new_records: list[dict[str, Any]],
    details: dict[str, Any],
) -> None:
    """Append normalized records without exceeding the per-step output ceiling."""
    if len(combined_records) + len(new_records) > MAX_OUTPUT_RECORDS_PER_STEP:
        _raise_step_record_limit_exceeded(details=details)
    combined_records.extend(new_records)


def execute_custom_api_execution_plan(
    source_payload: dict[str, Any],
    *,
    connect_timeout_seconds: int,
    read_timeout_seconds: int,
    session: requests.Session | None = None,
) -> CustomApiExecutionResult:
    """Execute one versioned custom-API source plan."""
    execution_plan = source_payload.get("execution_plan", {}) or {}
    request_headers = (
        execution_plan.get("request_headers", {})
        if isinstance(execution_plan, dict)
        else {}
    )
    with custom_api_request_headers(request_headers):
        return _execute_custom_api_execution_plan(
            source_payload,
            connect_timeout_seconds=connect_timeout_seconds,
            read_timeout_seconds=read_timeout_seconds,
            session=session,
        )


def _execute_custom_api_execution_plan(
    source_payload: dict[str, Any],
    *,
    connect_timeout_seconds: int,
    read_timeout_seconds: int,
    session: requests.Session | None = None,
) -> CustomApiExecutionResult:
    """Execute one validated versioned custom-API source plan."""
    execution_plan = source_payload.get("execution_plan", {}) or {}
    if not isinstance(execution_plan, dict):
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="Worker execution plan must be a JSON object.",
            retryable=False,
        )

    contract_version = str(execution_plan.get("contract_version") or "").strip()
    if contract_version != GENERIC_API_EXECUTION_PLAN_CONTRACT_VERSION:
        raise WorkerExecutionError(
            category="unsupported_execution_plan",
            message="Worker execution plan version is not supported.",
            retryable=False,
            details={"contract_version": contract_version},
        )

    execution_mode = str(execution_plan.get("execution_mode") or "").strip()
    plan_steps = execution_plan.get("steps", []) or []
    if not isinstance(plan_steps, list) or not plan_steps:
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="Worker execution plan requires at least one request step.",
            retryable=False,
        )

    if execution_mode == "single_request":
        plan_step = plan_steps[0] if isinstance(plan_steps[0], dict) else {}
        if len(plan_steps) != 1 or str(plan_step.get("step_type") or "").strip() != "connector_get":
            raise WorkerExecutionError(
                category="invalid_request_configuration",
                message="Worker single-request execution plans require one connector_get step.",
                retryable=False,
            )
        return execute_custom_api_get(
            {
                "step_key": str(plan_step.get("step_key") or "").strip(),
                "base_url": source_payload.get("base_url", ""),
                "request": plan_step.get("request", {}) or {},
                "limits": plan_step.get("limits", {}) or {},
                "pagination": plan_step.get("pagination", {}) or {},
                "checkpointing": plan_step.get("checkpointing", {}) or {},
                "response_handling": plan_step.get("response_handling", {}) or {},
                "normalization": plan_step.get("normalization", {}) or {},
                "auth": source_payload.get("auth", {}) or {},
            },
            connect_timeout_seconds=connect_timeout_seconds,
            read_timeout_seconds=read_timeout_seconds,
            session=session,
        )

    if execution_mode == "linear_steps":
        return execute_custom_api_linear_steps(
            {
                "base_url": source_payload.get("base_url", ""),
                "auth": source_payload.get("auth", {}) or {},
                "connector_steps": plan_steps,
                "final_output_alias": str(execution_plan.get("final_output_alias") or ""),
            },
            connect_timeout_seconds=connect_timeout_seconds,
            read_timeout_seconds=read_timeout_seconds,
            session=session,
        )

    raise WorkerExecutionError(
        category="invalid_request_configuration",
        message="Worker execution plan uses an unsupported execution mode.",
        retryable=False,
        details={"execution_mode": execution_mode},
    )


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
    pagination = source_payload.get("pagination", {}) or {}
    checkpointing = source_payload.get("checkpointing", {}) or {}
    response_handling = source_payload.get("response_handling", {}) or {}
    normalization = source_payload.get("normalization", {}) or {}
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
        step_key=str(source_payload.get("step_key") or "").strip(),
        base_url=base_url,
        path=path,
        query_params=query_params,
        body_json=None,
        auth_payload=auth_payload,
        max_response_bytes=max_response_bytes,
        pagination=pagination,
        checkpointing=checkpointing,
        response_handling=response_handling,
        normalization=normalization,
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
    checkpoint_summaries: list[dict[str, Any]] = []

    for connector_step in connector_steps:
        step_type = str(connector_step.get("step_type") or "").strip()
        step_key = str(connector_step.get("step_key") or "").strip()
        output_alias = str(connector_step.get("output_alias") or step_key).strip()
        request_payload = connector_step.get("request", {}) or {}
        limits = connector_step.get("limits", {}) or {}
        pagination = connector_step.get("pagination", {}) or {}
        checkpointing = connector_step.get("checkpointing", {}) or {}
        iteration = connector_step.get("iteration", {}) or {}
        response_handling = connector_step.get("response_handling", {}) or {}
        normalization = connector_step.get("normalization", {}) or {}
        max_response_bytes = int(limits.get("max_response_bytes", 1048576))
        timeout_seconds = int(limits.get("timeout_seconds", read_timeout_seconds))
        method = "POST" if step_type == "connector_post" else "GET"

        if iteration:
            step_result = _execute_iterated_custom_api_request(
                method=method,
                step_key=step_key,
                base_url=base_url,
                request_payload=request_payload,
                auth_payload=auth_payload,
                max_response_bytes=max_response_bytes,
                pagination=pagination,
                checkpointing=checkpointing,
                iteration=iteration,
                response_handling=response_handling,
                normalization=normalization,
                execution_context=execution_context,
                connect_timeout_seconds=connect_timeout_seconds,
                timeout_seconds=timeout_seconds,
                session=session,
            )
        else:
            rendered_path = _render_template_value(
                str(request_payload.get("path") or "").strip(),
                context=execution_context,
            )
            rendered_query_params = _render_template_value(
                request_payload.get("query_params", {}) or {},
                context=execution_context,
            )
            rendered_body_json = None
            if step_type == "connector_post":
                rendered_body_json = _render_template_value(
                    request_payload.get("body_json", {}) or {},
                    context=execution_context,
                )

            step_result = _execute_custom_api_request(
                method=method,
                step_key=step_key,
                base_url=base_url,
                path=str(rendered_path or ""),
                query_params=rendered_query_params,
                body_json=rendered_body_json,
                auth_payload=auth_payload,
                max_response_bytes=max_response_bytes,
                pagination=pagination,
                checkpointing=checkpointing,
                response_handling=response_handling,
                normalization=normalization,
                connect_timeout_seconds=connect_timeout_seconds,
                timeout_seconds=timeout_seconds,
                session=session,
            )
        checkpoint_summary = step_result.summary.get("checkpoint", {}) or {}
        if isinstance(checkpoint_summary, dict) and checkpoint_summary:
            checkpoint_summaries.append(checkpoint_summary)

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
                **(
                    {"iteration": step_result.summary.get("iteration", {})}
                    if isinstance(step_result.summary.get("iteration"), dict)
                    and step_result.summary.get("iteration")
                    else {}
                ),
                **(
                    {"pagination": step_result.summary.get("pagination", {})}
                    if isinstance(step_result.summary.get("pagination"), dict)
                    and step_result.summary.get("pagination")
                    else {}
                ),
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
            "checkpoints": checkpoint_summaries,
            **final_summary,
        },
        evidence={
            "raw_response_stored": False,
            "response_hash": step_hashes[-1]["response_hash"],
            "step_hashes": step_hashes,
            "redacted_sample": [],
        },
    )


def _execute_iterated_custom_api_request(
    *,
    method: str,
    step_key: str,
    base_url: str,
    request_payload: dict[str, Any],
    auth_payload: dict[str, Any],
    max_response_bytes: int,
    pagination: dict[str, Any],
    checkpointing: dict[str, Any],
    iteration: dict[str, Any],
    response_handling: dict[str, Any],
    normalization: dict[str, Any],
    execution_context: dict[str, Any],
    connect_timeout_seconds: int,
    timeout_seconds: int,
    session: requests.Session | None = None,
) -> _ConnectorStepExecutionResult:
    """Execute one request step once per earlier record and combine the results."""
    iteration_mode = str(iteration.get("mode") or "").strip()
    if iteration_mode != "for_each_record":
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="Worker iteration mode is not supported.",
            retryable=False,
            details={"mode": iteration_mode},
        )
    if (
        pagination
        and isinstance(pagination, dict)
        and isinstance(pagination.get("continuation"), dict)
        and pagination.get("continuation")
    ):
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message=(
                "Worker per-record pagination cannot be combined with "
                "cross-job continuation."
            ),
            retryable=False,
        )
    if checkpointing:
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="Worker per-record iteration cannot be combined with checkpointing.",
            retryable=False,
        )

    records_source = str(iteration.get("records_source") or "").strip()
    iterated_records = _resolve_context_reference(records_source, context=execution_context)
    if not isinstance(iterated_records, list):
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="Worker iteration records_source must resolve to a record list.",
            retryable=False,
            details={"records_source": records_source},
        )
    if len(iterated_records) > MAX_ITERATION_SOURCE_RECORDS_PER_STEP:
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="Worker per-record iteration exceeded the configured record cap.",
            retryable=False,
            details={
                "records_source": records_source,
                "max_records": MAX_ITERATION_SOURCE_RECORDS_PER_STEP,
            },
        )
    preserved_parent_fields = iteration.get("preserved_parent_fields", []) or []
    if not isinstance(preserved_parent_fields, list):
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="Worker iteration preserved parent fields must be a JSON array.",
            retryable=False,
        )
    if len(preserved_parent_fields) > MAX_PRESERVED_PARENT_FIELDS_PER_STEP:
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="Worker iteration preserved parent fields exceeded the configured cap.",
            retryable=False,
            details={"max_fields": MAX_PRESERVED_PARENT_FIELDS_PER_STEP},
        )

    combined_records: list[dict[str, Any]] = []
    request_hashes: list[str] = []
    pagination_stop_reasons: list[str] = []
    pagination_pages_fetched = 0
    last_http_status = 200
    request_count = 0

    for record_index, record in enumerate(iterated_records):
        iteration_context = {
            **execution_context,
            "record": record,
            "record_index": record_index,
        }
        rendered_path = _render_template_value(
            str(request_payload.get("path") or "").strip(),
            context=iteration_context,
        )
        rendered_query_params = _render_template_value(
            request_payload.get("query_params", {}) or {},
            context=iteration_context,
        )
        rendered_body_json = None
        if method.upper() == "POST":
            rendered_body_json = _render_template_value(
                request_payload.get("body_json", {}) or {},
                context=iteration_context,
            )

        request_result = _execute_custom_api_request(
            method=method,
            step_key=step_key,
            base_url=base_url,
            path=str(rendered_path or ""),
            query_params=rendered_query_params,
            body_json=rendered_body_json,
            auth_payload=auth_payload,
            max_response_bytes=max_response_bytes,
            pagination=pagination,
            checkpointing={},
            response_handling=response_handling,
            normalization=normalization,
            connect_timeout_seconds=connect_timeout_seconds,
            timeout_seconds=timeout_seconds,
            session=session,
        )
        request_pagination = request_result.summary.get("pagination", {}) or {}
        if isinstance(request_pagination, dict) and request_pagination:
            pages_fetched = int(request_pagination.get("pages_fetched") or 0)
            pagination_pages_fetched += pages_fetched
            request_count += pages_fetched
            stopped_reason = str(
                request_pagination.get("stopped_reason") or "unknown"
            ).strip()
            if stopped_reason and stopped_reason not in pagination_stop_reasons:
                pagination_stop_reasons.append(stopped_reason[:100])
        else:
            request_count += 1
        last_http_status = int(request_result.summary.get("http_status", 200) or 200)
        request_hashes.append(request_result.response_hash)
        parent_context = _build_parent_context(
            parent_record=record,
            preserved_parent_fields=preserved_parent_fields,
        )
        iterated_output_records = []
        for request_record in request_result.records:
            output_record = dict(request_record)
            if parent_context:
                if "parent_context" in output_record:
                    raise WorkerExecutionError(
                        category="invalid_response_shape",
                        message=(
                            "Iterated response records may not already define "
                            "parent_context."
                        ),
                        retryable=False,
                    )
                output_record["parent_context"] = deepcopy(parent_context)
            iterated_output_records.append(output_record)
        _extend_bounded_step_records(
            combined_records=combined_records,
            new_records=iterated_output_records,
            details={
                "step_key": step_key,
                "stage": "iteration_aggregate",
                "records_source": records_source,
                "requests_executed": request_count,
            },
        )

    pagination_summary: dict[str, Any] = {}
    if pagination:
        complete_reasons = {
            "empty_page",
            "short_page",
            "missing_cursor",
            "missing_next_link",
        }
        incomplete_reasons = [
            reason
            for reason in pagination_stop_reasons
            if reason not in complete_reasons
        ]
        if incomplete_reasons:
            aggregate_stop_reason = incomplete_reasons[0]
        elif pagination_stop_reasons:
            aggregate_stop_reason = "iterated_pages_complete"
        else:
            aggregate_stop_reason = "iterated_source_empty"
        pagination_summary = {
            "mode": str(pagination.get("mode") or "").strip(),
            "pages_fetched": pagination_pages_fetched,
            "stopped_reason": aggregate_stop_reason,
            "per_record_stop_reasons": pagination_stop_reasons,
        }

    return _ConnectorStepExecutionResult(
        records=combined_records,
        summary={
            "http_status": last_http_status,
            "records_count": len(combined_records),
            "iteration": {
                "mode": "for_each_record",
                "records_source": records_source,
                "records_iterated": len(iterated_records),
                "requests_executed": request_count,
                "max_records": MAX_ITERATION_SOURCE_RECORDS_PER_STEP,
                "max_output_records": MAX_OUTPUT_RECORDS_PER_STEP,
                "preserved_parent_fields_count": len(preserved_parent_fields),
            },
            **({"pagination": pagination_summary} if pagination_summary else {}),
        },
        response_hash=_combine_response_hashes(request_hashes),
    )


def _build_request_url(*, base_url: str, path: str) -> str:
    """Build one absolute request URL from the connector base URL and path."""
    normalized_base = str(base_url or "").strip().rstrip("/") + "/"
    normalized_path = _normalize_request_path(path)
    request_url = urljoin(normalized_base, normalized_path.lstrip("/"))
    if _extract_origin(request_url) != _extract_origin(normalized_base):
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="Worker request paths must stay on the configured connector origin.",
            retryable=False,
        )
    return request_url


def _normalize_numeric_continuation_config(
    *, pagination: dict[str, Any], pagination_mode: str, step_key: str
) -> dict[str, Any]:
    """Validate the worker-visible numeric continuation marker."""
    continuation = pagination.get("continuation", {}) or {}
    if not isinstance(continuation, dict):
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="Worker pagination continuation must be a JSON object.",
            retryable=False,
            details={"step_key": step_key},
        )
    if not continuation:
        return {}
    if continuation.get("enabled") is not True or pagination_mode not in {
        "page_number",
        "offset_limit",
    }:
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="Worker continuation supports enabled page-number or offset-limit pagination only.",
            retryable=False,
            details={"step_key": step_key, "pagination_mode": pagination_mode},
        )
    try:
        max_partitions = int(continuation.get("max_partitions") or 0)
    except (TypeError, ValueError) as exc:
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="Worker continuation max_partitions must be numeric.",
            retryable=False,
            details={"step_key": step_key},
        ) from exc
    if max_partitions < 2 or max_partitions > MAX_CONTINUATION_PARTITIONS_PER_EXECUTION:
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="Worker continuation max_partitions is outside the supported bounds.",
            retryable=False,
            details={"step_key": step_key},
        )
    return {"enabled": True}


def _execute_custom_api_request(
    *,
    method: str,
    step_key: str,
    base_url: str,
    path: str,
    query_params: dict[str, Any],
    body_json: dict[str, Any] | None,
    auth_payload: dict[str, Any],
    max_response_bytes: int,
    pagination: dict[str, Any],
    checkpointing: dict[str, Any],
    response_handling: dict[str, Any],
    normalization: dict[str, Any],
    connect_timeout_seconds: int,
    timeout_seconds: int,
    session: requests.Session | None = None,
) -> _ConnectorStepExecutionResult:
    """Execute one safe outbound request for a compiled connector step."""
    normalized_pagination = pagination or {}
    if not isinstance(normalized_pagination, dict):
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="Worker pagination configuration must be a JSON object.",
            retryable=False,
        )
    normalized_checkpointing = _normalize_checkpointing_config(
        checkpointing=checkpointing,
        method=method,
        step_key=step_key,
    )
    pagination_mode = str(normalized_pagination.get("mode") or "").strip()
    continuation = _normalize_numeric_continuation_config(
        pagination=normalized_pagination,
        pagination_mode=pagination_mode,
        step_key=step_key,
    )
    if pagination_mode == "page_number":
        try:
            start_page = int(normalized_pagination.get("start_page") or 1)
            max_pages = int(normalized_pagination.get("max_pages") or 1)
        except (TypeError, ValueError) as exc:
            raise WorkerExecutionError(
                category="invalid_request_configuration",
                message="Worker page-number pagination requires numeric start_page and max_pages values.",
                retryable=False,
            ) from exc
        return _execute_page_number_paginated_request(
            method=method,
            step_key=step_key,
            base_url=base_url,
            path=path,
            query_params=query_params,
            body_json=body_json,
            auth_payload=auth_payload,
            max_response_bytes=max_response_bytes,
            checkpointing=normalized_checkpointing,
            response_handling=response_handling,
            normalization=normalization,
            page_param=str(normalized_pagination.get("page_param") or "").strip(),
            start_page=start_page,
            max_pages=max_pages,
            continuation=continuation,
            connect_timeout_seconds=connect_timeout_seconds,
            timeout_seconds=timeout_seconds,
            session=session,
        )
    if pagination_mode == "offset_limit":
        omit_initial_offset = normalized_pagination.get("omit_initial_offset")
        if omit_initial_offset is not None and not isinstance(
            omit_initial_offset,
            bool,
        ):
            raise WorkerExecutionError(
                category="invalid_request_configuration",
                message="Worker omit_initial_offset pagination setting must be boolean.",
                retryable=False,
            )
        try:
            start_offset = int(normalized_pagination.get("start_offset") or 0)
            page_size = int(normalized_pagination.get("page_size") or 100)
            max_pages = int(normalized_pagination.get("max_pages") or 1)
        except (TypeError, ValueError) as exc:
            raise WorkerExecutionError(
                category="invalid_request_configuration",
                message="Worker offset-limit pagination requires numeric start_offset, page_size, and max_pages values.",
                retryable=False,
            ) from exc
        return _execute_offset_limit_paginated_request(
            method=method,
            step_key=step_key,
            base_url=base_url,
            path=path,
            query_params=query_params,
            body_json=body_json,
            auth_payload=auth_payload,
            max_response_bytes=max_response_bytes,
            checkpointing=normalized_checkpointing,
            response_handling=response_handling,
            normalization=normalization,
            offset_param=str(normalized_pagination.get("offset_param") or "").strip(),
            limit_param=str(normalized_pagination.get("limit_param") or "").strip(),
            start_offset=start_offset,
            omit_initial_offset=omit_initial_offset is True,
            page_size=page_size,
            max_pages=max_pages,
            continuation=continuation,
            connect_timeout_seconds=connect_timeout_seconds,
            timeout_seconds=timeout_seconds,
            session=session,
        )
    if pagination_mode == "cursor_token":
        page_size_param = str(normalized_pagination.get("page_size_param") or "").strip()
        raw_page_size = normalized_pagination.get("page_size")
        if bool(page_size_param) != bool(raw_page_size not in ("", None)):
            raise WorkerExecutionError(
                category="invalid_request_configuration",
                message="Worker cursor-token pagination requires page_size_param and page_size together when either is configured.",
                retryable=False,
            )
        try:
            max_pages = int(normalized_pagination.get("max_pages") or 1)
            page_size = int(raw_page_size) if raw_page_size not in ("", None) else None
        except (TypeError, ValueError) as exc:
            raise WorkerExecutionError(
                category="invalid_request_configuration",
                message="Worker cursor-token pagination requires numeric page_size and max_pages values.",
                retryable=False,
            ) from exc
        return _execute_cursor_token_paginated_request(
            method=method,
            step_key=step_key,
            base_url=base_url,
            path=path,
            query_params=query_params,
            body_json=body_json,
            auth_payload=auth_payload,
            max_response_bytes=max_response_bytes,
            checkpointing=normalized_checkpointing,
            response_handling=response_handling,
            normalization=normalization,
            cursor_param=str(normalized_pagination.get("cursor_param") or "").strip(),
            next_cursor_path=str(normalized_pagination.get("next_cursor_path") or "").strip(),
            page_size_param=page_size_param,
            page_size=page_size,
            max_pages=max_pages,
            connect_timeout_seconds=connect_timeout_seconds,
            timeout_seconds=timeout_seconds,
            session=session,
        )
    if pagination_mode == "next_link":
        try:
            max_pages = int(normalized_pagination.get("max_pages") or 1)
        except (TypeError, ValueError) as exc:
            raise WorkerExecutionError(
                category="invalid_request_configuration",
                message="Worker next-link pagination requires a numeric max_pages value.",
                retryable=False,
            ) from exc
        return _execute_next_link_paginated_request(
            method=method,
            step_key=step_key,
            base_url=base_url,
            path=path,
            query_params=query_params,
            body_json=body_json,
            auth_payload=auth_payload,
            max_response_bytes=max_response_bytes,
            checkpointing=normalized_checkpointing,
            response_handling=response_handling,
            normalization=normalization,
            next_link_path=str(normalized_pagination.get("next_link_path") or "").strip(),
            max_pages=max_pages,
            connect_timeout_seconds=connect_timeout_seconds,
            timeout_seconds=timeout_seconds,
            session=session,
        )
    if pagination_mode:
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="Worker pagination mode is not supported.",
            retryable=False,
            details={"mode": pagination_mode},
        )

    return _execute_single_custom_api_request(
        method=method,
        step_key=step_key,
        base_url=base_url,
        path=path,
        query_params=query_params,
        body_json=body_json,
        auth_payload=auth_payload,
        max_response_bytes=max_response_bytes,
        checkpointing=normalized_checkpointing,
        response_handling=response_handling,
        normalization=normalization,
        connect_timeout_seconds=connect_timeout_seconds,
        timeout_seconds=timeout_seconds,
        session=session,
    )


def _execute_single_custom_api_request(
    *,
    method: str,
    step_key: str,
    base_url: str,
    path: str,
    query_params: dict[str, Any],
    body_json: dict[str, Any] | None,
    auth_payload: dict[str, Any],
    max_response_bytes: int,
    checkpointing: dict[str, Any],
    response_handling: dict[str, Any],
    normalization: dict[str, Any],
    connect_timeout_seconds: int,
    timeout_seconds: int,
    session: requests.Session | None = None,
) -> _ConnectorStepExecutionResult:
    """Execute one non-paginated outbound request for a compiled connector step."""
    json_result = _perform_json_request(
        method=method,
        base_url=base_url,
        path=path,
        query_params=_apply_checkpoint_query_params(
            query_params=query_params,
            checkpointing=checkpointing,
        ),
        body_json=body_json,
        auth_payload=auth_payload,
        max_response_bytes=max_response_bytes,
        connect_timeout_seconds=connect_timeout_seconds,
        timeout_seconds=timeout_seconds,
        session=session,
    )
    records, payload_summary = _normalize_records(
        json_result.payload,
        response_handling=response_handling,
        normalization=normalization,
    )
    return _ConnectorStepExecutionResult(
        records=records,
        summary={
            "http_status": json_result.status_code,
            "records_count": len(records),
            **_build_checkpoint_summary(
                payload=json_result.payload,
                checkpointing=checkpointing,
                step_key=step_key,
            ),
            **payload_summary,
        },
        response_hash=json_result.response_hash,
    )


def _perform_json_request(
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
) -> _JsonRequestResult:
    """Execute one outbound request and return the validated JSON payload."""
    request_url = _build_request_url(base_url=base_url, path=path)
    return _perform_json_request_to_url(
        method=method,
        request_url=request_url,
        query_params=query_params,
        body_json=body_json,
        auth_payload=auth_payload,
        max_response_bytes=max_response_bytes,
        connect_timeout_seconds=connect_timeout_seconds,
        timeout_seconds=timeout_seconds,
        session=session,
    )


def _perform_json_request_to_url(
    *,
    method: str,
    request_url: str,
    query_params: dict[str, Any] | None,
    body_json: dict[str, Any] | None,
    auth_payload: dict[str, Any],
    max_response_bytes: int,
    connect_timeout_seconds: int,
    timeout_seconds: int,
    session: requests.Session | None = None,
) -> _JsonRequestResult:
    """Execute one outbound request to one fully resolved URL."""
    _reserve_execution_request()
    destination = _validate_destination_url(request_url)
    headers = _build_auth_headers(
        auth_payload,
        connect_timeout_seconds=connect_timeout_seconds,
        timeout_seconds=timeout_seconds,
        session=session,
    )
    headers = {
        **headers,
        **_ACTIVE_STATIC_REQUEST_HEADERS.get(),
    }
    headers["Host"] = _destination_host_header(destination)
    effective_connect_timeout = _clamp_execution_timeout(connect_timeout_seconds)
    effective_read_timeout = _clamp_execution_timeout(timeout_seconds)

    request_kwargs = {
        "params": _apply_auth_query_params(
            query_params=query_params,
            auth_payload=auth_payload,
        ),
        "headers": headers,
        "timeout": (effective_connect_timeout, effective_read_timeout),
        "allow_redirects": False,
        "stream": True,
    }
    with _destination_transport(
        request_url=request_url,
        destination=destination,
        session=session,
    ) as transport:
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

        try:
            _raise_for_error_response(response)

            content_length = _parse_content_length_header(response.headers.get("Content-Length"))
            if content_length is not None and content_length > max_response_bytes:
                raise WorkerExecutionError(
                    category="response_too_large",
                    message="Remote API response exceeded the configured size limit.",
                    retryable=False,
                )

            content_type = str(response.headers.get("Content-Type") or "").lower()
            if not _is_supported_json_response_content_type(content_type):
                raise WorkerExecutionError(
                    category="invalid_response_content_type",
                    message="Remote API response must be JSON.",
                    retryable=False,
                    details={"content_type": content_type},
                )

            response_bytes = _read_bounded_response_bytes(
                response=response,
                max_response_bytes=max_response_bytes,
            )
            try:
                payload = json.loads(response_bytes)
            except json.JSONDecodeError as exc:
                raise WorkerExecutionError(
                    category="invalid_response_json",
                    message="Remote API response could not be parsed as JSON.",
                    retryable=False,
                ) from exc

            _check_execution_time()
            response_hash = sha256(response_bytes).hexdigest()
            return _JsonRequestResult(
                payload=payload,
                status_code=response.status_code,
                response_hash=response_hash,
            )
        finally:
            close = getattr(response, "close", None)
            if callable(close):
                close()


def _execute_page_number_paginated_request(
    *,
    method: str,
    step_key: str,
    base_url: str,
    path: str,
    query_params: dict[str, Any],
    body_json: dict[str, Any] | None,
    auth_payload: dict[str, Any],
    max_response_bytes: int,
    checkpointing: dict[str, Any],
    response_handling: dict[str, Any],
    normalization: dict[str, Any],
    page_param: str,
    start_page: int,
    max_pages: int,
    continuation: dict[str, Any],
    connect_timeout_seconds: int,
    timeout_seconds: int,
    session: requests.Session | None = None,
) -> _ConnectorStepExecutionResult:
    """Execute one bounded page-number pagination loop."""
    if not page_param:
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="Worker page-number pagination requires a page parameter name.",
            retryable=False,
        )
    if start_page < 1 or max_pages < 1:
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="Worker page-number pagination requires start_page and max_pages >= 1.",
            retryable=False,
        )

    combined_records: list[dict[str, Any]] = []
    page_hashes: list[str] = []
    seen_nonempty_page_hashes: set[str] = set()
    pages_fetched = 0
    last_http_status = 200
    stopped_reason = "max_pages_reached"
    normalized_query_params = _apply_checkpoint_query_params(
        query_params=query_params,
        checkpointing=checkpointing,
    )
    checkpoint_summary: dict[str, Any] = {}

    for page_offset in range(max_pages):
        current_page = start_page + page_offset
        page_query_params = {
            **normalized_query_params,
            page_param: current_page,
        }
        page_result = _execute_single_custom_api_request(
            method=method,
            step_key=step_key,
            base_url=base_url,
            path=path,
            query_params=page_query_params,
            body_json=body_json,
            auth_payload=auth_payload,
            max_response_bytes=max_response_bytes,
            checkpointing=checkpointing,
            response_handling=response_handling,
            normalization=normalization,
            connect_timeout_seconds=connect_timeout_seconds,
            timeout_seconds=timeout_seconds,
            session=session,
        )
        checkpoint_summary = _merge_checkpoint_summary(
            checkpoint_summary=checkpoint_summary,
            page_summary=page_result.summary.get("checkpoint", {}) or {},
        )
        pages_fetched += 1
        last_http_status = int(page_result.summary.get("http_status", 200) or 200)
        page_hashes.append(page_result.response_hash)
        if not page_result.records:
            stopped_reason = "empty_page"
            break
        if page_result.response_hash in seen_nonempty_page_hashes:
            raise WorkerExecutionError(
                category="invalid_response_shape",
                message=(
                    "Remote API repeated page content during page-number "
                    "pagination."
                ),
                retryable=False,
            )
        seen_nonempty_page_hashes.add(page_result.response_hash)
        _extend_bounded_step_records(
            combined_records=combined_records,
            new_records=page_result.records,
            details={
                "step_key": step_key,
                "stage": "page_number_pagination",
                "pages_fetched": pages_fetched,
            },
        )

    return _ConnectorStepExecutionResult(
        records=combined_records,
        summary={
            "http_status": last_http_status,
            "records_count": len(combined_records),
            **({"checkpoint": checkpoint_summary} if checkpoint_summary else {}),
            "pagination": {
                "mode": "page_number",
                "page_param": page_param,
                "start_page": start_page,
                "max_pages": max_pages,
                "pages_fetched": pages_fetched,
                "stopped_reason": stopped_reason,
                **(
                    {
                        "continuation": {
                            "request_step_key": step_key,
                            "mode": "page_number",
                            "has_more": stopped_reason == "max_pages_reached",
                            "resume_value": start_page + pages_fetched,
                        }
                    }
                    if continuation
                    else {}
                ),
            },
        },
        response_hash=_combine_response_hashes(page_hashes),
    )


def _execute_offset_limit_paginated_request(
    *,
    method: str,
    step_key: str,
    base_url: str,
    path: str,
    query_params: dict[str, Any],
    body_json: dict[str, Any] | None,
    auth_payload: dict[str, Any],
    max_response_bytes: int,
    checkpointing: dict[str, Any],
    response_handling: dict[str, Any],
    normalization: dict[str, Any],
    offset_param: str,
    limit_param: str,
    start_offset: int,
    omit_initial_offset: bool,
    page_size: int,
    max_pages: int,
    continuation: dict[str, Any],
    connect_timeout_seconds: int,
    timeout_seconds: int,
    session: requests.Session | None = None,
) -> _ConnectorStepExecutionResult:
    """Execute one bounded offset-limit pagination loop."""
    if not offset_param:
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="Worker offset-limit pagination requires an offset parameter name.",
            retryable=False,
        )
    if not limit_param:
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="Worker offset-limit pagination requires a limit parameter name.",
            retryable=False,
        )
    if start_offset < 0 or page_size < 1 or max_pages < 1:
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="Worker offset-limit pagination requires start_offset >= 0 and page_size/max_pages >= 1.",
            retryable=False,
        )

    combined_records: list[dict[str, Any]] = []
    page_hashes: list[str] = []
    pages_fetched = 0
    last_http_status = 200
    stopped_reason = "max_pages_reached"
    normalized_query_params = _apply_checkpoint_query_params(
        query_params=query_params,
        checkpointing=checkpointing,
    )
    checkpoint_summary: dict[str, Any] = {}

    for page_offset in range(max_pages):
        current_offset = start_offset + (page_offset * page_size)
        page_query_params = {
            **normalized_query_params,
            limit_param: page_size,
        }
        if not (omit_initial_offset and current_offset == 0):
            page_query_params[offset_param] = current_offset
        page_result = _execute_single_custom_api_request(
            method=method,
            step_key=step_key,
            base_url=base_url,
            path=path,
            query_params=page_query_params,
            body_json=body_json,
            auth_payload=auth_payload,
            max_response_bytes=max_response_bytes,
            checkpointing=checkpointing,
            response_handling=response_handling,
            normalization=normalization,
            connect_timeout_seconds=connect_timeout_seconds,
            timeout_seconds=timeout_seconds,
            session=session,
        )
        checkpoint_summary = _merge_checkpoint_summary(
            checkpoint_summary=checkpoint_summary,
            page_summary=page_result.summary.get("checkpoint", {}) or {},
        )
        page_record_count = len(page_result.records)
        pages_fetched += 1
        last_http_status = int(page_result.summary.get("http_status", 200) or 200)
        page_hashes.append(page_result.response_hash)
        _extend_bounded_step_records(
            combined_records=combined_records,
            new_records=page_result.records,
            details={
                "step_key": step_key,
                "stage": "offset_limit_pagination",
                "pages_fetched": pages_fetched,
            },
        )
        if page_record_count == 0:
            stopped_reason = "empty_page"
            break
        if page_record_count < page_size:
            stopped_reason = "short_page"
            break

    return _ConnectorStepExecutionResult(
        records=combined_records,
        summary={
            "http_status": last_http_status,
            "records_count": len(combined_records),
            **({"checkpoint": checkpoint_summary} if checkpoint_summary else {}),
            "pagination": {
                "mode": "offset_limit",
                "offset_param": offset_param,
                "limit_param": limit_param,
                "start_offset": start_offset,
                "page_size": page_size,
                "max_pages": max_pages,
                "pages_fetched": pages_fetched,
                "stopped_reason": stopped_reason,
                **(
                    {
                        "continuation": {
                            "request_step_key": step_key,
                            "mode": "offset_limit",
                            "has_more": stopped_reason == "max_pages_reached",
                            "resume_value": start_offset + (pages_fetched * page_size),
                        }
                    }
                    if continuation
                    else {}
                ),
            },
        },
        response_hash=_combine_response_hashes(page_hashes),
    )


def _execute_cursor_token_paginated_request(
    *,
    method: str,
    step_key: str,
    base_url: str,
    path: str,
    query_params: dict[str, Any],
    body_json: dict[str, Any] | None,
    auth_payload: dict[str, Any],
    max_response_bytes: int,
    checkpointing: dict[str, Any],
    response_handling: dict[str, Any],
    normalization: dict[str, Any],
    cursor_param: str,
    next_cursor_path: str,
    page_size_param: str,
    page_size: int | None,
    max_pages: int,
    connect_timeout_seconds: int,
    timeout_seconds: int,
    session: requests.Session | None = None,
) -> _ConnectorStepExecutionResult:
    """Execute one bounded cursor-token pagination loop."""
    if not cursor_param:
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="Worker cursor-token pagination requires a cursor parameter name.",
            retryable=False,
        )
    if not next_cursor_path:
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="Worker cursor-token pagination requires a next-cursor response path.",
            retryable=False,
        )
    if page_size is not None and (not page_size_param or page_size < 1):
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="Worker cursor-token pagination requires page_size_param and page_size >= 1 when page size is configured.",
            retryable=False,
        )
    if max_pages < 1:
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="Worker cursor-token pagination requires max_pages >= 1.",
            retryable=False,
        )

    combined_records: list[dict[str, Any]] = []
    page_hashes: list[str] = []
    seen_cursor_tokens: set[str] = set()
    pages_fetched = 0
    last_http_status = 200
    stopped_reason = "max_pages_reached"
    normalized_query_params = _apply_checkpoint_query_params(
        query_params=query_params,
        checkpointing=checkpointing,
    )
    current_cursor = normalized_query_params.get(cursor_param)
    checkpoint_summary = _build_checkpoint_summary(
        payload={},
        checkpointing=checkpointing,
        step_key=step_key,
    ).get("checkpoint", {})
    if current_cursor not in ("", None):
        seen_cursor_tokens.add(str(current_cursor))

    for _page_index in range(max_pages):
        page_query_params = dict(normalized_query_params)
        if page_size_param and page_size is not None:
            page_query_params[page_size_param] = page_size
        if current_cursor not in ("", None):
            page_query_params[cursor_param] = current_cursor
        else:
            page_query_params.pop(cursor_param, None)

        page_json_result = _perform_json_request(
            method=method,
            base_url=base_url,
            path=path,
            query_params=page_query_params,
            body_json=body_json,
            auth_payload=auth_payload,
            max_response_bytes=max_response_bytes,
            connect_timeout_seconds=connect_timeout_seconds,
            timeout_seconds=timeout_seconds,
            session=session,
        )
        page_records, _ = _normalize_records(
            page_json_result.payload,
            response_handling=response_handling,
            normalization=normalization,
        )
        checkpoint_summary = _merge_checkpoint_summary(
            checkpoint_summary=checkpoint_summary,
            page_summary=_build_checkpoint_summary(
                payload=page_json_result.payload,
                checkpointing=checkpointing,
                step_key=step_key,
            ).get("checkpoint", {}),
        )
        pages_fetched += 1
        last_http_status = page_json_result.status_code
        page_hashes.append(page_json_result.response_hash)
        _extend_bounded_step_records(
            combined_records=combined_records,
            new_records=page_records,
            details={
                "step_key": step_key,
                "stage": "cursor_token_pagination",
                "pages_fetched": pages_fetched,
            },
        )
        if not page_records:
            stopped_reason = "empty_page"
            break

        next_cursor_value = _resolve_payload_reference(
            payload=page_json_result.payload,
            reference=next_cursor_path,
        )
        normalized_next_cursor = _normalize_cursor_token(
            value=next_cursor_value,
            next_cursor_path=next_cursor_path,
        )
        if normalized_next_cursor is _MISSING:
            stopped_reason = "missing_cursor"
            break

        next_cursor_key = str(normalized_next_cursor)
        if next_cursor_key in seen_cursor_tokens:
            stopped_reason = "duplicate_cursor"
            break
        seen_cursor_tokens.add(next_cursor_key)
        current_cursor = normalized_next_cursor

    return _ConnectorStepExecutionResult(
        records=combined_records,
        summary={
            "http_status": last_http_status,
            "records_count": len(combined_records),
            **({"checkpoint": checkpoint_summary} if checkpoint_summary else {}),
            "pagination": {
                "mode": "cursor_token",
                "cursor_param": cursor_param,
                "next_cursor_path": next_cursor_path,
                "page_size_param": page_size_param,
                "page_size": page_size,
                "max_pages": max_pages,
                "pages_fetched": pages_fetched,
                "stopped_reason": stopped_reason,
            },
        },
        response_hash=_combine_response_hashes(page_hashes),
    )


def _execute_next_link_paginated_request(
    *,
    method: str,
    step_key: str,
    base_url: str,
    path: str,
    query_params: dict[str, Any],
    body_json: dict[str, Any] | None,
    auth_payload: dict[str, Any],
    max_response_bytes: int,
    checkpointing: dict[str, Any],
    response_handling: dict[str, Any],
    normalization: dict[str, Any],
    next_link_path: str,
    max_pages: int,
    connect_timeout_seconds: int,
    timeout_seconds: int,
    session: requests.Session | None = None,
) -> _ConnectorStepExecutionResult:
    """Execute one bounded next-link pagination loop."""
    if method.upper() != "GET":
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="Worker next-link pagination is supported for GET requests only.",
            retryable=False,
        )
    if not next_link_path:
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="Worker next-link pagination requires a next-link response path.",
            retryable=False,
        )
    if max_pages < 1:
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="Worker next-link pagination requires max_pages >= 1.",
            retryable=False,
        )

    combined_records: list[dict[str, Any]] = []
    page_hashes: list[str] = []
    seen_request_urls: set[str] = set()
    pages_fetched = 0
    last_http_status = 200
    stopped_reason = "max_pages_reached"
    current_request_url = _build_request_url(base_url=base_url, path=path)
    current_query_params: dict[str, Any] | None = _apply_checkpoint_query_params(
        query_params=query_params,
        checkpointing=checkpointing,
    )
    checkpoint_summary = _build_checkpoint_summary(
        payload={},
        checkpointing=checkpointing,
        step_key=step_key,
    ).get("checkpoint", {})
    seen_request_urls.add(
        _build_effective_request_url(
            request_url=current_request_url,
            query_params=current_query_params,
        )
    )

    for _page_index in range(max_pages):
        page_json_result = _perform_json_request_to_url(
            method=method,
            request_url=current_request_url,
            query_params=current_query_params,
            body_json=body_json,
            auth_payload=auth_payload,
            max_response_bytes=max_response_bytes,
            connect_timeout_seconds=connect_timeout_seconds,
            timeout_seconds=timeout_seconds,
            session=session,
        )
        page_records, _ = _normalize_records(
            page_json_result.payload,
            response_handling=response_handling,
            normalization=normalization,
        )
        checkpoint_summary = _merge_checkpoint_summary(
            checkpoint_summary=checkpoint_summary,
            page_summary=_build_checkpoint_summary(
                payload=page_json_result.payload,
                checkpointing=checkpointing,
                step_key=step_key,
            ).get("checkpoint", {}),
        )
        pages_fetched += 1
        last_http_status = page_json_result.status_code
        page_hashes.append(page_json_result.response_hash)
        _extend_bounded_step_records(
            combined_records=combined_records,
            new_records=page_records,
            details={
                "step_key": step_key,
                "stage": "next_link_pagination",
                "pages_fetched": pages_fetched,
            },
        )
        if not page_records:
            stopped_reason = "empty_page"
            break

        next_link_value = _resolve_payload_reference(
            payload=page_json_result.payload,
            reference=next_link_path,
        )
        normalized_next_link = _normalize_next_link(
            value=next_link_value,
            next_link_path=next_link_path,
        )
        if normalized_next_link is _MISSING:
            stopped_reason = "missing_next_link"
            break

        next_request_url = _resolve_next_link_request_url(
            connector_base_url=base_url,
            current_request_url=current_request_url,
            next_link=str(normalized_next_link),
            next_link_path=next_link_path,
        )
        if next_request_url in seen_request_urls:
            stopped_reason = "duplicate_next_link"
            break
        seen_request_urls.add(next_request_url)
        current_request_url = next_request_url
        current_query_params = None

    return _ConnectorStepExecutionResult(
        records=combined_records,
        summary={
            "http_status": last_http_status,
            "records_count": len(combined_records),
            **({"checkpoint": checkpoint_summary} if checkpoint_summary else {}),
            "pagination": {
                "mode": "next_link",
                "next_link_path": next_link_path,
                "max_pages": max_pages,
                "pages_fetched": pages_fetched,
                "stopped_reason": stopped_reason,
            },
        },
        response_hash=_combine_response_hashes(page_hashes),
    )


def _combine_response_hashes(response_hashes: list[str]) -> str:
    """Combine per-page response hashes into one deterministic digest."""
    digest = sha256()
    for response_hash in response_hashes:
        digest.update(str(response_hash).encode("utf-8"))
    return digest.hexdigest()


def _normalize_checkpointing_config(
    *,
    checkpointing: dict[str, Any] | None,
    method: str,
    step_key: str,
) -> dict[str, Any]:
    """Validate one bounded checkpointing configuration for one step."""
    normalized_checkpointing = checkpointing or {}
    if not isinstance(normalized_checkpointing, dict):
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="Worker checkpointing configuration must be a JSON object.",
            retryable=False,
        )

    checkpoint_mode = str(normalized_checkpointing.get("mode") or "").strip()
    if not checkpoint_mode:
        return {}
    if checkpoint_mode != "query_param_value":
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="Worker checkpointing mode is not supported.",
            retryable=False,
            details={"mode": checkpoint_mode},
        )
    if method.upper() != "GET":
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="Worker checkpoint query-param sync is supported for GET requests only.",
            retryable=False,
        )

    request_param = str(normalized_checkpointing.get("request_param") or "").strip()
    response_path = str(normalized_checkpointing.get("response_path") or "").strip()
    if not request_param or not response_path:
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="Worker checkpointing requires request_param and response_path.",
            retryable=False,
        )

    current_value = _normalize_checkpoint_value(
        value=normalized_checkpointing.get("current_value"),
        details_key="current_value",
    )
    return {
        "mode": "query_param_value",
        "step_key": str(step_key or "").strip(),
        "request_param": request_param,
        "response_path": response_path,
        "current_value": current_value if current_value is not _MISSING else "",
    }


def _apply_checkpoint_query_params(
    *,
    query_params: dict[str, Any],
    checkpointing: dict[str, Any],
) -> dict[str, Any]:
    """Return request query params with one current checkpoint value injected."""
    normalized_query_params = dict(query_params or {})
    if not checkpointing:
        return normalized_query_params
    current_value = checkpointing.get("current_value")
    if current_value in ("", None):
        return normalized_query_params
    normalized_query_params[str(checkpointing.get("request_param") or "")] = current_value
    return normalized_query_params


def _build_checkpoint_summary(
    *,
    payload: Any,
    checkpointing: dict[str, Any],
    step_key: str,
) -> dict[str, Any]:
    """Return one bounded checkpoint summary for a response payload."""
    if not checkpointing:
        return {}
    checkpoint_summary = {
        "mode": "query_param_value",
        "step_key": str(step_key or checkpointing.get("step_key") or "").strip(),
        "request_param": str(checkpointing.get("request_param") or "").strip(),
        "response_path": str(checkpointing.get("response_path") or "").strip(),
        "applied": checkpointing.get("current_value") not in ("", None),
    }
    current_value = checkpointing.get("current_value")
    if current_value not in ("", None):
        checkpoint_summary["current_value"] = str(current_value)

    if payload in ({}, None):
        return {"checkpoint": checkpoint_summary}

    checkpoint_value = _resolve_payload_reference(
        payload=payload,
        reference=str(checkpointing.get("response_path") or "").strip(),
    )
    normalized_next_value = _normalize_checkpoint_value(
        value=checkpoint_value,
        details_key="response_path",
    )
    if normalized_next_value is not _MISSING:
        checkpoint_summary["next_value"] = str(normalized_next_value)
    return {"checkpoint": checkpoint_summary}


def _merge_checkpoint_summary(
    *,
    checkpoint_summary: dict[str, Any],
    page_summary: dict[str, Any],
) -> dict[str, Any]:
    """Merge one per-page checkpoint summary into one step summary."""
    if not page_summary:
        return checkpoint_summary
    if not checkpoint_summary:
        return dict(page_summary)
    merged_summary = dict(checkpoint_summary)
    for key, value in page_summary.items():
        if key == "next_value" and value in ("", None):
            continue
        merged_summary[key] = value
    return merged_summary


def _normalize_checkpoint_value(*, value: Any, details_key: str) -> str | object:
    """Normalize one checkpoint value into a string-safe scalar."""
    if value is _MISSING or value in ("", None):
        return _MISSING
    if isinstance(value, bool):
        raise WorkerExecutionError(
            category="invalid_response_shape",
            message="Remote API checkpoint values must be strings or numbers.",
            retryable=False,
            details={details_key: value},
        )
    if isinstance(value, (str, int, float)):
        normalized_value = str(value).strip()
        return normalized_value or _MISSING
    raise WorkerExecutionError(
        category="invalid_response_shape",
        message="Remote API checkpoint values must be strings or numbers.",
        retryable=False,
        details={details_key: value},
    )


def _build_effective_request_url(
    *,
    request_url: str,
    query_params: dict[str, Any] | None,
) -> str:
    """Return one fully prepared request URL including query parameters."""
    prepared_request = requests.Request(
        method="GET",
        url=request_url,
        params=query_params,
    ).prepare()
    return str(prepared_request.url)


def _normalize_cursor_token(*, value: Any, next_cursor_path: str) -> Any:
    """Normalize one extracted cursor token into a request-safe scalar."""
    if value is _MISSING or value in ("", None):
        return _MISSING
    if isinstance(value, bool):
        raise WorkerExecutionError(
            category="invalid_response_shape",
            message="Remote API cursor token must be a string or number.",
            retryable=False,
            details={"next_cursor_path": next_cursor_path},
        )
    if isinstance(value, (str, int, float)):
        return value
    raise WorkerExecutionError(
        category="invalid_response_shape",
        message="Remote API cursor token must be a string or number.",
        retryable=False,
        details={"next_cursor_path": next_cursor_path},
    )


def _normalize_next_link(*, value: Any, next_link_path: str) -> str | object:
    """Normalize one extracted next-link value into a URL string."""
    if value is _MISSING:
        return _MISSING
    if value in ("", None):
        return _MISSING
    if not isinstance(value, str):
        raise WorkerExecutionError(
            category="invalid_response_shape",
            message="Remote API next-link value must be a string.",
            retryable=False,
            details={"next_link_path": next_link_path},
        )
    normalized_value = value.strip()
    if not normalized_value:
        return _MISSING
    return normalized_value


def _resolve_next_link_request_url(
    *,
    connector_base_url: str,
    current_request_url: str,
    next_link: str,
    next_link_path: str,
) -> str:
    """Resolve one next-link value into an absolute same-origin request URL."""
    candidate_url = urljoin(current_request_url, next_link)
    _validate_destination_url(candidate_url)
    if _extract_origin(candidate_url) != _extract_origin(connector_base_url):
        raise WorkerExecutionError(
            category="invalid_response_shape",
            message="Remote API next-link URL must stay on the configured connector origin.",
            retryable=False,
            details={"next_link_path": next_link_path},
        )
    return candidate_url


def _extract_origin(request_url: str) -> tuple[str, str, int]:
    """Return one normalized `(scheme, host, port)` tuple for a URL."""
    parsed = urlparse(request_url)
    scheme = str(parsed.scheme or "").strip().lower()
    host = str(parsed.hostname or "").strip().lower()
    if scheme == "https":
        default_port = 443
    elif scheme == "http":
        default_port = 80
    else:
        default_port = -1
    return scheme, host, parsed.port or default_port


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


def _read_bounded_response_bytes(
    *,
    response: requests.Response,
    max_response_bytes: int,
) -> bytes:
    """Read one streamed response body without exceeding the configured byte cap."""
    response_bytes = bytearray()
    for chunk in response.iter_content(chunk_size=65536):
        _check_execution_time()
        if not chunk:
            continue
        response_bytes.extend(chunk)
        if len(response_bytes) > max_response_bytes:
            raise WorkerExecutionError(
                category="response_too_large",
                message="Remote API response exceeded the configured size limit.",
                retryable=False,
            )
    _check_execution_time()
    return bytes(response_bytes)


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


def _normalize_request_path(path: Any) -> str:
    """Require connector request paths to stay relative to the configured origin."""
    normalized_path = str(path or "").strip()
    if not normalized_path.startswith("/"):
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="Worker source path must begin with '/'.",
            retryable=False,
        )
    parsed_path = urlparse(normalized_path)
    if parsed_path.scheme or parsed_path.netloc or parsed_path.username or parsed_path.password:
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="Worker source path must be a slash-prefixed relative path.",
            retryable=False,
        )
    return normalized_path


def _normalize_static_request_headers(value: object) -> dict[str, str]:
    """Return the bounded non-secret provider headers accepted by the worker."""
    if value in (None, ""):
        return {}
    if not isinstance(value, dict) or len(value) > MAX_STATIC_REQUEST_HEADERS:
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="Worker provider request headers are invalid.",
            retryable=False,
        )

    normalized_headers: dict[str, str] = {}
    for raw_name, raw_value in value.items():
        normalized_name = str(raw_name or "").strip().lower()
        canonical_name = SUPPORTED_STATIC_REQUEST_HEADERS.get(normalized_name)
        if (
            canonical_name is None
            or canonical_name in normalized_headers
            or not isinstance(raw_value, str)
        ):
            raise WorkerExecutionError(
                category="invalid_request_configuration",
                message="Worker provider request headers are invalid.",
                retryable=False,
            )

        normalized_value = raw_value.strip()
        if (
            not normalized_value
            or len(normalized_value) > MAX_STATIC_REQUEST_HEADER_VALUE_LENGTH
            or "\r" in normalized_value
            or "\n" in normalized_value
            or (
                canonical_name == "Accept"
                and normalized_value not in SUPPORTED_ACCEPT_HEADER_VALUES
            )
            or (
                canonical_name == "X-GitHub-Api-Version"
                and not GITHUB_API_VERSION_PATTERN.fullmatch(normalized_value)
            )
        ):
            raise WorkerExecutionError(
                category="invalid_request_configuration",
                message="Worker provider request headers are invalid.",
                retryable=False,
            )
        normalized_headers[canonical_name] = normalized_value

    return normalized_headers


def _is_supported_json_response_content_type(value: object) -> bool:
    """Return whether one response uses an explicitly supported JSON media type."""
    media_type = str(value or "").split(";", 1)[0].strip().lower()
    return media_type in SUPPORTED_JSON_RESPONSE_MEDIA_TYPES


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


def _build_auth_headers(
    auth_payload: dict[str, Any],
    *,
    connect_timeout_seconds: int,
    timeout_seconds: int,
    session: requests.Session | None,
) -> dict[str, str]:
    """Return the outbound auth headers for one worker request."""
    auth_strategy = _get_auth_strategy(auth_payload)
    public_config = auth_payload.get("public_config", {}) or {}
    if auth_strategy in {"", "none"}:
        return {"Accept": "application/json"}
    if auth_strategy == "static_bearer":
        secret_value = _resolve_auth_secret_value(auth_payload, binding_key="token")
        return {
            "Accept": "application/json",
            "Authorization": f"Bearer {secret_value}",
        }
    if auth_strategy == "static_header":
        header_name = str(public_config.get("header_name") or "").strip()
        if not header_name:
            raise WorkerExecutionError(
                category="invalid_request_configuration",
                message="API key header auth requires a header name.",
                retryable=False,
            )
        secret_value = _resolve_auth_secret_value(auth_payload, binding_key="secret")
        return {
            "Accept": "application/json",
            header_name: secret_value,
        }
    if auth_strategy == "static_query":
        return {"Accept": "application/json"}
    if auth_strategy == "basic_auth":
        username = str(public_config.get("username") or "").strip()
        if not username:
            raise WorkerExecutionError(
                category="invalid_request_configuration",
                message="Basic auth requires a username.",
                retryable=False,
            )
        password = _resolve_auth_secret_value(auth_payload, binding_key="password")
        credentials = base64.b64encode(
            f"{username}:{password}".encode("utf-8")
        ).decode("ascii")
        return {
            "Accept": "application/json",
            "Authorization": f"Basic {credentials}",
        }
    if auth_strategy == "oauth2_client_credentials":
        access_token = _resolve_oauth2_client_credentials_access_token(
            auth_payload,
            public_config=public_config,
            connect_timeout_seconds=connect_timeout_seconds,
            timeout_seconds=timeout_seconds,
            session=session,
        )
        return {
            "Accept": "application/json",
            "Authorization": f"Bearer {access_token}",
        }
    raise WorkerExecutionError(
        category="unsupported_auth_mode",
        message="The worker runtime does not support this auth mode.",
        retryable=False,
    )


def _apply_auth_query_params(
    *,
    query_params: dict[str, Any] | None,
    auth_payload: dict[str, Any],
) -> dict[str, Any] | None:
    """Return request query params with any auth query parameter applied."""
    auth_strategy = _get_auth_strategy(auth_payload)
    public_config = auth_payload.get("public_config", {}) or {}
    normalized_query_params = dict(query_params or {})
    if auth_strategy != "static_query":
        return normalized_query_params if normalized_query_params else query_params

    query_param_name = str(public_config.get("query_param_name") or "").strip()
    if not query_param_name:
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="API key query auth requires a query parameter name.",
            retryable=False,
        )
    normalized_query_params[query_param_name] = _resolve_auth_secret_value(
        auth_payload,
        binding_key="secret",
    )
    return normalized_query_params


def _get_auth_strategy(auth_payload: dict[str, Any]) -> str:
    """Return one normalized auth strategy from current or legacy payloads."""
    legacy_mode = str(auth_payload.get("mode") or "").strip()
    if legacy_mode == "bearer_token":
        return "static_bearer"
    if legacy_mode == "api_key_header":
        return "static_header"
    if legacy_mode == "api_key_query":
        return "static_query"
    return str(auth_payload.get("strategy") or legacy_mode or "").strip()


def _resolve_auth_secret_value(
    auth_payload: dict[str, Any],
    *,
    binding_key: str,
) -> str:
    """Resolve one secret value locally from the worker environment."""
    secret_backend = str(auth_payload.get("secret_backend") or "environment").strip().lower()
    if secret_backend not in {"", "environment"}:
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="The worker runtime does not support this secret backend.",
            retryable=False,
            details={"secret_backend": secret_backend},
        )

    secret_bindings = auth_payload.get("secret_bindings", {}) or {}
    locator_value = secret_bindings.get(binding_key)
    if locator_value in ("", None):
        legacy_locator = auth_payload.get("reference_key") or auth_payload.get("env_var") or ""
        locator_value = legacy_locator
    reference_key = _normalize_environment_reference_key(locator_value, binding_key=binding_key)
    secret_value = str(os.getenv(reference_key, "") or "")
    if not secret_value:
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="Worker auth configuration points at a missing local secret reference.",
            retryable=False,
            details={"binding": binding_key},
    )
    return secret_value


def _resolve_oauth2_client_credentials_access_token(
    auth_payload: dict[str, Any],
    *,
    public_config: dict[str, Any],
    connect_timeout_seconds: int,
    timeout_seconds: int,
    session: requests.Session | None,
) -> str:
    """Resolve one OAuth2 client-credentials access token from the token endpoint."""
    token_url = str(public_config.get("token_url") or "").strip()
    if not token_url:
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="OAuth2 client credentials auth requires a token URL.",
            retryable=False,
        )
    _reserve_execution_request()
    destination = _validate_destination_url(token_url)

    form_data = {
        "grant_type": "client_credentials",
        "client_id": _resolve_auth_secret_value(auth_payload, binding_key="client_id"),
        "client_secret": _resolve_auth_secret_value(
            auth_payload,
            binding_key="client_secret",
        ),
    }
    scope = str(public_config.get("scope") or "").strip()
    audience = str(public_config.get("audience") or "").strip()
    if scope:
        form_data["scope"] = scope
    if audience:
        form_data["audience"] = audience

    with _destination_transport(
        request_url=token_url,
        destination=destination,
        session=session,
    ) as transport:
        response = transport.post(
            token_url,
            data=form_data,
            headers={
                "Accept": "application/json",
                "Content-Type": "application/x-www-form-urlencoded",
                "Host": _destination_host_header(destination),
            },
            timeout=(
                _clamp_execution_timeout(connect_timeout_seconds),
                _clamp_execution_timeout(timeout_seconds),
            ),
            allow_redirects=False,
            stream=True,
        )
        try:
            if response.status_code in {400, 401, 403}:
                raise WorkerExecutionError(
                    category="source_authentication_failed",
                    message=f"OAuth2 token endpoint returned HTTP {response.status_code}.",
                    retryable=False,
                    details={"http_status": response.status_code},
                )
            if response.status_code >= 400:
                raise WorkerExecutionError(
                    category="remote_api_error",
                    message=f"OAuth2 token endpoint returned HTTP {response.status_code}.",
                    retryable=False,
                    details={"http_status": response.status_code},
                )

            content_length = _parse_content_length_header(response.headers.get("Content-Length"))
            if (
                content_length is not None
                and content_length > MAX_OAUTH_TOKEN_RESPONSE_BYTES
            ):
                raise WorkerExecutionError(
                    category="response_too_large",
                    message="OAuth2 token endpoint response exceeded the configured size limit.",
                    retryable=False,
                )

            content_type = str(response.headers.get("Content-Type") or "").lower()
            if "application/json" not in content_type:
                raise WorkerExecutionError(
                    category="invalid_response_content_type",
                    message="OAuth2 token endpoint response must be JSON.",
                    retryable=False,
                    details={"content_type": content_type},
                )

            response_bytes = _read_bounded_response_bytes(
                response=response,
                max_response_bytes=MAX_OAUTH_TOKEN_RESPONSE_BYTES,
            )
            try:
                payload = json.loads(response_bytes)
            except json.JSONDecodeError as exc:
                raise WorkerExecutionError(
                    category="remote_response_invalid",
                    message="OAuth2 token endpoint returned invalid JSON.",
                    retryable=False,
                ) from exc

            access_token = str((payload or {}).get("access_token") or "").strip()
            if not access_token:
                raise WorkerExecutionError(
                    category="remote_response_invalid",
                    message="OAuth2 token endpoint response did not include access_token.",
                    retryable=False,
                )
            _check_execution_time()
            return access_token
        finally:
            close = getattr(response, "close", None)
            if callable(close):
                close()


def _normalize_environment_reference_key(reference_key: Any, *, binding_key: str) -> str:
    """Require environment-backed auth references to use an upper-case env-var key."""
    normalized_reference_key = str(reference_key or "").strip()
    if not normalized_reference_key:
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="Worker auth configuration is missing a secret binding locator.",
            retryable=False,
            details={"binding": binding_key},
        )
    if not ENVIRONMENT_REFERENCE_PATTERN.fullmatch(normalized_reference_key):
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="Worker auth binding locators must be valid upper-case environment variable names.",
            retryable=False,
            details={"binding": binding_key},
        )
    return normalized_reference_key


def _validate_destination_url(request_url: str) -> _ResolvedDestination:
    """Validate a URL and return one public address for connection pinning."""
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
        literal_ip = ipaddress.ip_address(host)
        _validate_public_ip(literal_ip)
        return _ResolvedDestination(
            hostname=host,
            port=parsed.port or 443,
            ip_address=str(literal_ip),
        )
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

    resolved_addresses: list[str] = []
    for entry in address_info:
        resolved_ip = str(entry[4][0]).strip()
        normalized_ip = ipaddress.ip_address(resolved_ip)
        _validate_public_ip(normalized_ip)
        canonical_ip = str(normalized_ip)
        if canonical_ip not in resolved_addresses:
            resolved_addresses.append(canonical_ip)

    if not resolved_addresses:
        raise WorkerExecutionError(
            category="destination_resolution_failed",
            message="Worker could not resolve the request host.",
            retryable=True,
        )

    return _ResolvedDestination(
        hostname=host,
        port=parsed.port or 443,
        ip_address=resolved_addresses[0],
    )


@contextmanager
def _destination_transport(
    *,
    request_url: str,
    destination: _ResolvedDestination,
    session: requests.Session | None,
):
    """Yield an injected test transport or a production DNS-pinned session."""
    del request_url
    if session is not None:
        yield session
        return

    transport = requests.Session()
    transport.trust_env = False
    transport.mount(
        "https://",
        _PinnedHTTPSAdapter(destination=destination),
    )
    try:
        yield transport
    finally:
        transport.close()


def _destination_host_header(destination: _ResolvedDestination) -> str:
    """Return the original destination authority for the HTTP Host header."""
    hostname = destination.hostname
    if ":" in hostname and not hostname.startswith("["):
        hostname = f"[{hostname}]"
    if destination.port == 443:
        return hostname
    return f"{hostname}:{destination.port}"


def _reserve_execution_request() -> None:
    """Reserve one request from the active execution-wide budget, when set."""
    budget = _ACTIVE_EXECUTION_BUDGET.get()
    if budget is not None:
        budget.reserve_request()


def _check_execution_time() -> None:
    """Fail when the active execution-wide monotonic deadline has elapsed."""
    budget = _ACTIVE_EXECUTION_BUDGET.get()
    if budget is not None:
        budget.check_time()


def _clamp_execution_timeout(timeout_seconds: int) -> float:
    """Clamp one socket timeout to the active execution's remaining time."""
    budget = _ACTIVE_EXECUTION_BUDGET.get()
    if budget is None:
        return float(timeout_seconds)
    return budget.clamp_timeout(timeout_seconds)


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


def _normalize_records(
    payload: Any,
    *,
    response_handling: dict[str, Any] | None = None,
    normalization: dict[str, Any] | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Normalize a JSON response into the current core `output.records` contract."""
    normalized_response_handling = response_handling or {}
    if not isinstance(normalized_response_handling, dict):
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="Worker response handling must be a JSON object.",
            retryable=False,
        )

    records_path = str(normalized_response_handling.get("records_path") or "").strip()
    extracted_payload = payload
    if records_path and records_path != "$":
        extracted_payload = _resolve_payload_reference(payload=payload, reference=records_path)
        if extracted_payload is _MISSING:
            raise WorkerExecutionError(
                category="invalid_response_shape",
                message="Remote API response did not match the configured records path.",
                retryable=False,
                details={"records_path": records_path},
            )

    normalized_records, summary = _normalize_extracted_payload(extracted_payload)
    if len(normalized_records) > MAX_OUTPUT_RECORDS_PER_STEP:
        _raise_step_record_limit_exceeded(
            details={
                "stage": "records_extraction",
                **({"records_path": records_path} if records_path else {}),
            }
        )
    normalized_records, expansion_summary = _expand_child_records(
        normalized_records,
        response_handling=normalized_response_handling,
    )
    normalized_records, normalization_summary = _apply_normalization(
        normalized_records,
        normalization=normalization,
    )
    result_summary = {
        **summary,
        **expansion_summary,
        **normalization_summary,
    }
    if records_path:
        result_summary["records_path"] = records_path
    return normalized_records, result_summary


def _normalize_extracted_payload(payload: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Normalize one extracted response payload into routable records."""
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


def _expand_child_records(
    records: list[dict[str, Any]],
    *,
    response_handling: dict[str, Any],
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Expand nested child records from each parent record when configured."""
    child_records_path = str(response_handling.get("child_records_path") or "").strip()
    if not child_records_path:
        return records, {}

    preserved_parent_fields = response_handling.get("preserved_parent_fields", []) or []
    if not isinstance(preserved_parent_fields, list):
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="Worker response handling preserved parent fields must be a JSON array.",
            retryable=False,
        )

    expanded_records: list[dict[str, Any]] = []
    for parent_record in records:
        child_payload = _resolve_payload_reference(
            payload=parent_record,
            reference=child_records_path,
        )
        if child_payload is _MISSING:
            raise WorkerExecutionError(
                category="invalid_response_shape",
                message="Remote API response did not match the configured child records path.",
                retryable=False,
                details={"child_records_path": child_records_path},
            )

        child_records, _summary = _normalize_extracted_payload(child_payload)
        parent_context = _build_parent_context(
            parent_record=parent_record,
            preserved_parent_fields=preserved_parent_fields,
        )
        for child_record in child_records:
            if len(expanded_records) >= MAX_OUTPUT_RECORDS_PER_STEP:
                _raise_step_record_limit_exceeded(
                    details={
                        "stage": "child_record_expansion",
                        "child_records_path": child_records_path,
                    }
                )
            expanded_record = dict(child_record)
            if parent_context:
                if "parent_context" in expanded_record:
                    raise WorkerExecutionError(
                        category="invalid_response_shape",
                        message="Expanded child records may not already define parent_context.",
                        retryable=False,
                    )
                expanded_record["parent_context"] = deepcopy(parent_context)
            expanded_records.append(expanded_record)

    return expanded_records, {
        "child_records_path": child_records_path,
        "parent_records_count": len(records),
        "child_records_count": len(expanded_records),
        "preserved_parent_fields_count": len(preserved_parent_fields),
    }


def _build_parent_context(
    *,
    parent_record: dict[str, Any],
    preserved_parent_fields: list[Any],
) -> dict[str, Any]:
    """Build one explicit parent-context payload for expanded child records."""
    parent_context: dict[str, Any] = {}
    for preserved_parent_field in preserved_parent_fields:
        field_path = str(preserved_parent_field or "").strip()
        if not field_path:
            raise WorkerExecutionError(
                category="invalid_request_configuration",
                message="Worker preserved parent fields must not be blank.",
                retryable=False,
            )
        field_value = _resolve_payload_reference(
            payload=parent_record,
            reference=field_path,
        )
        if field_value is _MISSING:
            raise WorkerExecutionError(
                category="invalid_response_shape",
                message="Remote API response did not match the configured preserved parent field.",
                retryable=False,
                details={"source_path": field_path},
            )
        _set_payload_reference(
            payload=parent_context,
            reference=field_path,
            value=field_value,
        )
    return parent_context


def _apply_normalization(
    records: list[dict[str, Any]],
    *,
    normalization: dict[str, Any] | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Apply one bounded normalization contract to extracted records."""
    normalized_config = normalization or {}
    if not isinstance(normalized_config, dict):
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="Worker normalization configuration must be a JSON object.",
            retryable=False,
        )

    normalization_mode = str(
        normalized_config.get("mode") or "records_contract_v1"
    ).strip()
    if normalization_mode != "records_contract_v1":
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="Worker normalization mode is not supported.",
            retryable=False,
            details={"mode": normalization_mode},
        )

    field_allowlist = normalized_config.get("field_allowlist", []) or []
    field_coercions = normalized_config.get("field_coercions", []) or []
    field_mappings = normalized_config.get("field_mappings", []) or []
    if not isinstance(field_allowlist, list):
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="Worker normalization field allowlist must be a JSON array.",
            retryable=False,
        )
    if len(field_allowlist) > MAX_FIELD_ALLOWLIST_ENTRIES_PER_STEP:
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="Worker normalization field allowlist exceeds the approved entry limit.",
            retryable=False,
        )
    normalized_allowlist = []
    for field_name in field_allowlist:
        normalized_field_name = (
            field_name.strip() if isinstance(field_name, str) else ""
        )
        if not normalized_field_name:
            raise WorkerExecutionError(
                category="invalid_request_configuration",
                message="Worker normalization field allowlist entries must be non-empty strings.",
                retryable=False,
            )
        normalized_allowlist.append(normalized_field_name)
    if len(set(normalized_allowlist)) != len(normalized_allowlist):
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="Worker normalization field allowlist entries must be unique.",
            retryable=False,
        )
    if not isinstance(field_mappings, list):
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="Worker normalization field mappings must be a JSON array.",
            retryable=False,
        )
    if not isinstance(field_coercions, list):
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="Worker normalization field coercions must be a JSON array.",
            retryable=False,
        )
    if not field_mappings and not field_coercions and not normalized_allowlist:
        return records, {"normalization_mode": normalization_mode}

    normalized_records = [dict(record) for record in records]
    field_mapping_applied_count = 0
    for mapping in field_mappings:
        if not isinstance(mapping, dict):
            raise WorkerExecutionError(
                category="invalid_request_configuration",
                message="Worker normalization field mappings must use JSON objects.",
                retryable=False,
            )
        output_field = str(mapping.get("output_field") or "").strip()
        source_path = str(mapping.get("source_path") or "").strip()
        has_constant_value = "constant_value" in mapping
        if not output_field:
            raise WorkerExecutionError(
                category="invalid_request_configuration",
                message="Worker normalization field mappings require an output field.",
                retryable=False,
            )
        if bool(source_path) == bool(has_constant_value):
            raise WorkerExecutionError(
                category="invalid_request_configuration",
                message="Worker normalization field mappings require exactly one of source_path or constant_value.",
                retryable=False,
            )

        for record in normalized_records:
            mapped_value = mapping.get("constant_value", _MISSING)
            if source_path:
                mapped_value = _resolve_payload_reference(
                    payload=record,
                    reference=source_path,
                )
                if mapped_value is _MISSING:
                    raise WorkerExecutionError(
                        category="invalid_response_shape",
                        message="Remote API response did not match the configured normalization source path.",
                        retryable=False,
                        details={"source_path": source_path},
                    )
            _set_payload_reference(
                payload=record,
                reference=output_field,
                value=mapped_value,
            )
            field_mapping_applied_count += 1

    applied_count = 0
    for coercion in field_coercions:
        if not isinstance(coercion, dict):
            raise WorkerExecutionError(
                category="invalid_request_configuration",
                message="Worker normalization field coercions must use JSON objects.",
                retryable=False,
            )
        field_reference = str(coercion.get("field") or "").strip()
        coercion_target = str(coercion.get("coerce_to") or "").strip().lower()
        if not field_reference:
            raise WorkerExecutionError(
                category="invalid_request_configuration",
                message="Worker normalization field coercions require a field reference.",
                retryable=False,
            )
        if not coercion_target:
            raise WorkerExecutionError(
                category="invalid_request_configuration",
                message="Worker normalization field coercions require a target type.",
                retryable=False,
            )

        for record in normalized_records:
            current_value = _resolve_payload_reference(
                payload=record,
                reference=field_reference,
            )
            if current_value is _MISSING:
                continue
            coerced_value = _coerce_normalized_value(
                value=current_value,
                coerce_to=coercion_target,
                field_reference=field_reference,
            )
            if _assign_payload_reference(
                payload=record,
                reference=field_reference,
                value=coerced_value,
            ):
                applied_count += 1

    if normalized_allowlist:
        normalized_records = [
            {
                field_name: record[field_name]
                for field_name in normalized_allowlist
                if field_name in record
            }
            for record in normalized_records
        ]

    return normalized_records, {
        "normalization_mode": normalization_mode,
        "field_allowlist_count": len(normalized_allowlist),
        "field_projection_applied": bool(normalized_allowlist),
        "field_mappings_count": len(field_mappings),
        "field_mappings_applied": field_mapping_applied_count,
        "field_coercions_count": len(field_coercions),
        "field_coercions_applied": applied_count,
    }


def _coerce_normalized_value(
    *,
    value: Any,
    coerce_to: str,
    field_reference: str,
) -> Any:
    """Coerce one extracted value to the configured target type."""
    if coerce_to == "integer":
        coerced_value = _coerce_integer(value)
    elif coerce_to == "number":
        coerced_value = _coerce_number(value)
    elif coerce_to == "boolean":
        coerced_value = _coerce_boolean(value)
    elif coerce_to == "string":
        coerced_value = _coerce_string(value)
    elif coerce_to == "string_list":
        coerced_value = _coerce_string_list(value)
    else:
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="Worker normalization coercion target is not supported.",
            retryable=False,
            details={"coerce_to": coerce_to},
        )
    if coerced_value is _MISSING:
        raise WorkerExecutionError(
            category="invalid_response_shape",
            message="Remote API response could not be coerced to the configured field type.",
            retryable=False,
            details={
                "field": field_reference,
                "coerce_to": coerce_to,
            },
        )
    return coerced_value


def _coerce_integer(value: Any) -> int | object:
    """Coerce one value to an integer."""
    if isinstance(value, bool):
        return _MISSING
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(value) if value.is_integer() else _MISSING
    if isinstance(value, str):
        normalized_value = value.strip()
        if not normalized_value:
            return _MISSING
        try:
            parsed_value = int(normalized_value)
        except ValueError:
            return _MISSING
        return parsed_value
    return _MISSING


def _coerce_number(value: Any) -> int | float | object:
    """Coerce one value to a numeric type."""
    if isinstance(value, bool):
        return _MISSING
    if isinstance(value, (int, float)):
        return value
    if isinstance(value, str):
        normalized_value = value.strip()
        if not normalized_value:
            return _MISSING
        try:
            parsed_int = int(normalized_value)
        except ValueError:
            try:
                return float(normalized_value)
            except ValueError:
                return _MISSING
        return parsed_int
    return _MISSING


def _coerce_boolean(value: Any) -> bool | object:
    """Coerce one value to a boolean."""
    if isinstance(value, bool):
        return value
    if isinstance(value, int):
        if value in {0, 1}:
            return bool(value)
        return _MISSING
    if isinstance(value, float):
        if value in {0.0, 1.0}:
            return bool(int(value))
        return _MISSING
    if isinstance(value, str):
        normalized_value = value.strip().lower()
        if normalized_value in {"true", "1", "yes", "y", "on"}:
            return True
        if normalized_value in {"false", "0", "no", "n", "off"}:
            return False
        return _MISSING
    return _MISSING


def _coerce_string(value: Any) -> str:
    """Coerce one value to a string."""
    if isinstance(value, str):
        return value
    if isinstance(value, (dict, list)):
        return json.dumps(value)
    return str(value)


def _coerce_string_list(value: Any) -> list[str] | object:
    """Coerce one value to a list of strings."""
    if isinstance(value, str):
        return [segment.strip() for segment in value.split(",") if segment.strip()]
    if isinstance(value, list):
        return [_coerce_string(item) for item in value]
    if value in (None, ""):
        return []
    if isinstance(value, (dict, tuple, set)):
        return _MISSING
    return [_coerce_string(value)]


def _assign_payload_reference(*, payload: Any, reference: str, value: Any) -> bool:
    """Assign one dotted payload reference when the target path exists."""
    segments = [part for part in str(reference or "").strip().split(".") if part]
    if not segments:
        return False

    current: Any = payload
    for segment in segments[:-1]:
        if isinstance(current, dict):
            if segment not in current:
                return False
            current = current[segment]
            continue
        if isinstance(current, list) and segment.isdigit():
            index = int(segment)
            if index >= len(current):
                return False
            current = current[index]
            continue
        return False

    final_segment = segments[-1]
    if isinstance(current, dict):
        if final_segment not in current:
            return False
        current[final_segment] = value
        return True
    if isinstance(current, list) and final_segment.isdigit():
        index = int(final_segment)
        if index >= len(current):
            return False
        current[index] = value
        return True
    return False


def _set_payload_reference(*, payload: Any, reference: str, value: Any) -> None:
    """Assign one dotted payload reference, creating nested object paths as needed."""
    segments = [part for part in str(reference or "").strip().split(".") if part]
    if not segments:
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="Worker normalization output fields must not be empty.",
            retryable=False,
        )

    current: Any = payload
    for segment in segments[:-1]:
        if not isinstance(current, dict):
            raise WorkerExecutionError(
                category="invalid_request_configuration",
                message="Worker normalization output fields must target object paths only.",
                retryable=False,
                details={"output_field": reference},
            )
        nested_value = current.get(segment)
        if nested_value is None:
            nested_value = {}
            current[segment] = nested_value
        elif not isinstance(nested_value, dict):
            raise WorkerExecutionError(
                category="invalid_request_configuration",
                message="Worker normalization output fields must target object paths only.",
                retryable=False,
                details={"output_field": reference},
            )
        current = nested_value

    if not isinstance(current, dict):
        raise WorkerExecutionError(
            category="invalid_request_configuration",
            message="Worker normalization output fields must target object paths only.",
            retryable=False,
            details={"output_field": reference},
        )
    current[segments[-1]] = value


def _resolve_payload_reference(*, payload: Any, reference: str) -> Any:
    """Resolve one dotted response path from the source payload."""
    current: Any = payload
    for segment in [part for part in str(reference or "").strip().split(".") if part]:
        if isinstance(current, dict):
            if segment not in current:
                return _MISSING
            current = current[segment]
            continue
        if isinstance(current, list) and segment.isdigit():
            index = int(segment)
            if index >= len(current):
                return _MISSING
            current = current[index]
            continue
        return _MISSING
    return current
