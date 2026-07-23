"""Deterministic adapter used to prove the durable operation lifecycle."""

from __future__ import annotations

import hashlib

from .custom_api import WorkerExecutionError

SYNTHETIC_ASYNC_CAPABILITY = "synthetic_async:v1"
_SUPPORTED_PHASES = {"submit", "status", "download", "normalize"}


def execute_synthetic_provider_operation(config_payload: dict) -> dict:
    """Return metadata-only output for one deterministic provider-operation phase."""
    capability_key = str(config_payload.get("capability_key") or "").strip()
    phase = str(config_payload.get("phase") or "").strip().lower()
    operation = config_payload.get("operation", {}) or {}
    config = operation.get("config", {}) or {}
    if capability_key != SYNTHETIC_ASYNC_CAPABILITY or phase not in _SUPPORTED_PHASES:
        raise WorkerExecutionError(
            category="unsupported_provider_operation",
            message="The worker does not support this provider-operation capability.",
            retryable=False,
        )
    if not isinstance(config, dict):
        raise WorkerExecutionError(
            category="invalid_provider_operation_config",
            message="Provider-operation configuration must be a JSON object.",
            retryable=False,
        )
    if str(config.get("failure_phase") or "").strip().lower() == phase:
        raise WorkerExecutionError(
            category="synthetic_provider_failure",
            message=f"Synthetic provider failure during {phase}.",
            retryable=False,
            details={"phase": phase},
        )

    operation_id = str(config_payload.get("provider_operation_id") or "").strip()
    provider_reference = str(operation.get("provider_reference") or "").strip()
    processing_polls = _bounded_int(config.get("processing_polls"), default=1, maximum=10)
    records_count = _bounded_int(config.get("records_count"), default=3, maximum=10_000)
    bytes_count = _bounded_int(
        config.get("bytes_count"),
        default=256,
        maximum=1_073_741_824,
    )

    if phase == "submit":
        return {
            "state": "processing" if processing_polls else "ready",
            "provider_operation_id": f"synthetic:{operation_id}",
            "progress": {"completed": 0, "total": max(1, processing_polls)},
        }
    if not provider_reference:
        raise WorkerExecutionError(
            category="missing_provider_operation_reference",
            message="The provider operation is missing its remote reference.",
            retryable=False,
        )
    if phase == "status":
        poll_attempt_count = _bounded_int(
            operation.get("poll_attempt_count"),
            default=0,
            maximum=100,
        )
        completed = poll_attempt_count + 1
        return {
            "state": "ready" if completed >= processing_polls else "processing",
            "provider_operation_id": provider_reference,
            "progress": {
                "completed": min(completed, max(1, processing_polls)),
                "total": max(1, processing_polls),
            },
        }
    if phase == "download":
        return {
            "state": "downloaded",
            "provider_operation_id": provider_reference,
            "records_count": records_count,
            "chunks_count": 1 if records_count else 0,
            "bytes_count": bytes_count,
            "response_hash": _reference_hash(provider_reference),
        }
    return {
        "state": "completed",
        "provider_operation_id": provider_reference,
        "records_count": records_count,
        "chunks_count": 1 if records_count else 0,
        "bytes_count": bytes_count,
        "response_hash": _reference_hash(provider_reference),
    }


def _bounded_int(value, *, default: int, maximum: int) -> int:
    """Return one non-negative bounded integer or fail closed."""
    try:
        normalized = int(default if value is None else value)
    except (TypeError, ValueError) as exc:
        raise WorkerExecutionError(
            category="invalid_provider_operation_config",
            message="Synthetic provider counters must be whole numbers.",
            retryable=False,
        ) from exc
    if normalized < 0 or normalized > maximum:
        raise WorkerExecutionError(
            category="invalid_provider_operation_config",
            message="Synthetic provider counter is outside its allowed range.",
            retryable=False,
        )
    return normalized


def _reference_hash(provider_reference: str) -> str:
    """Return a stable digest without retaining the provider reference."""
    return f"sha256:{hashlib.sha256(provider_reference.encode('utf-8')).hexdigest()}"
