"""Worker-cycle services for claiming and executing connector jobs."""

from __future__ import annotations

from dataclasses import dataclass
import logging
from typing import Callable

import requests

from connectors.custom_api import (
    WorkerExecutionError,
    execute_custom_api_get,
    execute_custom_api_linear_steps,
)
from tenarie_client.client import ClaimedConnectorJobSummary, TenarieCoreClient
from observability.redaction import sanitize_error_details, summarize_source_payload

from .worker_settings import WorkerRuntimeSettings

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class WorkerCycleResult:
    """Summary of one worker claim-and-process cycle."""

    claimed_count: int = 0
    dispatched_count: int = 0
    succeeded_count: int = 0
    error_count: int = 0


def process_claim_cycle(
    *,
    settings: WorkerRuntimeSettings,
    client: TenarieCoreClient | None = None,
    session: requests.Session | None = None,
) -> WorkerCycleResult:
    """Claim eligible jobs and process them serially."""
    runtime_client, claimed_jobs = claim_connector_jobs(
        settings=settings,
        client=client,
    )
    if not claimed_jobs:
        return WorkerCycleResult(
            claimed_count=0,
            dispatched_count=0,
            succeeded_count=0,
            error_count=0,
        )

    succeeded_count = 0
    error_count = 0

    for job in claimed_jobs:
        try:
            succeeded = process_claimed_job(
                job=job,
                settings=settings,
                client=runtime_client,
                session=session,
            )
        except Exception:
            logger.exception(
                "Unexpected worker failure while processing connector job",
                extra={"job_id": job.job_id, "worker_id": settings.worker_id},
            )
            error_count += 1
        else:
            if not succeeded:
                error_count += 1
                continue
            succeeded_count += 1

    return WorkerCycleResult(
        claimed_count=len(claimed_jobs),
        dispatched_count=0,
        succeeded_count=succeeded_count,
        error_count=error_count,
    )


def dispatch_claim_cycle(
    *,
    settings: WorkerRuntimeSettings,
    client: TenarieCoreClient | None = None,
    enqueue_job: Callable[[dict[str, str]], None] | None = None,
) -> WorkerCycleResult:
    """Claim eligible jobs and dispatch them to Celery for execution."""
    runtime_client, claimed_jobs = claim_connector_jobs(
        settings=settings,
        client=client,
    )
    if not claimed_jobs:
        return WorkerCycleResult(
            claimed_count=0,
            dispatched_count=0,
            succeeded_count=0,
            error_count=0,
        )

    job_enqueue = enqueue_job or _enqueue_claimed_job
    dispatched_count = 0
    error_count = 0

    for job in claimed_jobs:
        try:
            job_enqueue(job.to_payload())
        except Exception:
            logger.exception(
                "Failed to dispatch claimed connector job to Celery",
                extra={"job_id": job.job_id, "worker_id": settings.worker_id},
            )
            _submit_execution_error(
                client=runtime_client,
                job_id=job.job_id,
                worker_id=settings.worker_id,
                category="executor_dispatch_failed",
                message="Failed to dispatch the claimed job to the worker executor.",
                retryable=True,
            )
            error_count += 1
        else:
            dispatched_count += 1

    return WorkerCycleResult(
        claimed_count=len(claimed_jobs),
        dispatched_count=dispatched_count,
        succeeded_count=0,
        error_count=error_count,
    )


def process_claimed_job(
    *,
    job: ClaimedConnectorJobSummary,
    settings: WorkerRuntimeSettings,
    client: TenarieCoreClient,
    session: requests.Session | None = None,
) -> bool:
    """Process one already-claimed connector job."""
    client.send_heartbeat(
        job_id=job.job_id,
        worker_id=settings.worker_id,
        message=settings.heartbeat_message,
        metrics={},
    )
    config_payload = client.fetch_job_config(
        job_id=job.job_id,
        worker_id=settings.worker_id,
    )
    source_payload = config_payload.get("source", {}) or {}
    source_summary = summarize_source_payload(source_payload)
    capability_key = str(source_payload.get("capability_key") or "").strip()

    if capability_key not in {"custom_api:get_json", "custom_api:linear_steps"}:
        logger.warning(
            "Worker received unsupported connector capability",
            extra={
                "job_id": job.job_id,
                "worker_id": settings.worker_id,
                "source": source_summary,
            },
        )
        _submit_execution_error(
            client=client,
            job_id=job.job_id,
            worker_id=settings.worker_id,
            category="unsupported_connector_action",
            message="The worker runtime does not support this capability.",
            retryable=False,
        )
        return False

    try:
        if capability_key == "custom_api:linear_steps":
            execution_result = execute_custom_api_linear_steps(
                source_payload,
                connect_timeout_seconds=settings.connect_timeout_seconds,
                read_timeout_seconds=settings.read_timeout_seconds,
                session=session,
            )
        else:
            execution_result = execute_custom_api_get(
                source_payload,
                connect_timeout_seconds=settings.connect_timeout_seconds,
                read_timeout_seconds=settings.read_timeout_seconds,
                session=session,
            )
    except WorkerExecutionError as exc:
        logger.warning(
            "Worker execution failed for connector job",
            extra={
                "job_id": job.job_id,
                "worker_id": settings.worker_id,
                "error_category": exc.category,
                "retryable": exc.retryable,
                "source": source_summary,
                "error_details": sanitize_error_details(exc.details),
            },
        )
        _submit_execution_error(
            client=client,
            job_id=job.job_id,
            worker_id=settings.worker_id,
            category=exc.category,
            message=exc.message,
            retryable=exc.retryable,
            details=exc.details,
        )
        return False
    except requests.RequestException as exc:
        logger.warning(
            "Worker transport request failed for connector job",
            extra={
                "job_id": job.job_id,
                "worker_id": settings.worker_id,
                "exception_type": exc.__class__.__name__,
                "source": source_summary,
            },
        )
        _submit_execution_error(
            client=client,
            job_id=job.job_id,
            worker_id=settings.worker_id,
            category="transport_error",
            message="Transport error while calling the remote API.",
            retryable=True,
            details={"exception_type": exc.__class__.__name__},
        )
        return False

    logger.info(
        "Worker execution succeeded for connector job",
        extra={
            "job_id": job.job_id,
            "worker_id": settings.worker_id,
            "source": source_summary,
            "records_count": execution_result.summary.get("records_count", 0),
        },
    )
    client.submit_result(
        job_id=job.job_id,
        worker_id=settings.worker_id,
        status="succeeded",
        output={
            "records": execution_result.records,
            "summary": execution_result.summary,
        },
        evidence=execution_result.evidence,
    )
    return True


def claim_connector_jobs(
    *,
    settings: WorkerRuntimeSettings,
    client: TenarieCoreClient | None = None,
) -> tuple[TenarieCoreClient, list[ClaimedConnectorJobSummary]]:
    """Claim connector jobs for one worker runtime."""
    runtime_client = client or build_tenarie_client(settings=settings)
    claimed_jobs = runtime_client.claim_jobs(
        worker_id=settings.worker_id,
        capability_keys=settings.capability_keys,
        max_jobs=settings.max_jobs,
    )
    return runtime_client, claimed_jobs


def build_tenarie_client(*, settings: WorkerRuntimeSettings) -> TenarieCoreClient:
    """Create the Tenarie Core client for one worker process."""
    return TenarieCoreClient(
        base_url=settings.tenarie_core_base_url,
        api_token=settings.tenarie_worker_api_token,
        connect_timeout_seconds=settings.connect_timeout_seconds,
        read_timeout_seconds=settings.read_timeout_seconds,
    )


def _submit_execution_error(
    *,
    client: TenarieCoreClient,
    job_id: str,
    worker_id: str,
    category: str,
    message: str,
    retryable: bool,
    details: dict | None = None,
) -> None:
    """Submit one structured worker error payload back to core."""
    sanitized_details = sanitize_error_details(details)
    client.submit_result(
        job_id=job_id,
        worker_id=worker_id,
        status="error",
        error={
            "category": str(category or "").strip(),
            "message": str(message or "").strip(),
            "retryable": bool(retryable),
            "details": sanitized_details,
        },
    )


def _enqueue_claimed_job(job_payload: dict[str, str]) -> None:
    """Enqueue one claimed connector job for executor-side processing."""
    from .tasks import execute_claimed_job_task

    execute_claimed_job_task.delay(job_payload)
