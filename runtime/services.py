"""Worker-cycle services for claiming and executing connector jobs."""

from __future__ import annotations

from dataclasses import dataclass
import logging
from typing import Callable

import requests

from connectors.custom_api import (
    WorkerExecutionError,
    execute_custom_api_execution_plan,
    execute_custom_api_get,
    execute_custom_api_linear_steps,
)
from tenarie_client.client import (
    ClaimedConnectorJobSummary,
    ClaimedWorkflowPreviewRunSummary,
    TenarieCoreClient,
)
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
    """Claim eligible jobs and preview runs, then process them serially."""
    runtime_client = client or build_tenarie_client(settings=settings)
    claimed_jobs = runtime_client.claim_jobs(
        worker_id=settings.worker_id,
        capability_keys=settings.capability_keys,
        max_jobs=settings.max_jobs,
    )
    claimed_preview_runs = runtime_client.claim_preview_runs(
        worker_id=settings.worker_id,
        capability_keys=settings.capability_keys,
        max_runs=settings.max_jobs,
    )
    if not claimed_jobs and not claimed_preview_runs:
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

    for preview_run in claimed_preview_runs:
        try:
            succeeded = process_claimed_preview_run(
                preview_run=preview_run,
                settings=settings,
                client=runtime_client,
                session=session,
            )
        except Exception:
            logger.exception(
                "Unexpected worker failure while processing workflow preview run",
                extra={
                    "preview_run_id": preview_run.preview_run_id,
                    "worker_id": settings.worker_id,
                },
            )
            error_count += 1
        else:
            if not succeeded:
                error_count += 1
                continue
            succeeded_count += 1

    return WorkerCycleResult(
        claimed_count=len(claimed_jobs) + len(claimed_preview_runs),
        dispatched_count=0,
        succeeded_count=succeeded_count,
        error_count=error_count,
    )


def dispatch_claim_cycle(
    *,
    settings: WorkerRuntimeSettings,
    client: TenarieCoreClient | None = None,
    enqueue_job: Callable[[dict[str, str]], None] | None = None,
    enqueue_preview_run: Callable[[dict[str, str]], None] | None = None,
) -> WorkerCycleResult:
    """Claim eligible jobs and preview runs, then dispatch them to Celery."""
    runtime_client = client or build_tenarie_client(settings=settings)
    claimed_jobs = runtime_client.claim_jobs(
        worker_id=settings.worker_id,
        capability_keys=settings.capability_keys,
        max_jobs=settings.max_jobs,
    )
    claimed_preview_runs = runtime_client.claim_preview_runs(
        worker_id=settings.worker_id,
        capability_keys=settings.capability_keys,
        max_runs=settings.max_jobs,
    )
    if not claimed_jobs and not claimed_preview_runs:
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

    preview_run_enqueue = enqueue_preview_run or _enqueue_claimed_preview_run
    for preview_run in claimed_preview_runs:
        try:
            preview_run_enqueue(preview_run.to_payload())
        except Exception:
            logger.exception(
                "Failed to dispatch claimed workflow preview run to Celery",
                extra={
                    "preview_run_id": preview_run.preview_run_id,
                    "worker_id": settings.worker_id,
                },
            )
            _submit_preview_execution_error(
                client=runtime_client,
                preview_run_id=preview_run.preview_run_id,
                worker_id=settings.worker_id,
                category="executor_dispatch_failed",
                message="Failed to dispatch the claimed preview run to the worker executor.",
                retryable=True,
            )
            error_count += 1
        else:
            dispatched_count += 1

    return WorkerCycleResult(
        claimed_count=len(claimed_jobs) + len(claimed_preview_runs),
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
    try:
        execution_result = _execute_source_payload(
            source_payload=source_payload,
            settings=settings,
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


def process_claimed_preview_run(
    *,
    preview_run: ClaimedWorkflowPreviewRunSummary,
    settings: WorkerRuntimeSettings,
    client: TenarieCoreClient,
    session: requests.Session | None = None,
) -> bool:
    """Process one already-claimed workflow preview run."""
    client.send_preview_heartbeat(
        preview_run_id=preview_run.preview_run_id,
        worker_id=settings.worker_id,
        message=settings.heartbeat_message,
        metrics={},
    )
    config_payload = client.fetch_preview_run_config(
        preview_run_id=preview_run.preview_run_id,
        worker_id=settings.worker_id,
    )
    source_payload = config_payload.get("source", {}) or {}
    source_summary = summarize_source_payload(source_payload)

    try:
        execution_result = _execute_source_payload(
            source_payload=source_payload,
            settings=settings,
            session=session,
        )
    except WorkerExecutionError as exc:
        logger.warning(
            "Worker execution failed for workflow preview run",
            extra={
                "preview_run_id": preview_run.preview_run_id,
                "worker_id": settings.worker_id,
                "error_category": exc.category,
                "retryable": exc.retryable,
                "source": source_summary,
                "error_details": sanitize_error_details(exc.details),
            },
        )
        _submit_preview_execution_error(
            client=client,
            preview_run_id=preview_run.preview_run_id,
            worker_id=settings.worker_id,
            category=exc.category,
            message=exc.message,
            retryable=exc.retryable,
            details=exc.details,
        )
        return False
    except requests.RequestException as exc:
        logger.warning(
            "Worker transport request failed for workflow preview run",
            extra={
                "preview_run_id": preview_run.preview_run_id,
                "worker_id": settings.worker_id,
                "exception_type": exc.__class__.__name__,
                "source": source_summary,
            },
        )
        _submit_preview_execution_error(
            client=client,
            preview_run_id=preview_run.preview_run_id,
            worker_id=settings.worker_id,
            category="transport_error",
            message="Transport error while calling the remote API.",
            retryable=True,
            details={"exception_type": exc.__class__.__name__},
        )
        return False

    logger.info(
        "Worker execution succeeded for workflow preview run",
        extra={
            "preview_run_id": preview_run.preview_run_id,
            "worker_id": settings.worker_id,
            "source": source_summary,
            "records_count": execution_result.summary.get("records_count", 0),
        },
    )
    client.submit_preview_result(
        preview_run_id=preview_run.preview_run_id,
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


def claim_workflow_preview_runs(
    *,
    settings: WorkerRuntimeSettings,
    client: TenarieCoreClient | None = None,
) -> tuple[TenarieCoreClient, list[ClaimedWorkflowPreviewRunSummary]]:
    """Claim workflow preview runs for one worker runtime."""
    runtime_client = client or build_tenarie_client(settings=settings)
    claimed_preview_runs = runtime_client.claim_preview_runs(
        worker_id=settings.worker_id,
        capability_keys=settings.capability_keys,
        max_runs=settings.max_jobs,
    )
    return runtime_client, claimed_preview_runs


def build_tenarie_client(*, settings: WorkerRuntimeSettings) -> TenarieCoreClient:
    """Create the Tenarie Core client for one worker process."""
    return TenarieCoreClient(
        base_url=settings.tenarie_core_base_url,
        api_token=settings.tenarie_worker_api_token,
        allow_insecure_http=settings.allow_insecure_dev_core_transport,
        allowed_insecure_hosts=settings.insecure_dev_core_hosts,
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


def _submit_preview_execution_error(
    *,
    client: TenarieCoreClient,
    preview_run_id: str,
    worker_id: str,
    category: str,
    message: str,
    retryable: bool,
    details: dict | None = None,
) -> None:
    """Submit one structured worker preview error payload back to core."""
    sanitized_details = sanitize_error_details(details)
    client.submit_preview_result(
        preview_run_id=preview_run_id,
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


def _enqueue_claimed_preview_run(preview_run_payload: dict[str, str]) -> None:
    """Enqueue one claimed preview run for executor-side processing."""
    from .tasks import execute_claimed_preview_run_task

    execute_claimed_preview_run_task.delay(preview_run_payload)


def _execute_source_payload(
    *,
    source_payload: dict,
    settings: WorkerRuntimeSettings,
    session: requests.Session | None = None,
):
    """Execute one worker source payload through the supported generic runtime."""
    capability_key = str(source_payload.get("capability_key") or "").strip()
    execution_plan = source_payload.get("execution_plan", {}) or {}

    if isinstance(execution_plan, dict) and execution_plan:
        return execute_custom_api_execution_plan(
            source_payload,
            connect_timeout_seconds=settings.connect_timeout_seconds,
            read_timeout_seconds=settings.read_timeout_seconds,
            session=session,
        )
    if capability_key == "custom_api:linear_steps":
        return execute_custom_api_linear_steps(
            source_payload,
            connect_timeout_seconds=settings.connect_timeout_seconds,
            read_timeout_seconds=settings.read_timeout_seconds,
            session=session,
        )
    if capability_key == "custom_api:get_json":
        return execute_custom_api_get(
            source_payload,
            connect_timeout_seconds=settings.connect_timeout_seconds,
            read_timeout_seconds=settings.read_timeout_seconds,
            session=session,
        )
    raise WorkerExecutionError(
        category="unsupported_connector_action",
        message="The worker runtime does not support this capability.",
        retryable=False,
    )
