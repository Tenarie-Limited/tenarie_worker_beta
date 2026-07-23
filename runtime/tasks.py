"""Celery tasks for the connector worker runtime."""

from __future__ import annotations

from celery import shared_task
import requests

from .services import (
    build_tenarie_client,
    process_claim_cycle,
    process_claimed_job,
    process_claimed_provider_operation_job,
    process_claimed_preview_run,
)
from .worker_settings import WorkerRuntimeSettings
from tenarie_client.client import (
    ClaimedConnectorJobSummary,
    ClaimedProviderOperationJobSummary,
    ClaimedWorkflowPreviewRunSummary,
)


@shared_task(
    bind=True,
    autoretry_for=(requests.RequestException,),
    retry_backoff=True,
    retry_backoff_max=300,
    retry_jitter=True,
    max_retries=5,
)
def poll_connector_jobs_task(self):
    """Run one claim-and-process cycle through Celery."""
    process_claim_cycle(settings=WorkerRuntimeSettings.from_env())


@shared_task(
    bind=True,
    autoretry_for=(requests.RequestException,),
    retry_backoff=True,
    retry_backoff_max=300,
    retry_jitter=True,
    max_retries=5,
    soft_time_limit=660,
    time_limit=720,
)
def execute_claimed_job_task(self, job_payload: dict[str, str]) -> bool:
    """Execute one already-claimed connector job inside the Celery worker."""
    settings = WorkerRuntimeSettings.from_env()
    job = ClaimedConnectorJobSummary.from_payload(job_payload)
    return process_claimed_job(
        job=job,
        settings=settings,
        client=build_tenarie_client(settings=settings),
    )


@shared_task(
    bind=True,
    autoretry_for=(requests.RequestException,),
    retry_backoff=True,
    retry_backoff_max=300,
    retry_jitter=True,
    max_retries=5,
    soft_time_limit=660,
    time_limit=720,
)
def execute_claimed_preview_run_task(self, preview_run_payload: dict[str, str]) -> bool:
    """Execute one already-claimed workflow preview run inside the Celery worker."""
    settings = WorkerRuntimeSettings.from_env()
    preview_run = ClaimedWorkflowPreviewRunSummary.from_payload(preview_run_payload)
    return process_claimed_preview_run(
        preview_run=preview_run,
        settings=settings,
        client=build_tenarie_client(settings=settings),
    )


@shared_task(
    bind=True,
    autoretry_for=(requests.RequestException,),
    retry_backoff=True,
    retry_backoff_max=300,
    retry_jitter=True,
    max_retries=5,
    soft_time_limit=660,
    time_limit=720,
)
def execute_claimed_provider_operation_job_task(
    self,
    job_payload: dict[str, str],
) -> bool:
    """Execute one already-claimed short provider-operation job."""
    del self
    settings = WorkerRuntimeSettings.from_env()
    job = ClaimedProviderOperationJobSummary.from_payload(job_payload)
    return process_claimed_provider_operation_job(
        job=job,
        settings=settings,
        client=build_tenarie_client(settings=settings),
    )
