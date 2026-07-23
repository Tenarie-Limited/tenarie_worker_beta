"""HTTP client for the worker-facing Tenarie Core API contract.

The client keeps the worker's control-plane HTTP behavior explicit and small:
claim work, fetch config, send heartbeats, and submit results.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Any

import requests
from runtime.core_url_policy import validate_tenarie_core_base_url


@dataclass(frozen=True)
class ClaimedConnectorJobSummary:
    """Minimal claimed-job payload returned by the Tenarie Core API."""

    job_id: str
    workflow_execution_id: str
    workflow_step_execution_id: str
    scope_type: str
    source_stream: str
    source_action: str
    capability_key: str
    partition_index: int = 1
    continuation_id: str = ""

    def to_payload(self) -> dict[str, Any]:
        """Serialize the claimed-job summary for Celery transport."""
        payload = asdict(self)
        if self.partition_index == 1 and not self.continuation_id:
            payload.pop("partition_index", None)
            payload.pop("continuation_id", None)
        return payload

    @classmethod
    def from_payload(cls, payload: dict[str, Any]) -> "ClaimedConnectorJobSummary":
        """Rebuild one claimed-job summary from a JSON-safe payload."""
        return cls(
            job_id=str(payload.get("job_id") or ""),
            workflow_execution_id=str(payload.get("workflow_execution_id") or ""),
            workflow_step_execution_id=str(payload.get("workflow_step_execution_id") or ""),
            scope_type=str(payload.get("scope_type") or ""),
            source_stream=str(payload.get("source_stream") or ""),
            source_action=str(payload.get("source_action") or ""),
            capability_key=str(payload.get("capability_key") or ""),
            partition_index=max(1, int(payload.get("partition_index") or 1)),
            continuation_id=str(payload.get("continuation_id") or ""),
        )


@dataclass(frozen=True)
class ClaimedWorkflowPreviewRunSummary:
    """Minimal claimed preview-run payload returned by the Tenarie Core API."""

    preview_run_id: str
    workflow_id: str
    scope_type: str
    source_stream: str
    source_action: str
    capability_key: str

    def to_payload(self) -> dict[str, str]:
        """Serialize the claimed preview-run summary for Celery transport."""
        return asdict(self)

    @classmethod
    def from_payload(cls, payload: dict[str, Any]) -> "ClaimedWorkflowPreviewRunSummary":
        """Rebuild one claimed preview-run summary from a JSON-safe payload."""
        return cls(
            preview_run_id=str(payload.get("preview_run_id") or ""),
            workflow_id=str(payload.get("workflow_id") or ""),
            scope_type=str(payload.get("scope_type") or ""),
            source_stream=str(payload.get("source_stream") or ""),
            source_action=str(payload.get("source_action") or ""),
            capability_key=str(payload.get("capability_key") or ""),
        )


@dataclass(frozen=True)
class ClaimedProviderOperationJobSummary:
    """Minimal short-job payload for one durable provider operation."""

    job_id: str
    provider_operation_id: str
    workflow_execution_id: str
    phase: str
    sequence: int
    capability_key: str

    def to_payload(self) -> dict[str, Any]:
        """Serialize the claimed operation job for Celery transport."""
        return asdict(self)

    @classmethod
    def from_payload(
        cls,
        payload: dict[str, Any],
    ) -> "ClaimedProviderOperationJobSummary":
        """Rebuild one claimed operation job from a JSON-safe payload."""
        return cls(
            job_id=str(payload.get("job_id") or ""),
            provider_operation_id=str(payload.get("provider_operation_id") or ""),
            workflow_execution_id=str(payload.get("workflow_execution_id") or ""),
            phase=str(payload.get("phase") or ""),
            sequence=max(1, int(payload.get("sequence") or 1)),
            capability_key=str(payload.get("capability_key") or ""),
        )


class TenarieCoreClient:
    """Small HTTP client for connector worker orchestration endpoints.

    The client validates the configured base URL up front so every later request
    inherits the same transport guarantees.
    """

    def __init__(
        self,
        *,
        base_url: str,
        api_token: str,
        allow_insecure_http: bool = False,
        allowed_insecure_hosts: list[str] | None = None,
        connect_timeout_seconds: int = 5,
        read_timeout_seconds: int = 30,
        session: requests.Session | None = None,
    ) -> None:
        self.base_url = validate_tenarie_core_base_url(
            base_url,
            allow_insecure_http=allow_insecure_http,
            allowed_insecure_hosts=allowed_insecure_hosts,
        )
        self.api_token = str(api_token or "").strip()
        self.connect_timeout_seconds = int(connect_timeout_seconds)
        self.read_timeout_seconds = int(read_timeout_seconds)
        self.session = session or requests.Session()

    def claim_jobs(
        self,
        *,
        worker_id: str,
        capability_keys: list[str],
        max_jobs: int,
    ) -> list[ClaimedConnectorJobSummary]:
        """Claim eligible connector jobs for this worker."""
        payload = self._request_json(
            "post",
            "/api/v1/workflows/connector-jobs/claim/",
            json={
                "worker_id": worker_id,
                "capability_keys": capability_keys,
                "max_jobs": max_jobs,
            },
        )
        jobs = payload.get("jobs", []) if isinstance(payload, dict) else []
        return [
            ClaimedConnectorJobSummary(
                job_id=str(job.get("job_id") or ""),
                workflow_execution_id=str(job.get("workflow_execution_id") or ""),
                workflow_step_execution_id=str(job.get("workflow_step_execution_id") or ""),
                scope_type=str(job.get("scope_type") or ""),
                source_stream=str(job.get("source_stream") or ""),
                source_action=str(job.get("source_action") or ""),
                capability_key=str(job.get("capability_key") or ""),
                partition_index=max(1, int(job.get("partition_index") or 1)),
                continuation_id=str(job.get("continuation_id") or ""),
            )
            for job in jobs
        ]

    def fetch_job_config(self, *, job_id: str, worker_id: str) -> dict[str, Any]:
        """Fetch the approved config payload for one claimed job."""
        payload = self._request_json(
            "get",
            f"/api/v1/workflows/connector-jobs/{job_id}/config/",
            params={"worker_id": worker_id},
        )
        if not isinstance(payload, dict):
            raise ValueError("Connector job config response must be a JSON object.")
        return payload

    def claim_provider_operation_jobs(
        self,
        *,
        worker_id: str,
        capability_keys: list[str],
        max_jobs: int,
    ) -> list[ClaimedProviderOperationJobSummary]:
        """Claim short jobs that advance durable provider operations."""
        payload = self._request_json(
            "post",
            "/api/v1/workflows/provider-operation-jobs/claim/",
            json={
                "worker_id": worker_id,
                "capability_keys": capability_keys,
                "max_jobs": max_jobs,
            },
        )
        jobs = payload.get("jobs", []) if isinstance(payload, dict) else []
        return [
            ClaimedProviderOperationJobSummary.from_payload(job)
            for job in jobs
        ]

    def fetch_provider_operation_job_config(
        self,
        *,
        job_id: str,
        worker_id: str,
    ) -> dict[str, Any]:
        """Fetch approved configuration for one operation phase."""
        payload = self._request_json(
            "get",
            f"/api/v1/workflows/provider-operation-jobs/{job_id}/config/",
            params={"worker_id": worker_id},
        )
        if not isinstance(payload, dict):
            raise ValueError("Provider operation config response must be an object.")
        return payload

    def claim_preview_runs(
        self,
        *,
        worker_id: str,
        capability_keys: list[str],
        max_runs: int,
    ) -> list[ClaimedWorkflowPreviewRunSummary]:
        """Claim eligible preview runs for this worker."""
        payload = self._request_json(
            "post",
            "/api/v1/workflows/preview-runs/claim/",
            json={
                "worker_id": worker_id,
                "capability_keys": capability_keys,
                "max_jobs": max_runs,
            },
        )
        preview_runs = payload.get("preview_runs", []) if isinstance(payload, dict) else []
        return [
            ClaimedWorkflowPreviewRunSummary(
                preview_run_id=str(preview_run.get("preview_run_id") or ""),
                workflow_id=str(preview_run.get("workflow_id") or ""),
                scope_type=str(preview_run.get("scope_type") or ""),
                source_stream=str(preview_run.get("source_stream") or ""),
                source_action=str(preview_run.get("source_action") or ""),
                capability_key=str(preview_run.get("capability_key") or ""),
            )
            for preview_run in preview_runs
        ]

    def fetch_preview_run_config(
        self, *, preview_run_id: str, worker_id: str
    ) -> dict[str, Any]:
        """Fetch the approved config payload for one claimed preview run."""
        payload = self._request_json(
            "get",
            f"/api/v1/workflows/preview-runs/{preview_run_id}/config/",
            params={"worker_id": worker_id},
        )
        if not isinstance(payload, dict):
            raise ValueError("Workflow preview run config response must be a JSON object.")
        return payload

    def send_heartbeat(
        self,
        *,
        job_id: str,
        worker_id: str,
        message: str,
        metrics: dict[str, Any],
    ) -> dict[str, Any]:
        """Submit a lightweight heartbeat for one claimed job."""
        payload = self._request_json(
            "post",
            f"/api/v1/workflows/connector-jobs/{job_id}/heartbeat/",
            json={
                "worker_id": worker_id,
                "message": message,
                "metrics": metrics,
            },
        )
        if not isinstance(payload, dict):
            raise ValueError("Heartbeat response must be a JSON object.")
        return payload

    def send_preview_heartbeat(
        self,
        *,
        preview_run_id: str,
        worker_id: str,
        message: str,
        metrics: dict[str, Any],
    ) -> dict[str, Any]:
        """Submit a lightweight heartbeat for one claimed preview run."""
        payload = self._request_json(
            "post",
            f"/api/v1/workflows/preview-runs/{preview_run_id}/heartbeat/",
            json={
                "worker_id": worker_id,
                "message": message,
                "metrics": metrics,
            },
        )
        if not isinstance(payload, dict):
            raise ValueError("Preview heartbeat response must be a JSON object.")
        return payload

    def send_provider_operation_heartbeat(
        self,
        *,
        job_id: str,
        worker_id: str,
        message: str,
        metrics: dict[str, Any],
    ) -> dict[str, Any]:
        """Renew the lease for one provider-operation job."""
        payload = self._request_json(
            "post",
            f"/api/v1/workflows/provider-operation-jobs/{job_id}/heartbeat/",
            json={
                "worker_id": worker_id,
                "message": message,
                "metrics": metrics,
            },
        )
        if not isinstance(payload, dict):
            raise ValueError("Provider operation heartbeat response must be an object.")
        return payload

    def submit_result(
        self,
        *,
        job_id: str,
        worker_id: str,
        status: str,
        output: dict[str, Any] | None = None,
        evidence: dict[str, Any] | None = None,
        error: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Submit one worker result payload back to core."""
        payload = self._request_json(
            "put",
            f"/api/v1/workflows/connector-jobs/{job_id}/result/",
            json={
                "worker_id": worker_id,
                "status": status,
                "output": output or {},
                "evidence": evidence or {},
                "error": error or {},
            },
        )
        if not isinstance(payload, dict):
            raise ValueError("Result response must be a JSON object.")
        return payload

    def submit_preview_result(
        self,
        *,
        preview_run_id: str,
        worker_id: str,
        status: str,
        output: dict[str, Any] | None = None,
        evidence: dict[str, Any] | None = None,
        error: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Submit one preview-run result payload back to core."""
        payload = self._request_json(
            "put",
            f"/api/v1/workflows/preview-runs/{preview_run_id}/result/",
            json={
                "worker_id": worker_id,
                "status": status,
                "output": output or {},
                "evidence": evidence or {},
                "error": error or {},
            },
        )
        if not isinstance(payload, dict):
            raise ValueError("Preview result response must be a JSON object.")
        return payload

    def submit_provider_operation_result(
        self,
        *,
        job_id: str,
        worker_id: str,
        status: str,
        output: dict[str, Any] | None = None,
        error: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Submit metadata-only output for one provider-operation phase."""
        payload = self._request_json(
            "put",
            f"/api/v1/workflows/provider-operation-jobs/{job_id}/result/",
            json={
                "worker_id": worker_id,
                "status": status,
                "output": output or {},
                "error": error or {},
            },
        )
        if not isinstance(payload, dict):
            raise ValueError("Provider operation result response must be an object.")
        return payload

    def _request_json(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        json: dict[str, Any] | None = None,
    ) -> Any:
        """Issue one authenticated JSON request to Tenarie Core."""
        response = self.session.request(
            method=method.upper(),
            url=f"{self.base_url}{path}",
            headers={
                "Authorization": f"Bearer {self.api_token}",
                "Accept": "application/json",
            },
            params=params,
            json=json,
            timeout=(self.connect_timeout_seconds, self.read_timeout_seconds),
            allow_redirects=False,
        )
        response.raise_for_status()
        return response.json()
