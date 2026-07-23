from __future__ import annotations

from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import patch

import requests

from connectors.custom_api import WorkerExecutionError
from runtime.services import (
    build_tenarie_client,
    dispatch_claim_cycle,
    process_claim_cycle,
    process_claimed_provider_operation_job,
)
from runtime.tasks import execute_claimed_job_task, execute_claimed_preview_run_task
from runtime.worker_settings import WorkerRuntimeSettings
from tenarie_client.client import (
    ClaimedConnectorJobSummary,
    ClaimedProviderOperationJobSummary,
    ClaimedWorkflowPreviewRunSummary,
)


class _FakeClient:
    def __init__(
        self,
        claimed_jobs=None,
        job_config=None,
        claimed_preview_runs=None,
        preview_run_config=None,
        claimed_provider_jobs=None,
        provider_job_config=None,
    ) -> None:
        self.claimed_jobs = claimed_jobs or []
        self.job_config = job_config or {}
        self.claimed_preview_runs = claimed_preview_runs or []
        self.preview_run_config = preview_run_config or {}
        self.claimed_provider_jobs = claimed_provider_jobs or []
        self.provider_job_config = provider_job_config or {}
        self.heartbeats = []
        self.results = []
        self.preview_heartbeats = []
        self.preview_results = []
        self.provider_heartbeats = []
        self.provider_results = []

    def claim_jobs(self, *, worker_id, capability_keys, max_jobs):
        self.claim_args = {
            "worker_id": worker_id,
            "capability_keys": capability_keys,
            "max_jobs": max_jobs,
        }
        return list(self.claimed_jobs)

    def claim_preview_runs(self, *, worker_id, capability_keys, max_runs):
        self.preview_claim_args = {
            "worker_id": worker_id,
            "capability_keys": capability_keys,
            "max_runs": max_runs,
        }
        return list(self.claimed_preview_runs)

    def claim_provider_operation_jobs(
        self, *, worker_id, capability_keys, max_jobs
    ):
        self.provider_claim_args = {
            "worker_id": worker_id,
            "capability_keys": capability_keys,
            "max_jobs": max_jobs,
        }
        return list(self.claimed_provider_jobs)

    def fetch_job_config(self, *, job_id, worker_id):
        self.fetch_args = {"job_id": job_id, "worker_id": worker_id}
        return self.job_config

    def fetch_preview_run_config(self, *, preview_run_id, worker_id):
        self.preview_fetch_args = {
            "preview_run_id": preview_run_id,
            "worker_id": worker_id,
        }
        return self.preview_run_config

    def fetch_provider_operation_job_config(self, *, job_id, worker_id):
        self.provider_fetch_args = {"job_id": job_id, "worker_id": worker_id}
        return self.provider_job_config

    def send_heartbeat(self, *, job_id, worker_id, message, metrics):
        self.heartbeats.append(
            {
                "job_id": job_id,
                "worker_id": worker_id,
                "message": message,
                "metrics": metrics,
            }
        )
        return {}

    def send_preview_heartbeat(
        self, *, preview_run_id, worker_id, message, metrics
    ):
        self.preview_heartbeats.append(
            {
                "preview_run_id": preview_run_id,
                "worker_id": worker_id,
                "message": message,
                "metrics": metrics,
            }
        )
        return {}

    def send_provider_operation_heartbeat(
        self, *, job_id, worker_id, message, metrics
    ):
        self.provider_heartbeats.append(
            {
                "job_id": job_id,
                "worker_id": worker_id,
                "message": message,
                "metrics": metrics,
            }
        )
        return {}

    def submit_result(self, **kwargs):
        self.results.append(kwargs)
        return {}

    def submit_preview_result(self, **kwargs):
        self.preview_results.append(kwargs)
        return {}

    def submit_provider_operation_result(self, **kwargs):
        self.provider_results.append(kwargs)
        return {}


class RuntimeServiceTests(TestCase):
    def setUp(self):
        self.settings = WorkerRuntimeSettings(
            tenarie_core_base_url="https://tenant.example.com",
            tenarie_worker_api_token="worker-token",
            worker_id="worker-1",
            capability_keys=["custom_api:get_json"],
            max_jobs=5,
            poll_interval_seconds=15,
            heartbeat_message="Worker started job",
            connect_timeout_seconds=5,
            read_timeout_seconds=30,
        )

    @patch("runtime.services.TenarieCoreClient")
    def test_build_tenarie_client_passes_dev_core_transport_flag(self, client_mock):
        insecure_settings = WorkerRuntimeSettings(
            tenarie_core_base_url="http://127.0.0.1:8000",
            tenarie_worker_api_token="worker-token",
            worker_id="worker-1",
            capability_keys=["custom_api:get_json"],
            max_jobs=5,
            poll_interval_seconds=15,
            heartbeat_message="Worker started job",
            connect_timeout_seconds=5,
            read_timeout_seconds=30,
            allow_insecure_dev_core_transport=True,
            insecure_dev_core_hosts=["192.168.1.25"],
        )

        build_tenarie_client(settings=insecure_settings)

        client_mock.assert_called_once_with(
            base_url="http://127.0.0.1:8000",
            api_token="worker-token",
            allow_insecure_http=True,
            allowed_insecure_hosts=["192.168.1.25"],
            connect_timeout_seconds=5,
            read_timeout_seconds=30,
        )

    def test_process_claim_cycle_submits_unsupported_capability_error(self):
        client = _FakeClient(
            claimed_jobs=[
                ClaimedConnectorJobSummary(
                    job_id="job-1",
                    workflow_execution_id="exec-1",
                    workflow_step_execution_id="step-1",
                    scope_type="tenant_global",
                    source_stream="custom_api",
                    source_action="get",
                    capability_key="custom_api:get_json",
                )
            ],
            job_config={
                "source": {
                    "capability_key": "custom_api:post_json",
                }
            },
        )

        result = process_claim_cycle(settings=self.settings, client=client)

        self.assertEqual(result.claimed_count, 1)
        self.assertEqual(len(client.results), 1)
        self.assertEqual(client.results[0]["status"], "error")
        self.assertEqual(
            client.results[0]["error"]["category"],
            "unsupported_connector_action",
        )

    def test_process_provider_operation_submits_metadata_only_result(self):
        client = _FakeClient(
            provider_job_config={
                "provider_operation_id": "operation-1",
                "phase": "submit",
                "capability_key": "synthetic_async:v1",
                "operation": {
                    "provider_reference": "",
                    "poll_attempt_count": 0,
                    "config": {"processing_polls": 1},
                },
            }
        )
        job = ClaimedProviderOperationJobSummary(
            job_id="job-1",
            provider_operation_id="operation-1",
            workflow_execution_id="execution-1",
            phase="submit",
            sequence=1,
            capability_key="synthetic_async:v1",
        )

        succeeded = process_claimed_provider_operation_job(
            job=job,
            settings=self.settings,
            client=client,
        )

        self.assertTrue(succeeded)
        self.assertEqual(len(client.provider_heartbeats), 1)
        self.assertEqual(client.provider_results[0]["status"], "succeeded")
        self.assertNotIn("records", client.provider_results[0]["output"])

    @patch(
        "runtime.services.execute_custom_api_execution_plan",
        return_value=SimpleNamespace(
            records=[{"title": "Created task from plan"}],
            summary={"records_count": 1, "execution_mode": "single_request"},
            evidence={"response_hash": "sha256:plan"},
        ),
    )
    def test_process_claim_cycle_prefers_execution_plan_over_legacy_capability(
        self,
        execution_plan_mock,
    ):
        client = _FakeClient(
            claimed_jobs=[
                ClaimedConnectorJobSummary(
                    job_id="job-1",
                    workflow_execution_id="exec-1",
                    workflow_step_execution_id="step-1",
                    scope_type="tenant_global",
                    source_stream="custom_api",
                    source_action="get",
                    capability_key="custom_api:get_json",
                )
            ],
            job_config={
                "source": {
                    "capability_key": "custom_api:post_json",
                    "base_url": "https://api.example.com",
                    "auth": {"mode": "none"},
                    "execution_plan": {
                        "contract_version": "generic_api.v1",
                        "execution_mode": "single_request",
                        "steps": [
                            {
                                "step_key": "get_1",
                                "step_type": "connector_get",
                                "request": {"path": "/findings", "query_params": {}},
                                "limits": {
                                    "timeout_seconds": 30,
                                    "max_response_bytes": 4096,
                                },
                                "output_alias": "get_1",
                            }
                        ],
                        "final_output_alias": "get_1",
                        "normalization": {"mode": "records_contract_v1"},
                    },
                }
            },
        )

        result = process_claim_cycle(settings=self.settings, client=client)

        self.assertEqual(result.claimed_count, 1)
        self.assertEqual(result.succeeded_count, 1)
        self.assertEqual(result.error_count, 0)
        execution_plan_mock.assert_called_once()
        self.assertEqual(client.results[0]["status"], "succeeded")
        self.assertEqual(
            client.results[0]["output"]["records"][0]["title"],
            "Created task from plan",
        )

    @patch(
        "runtime.services.execute_custom_api_get",
        side_effect=WorkerExecutionError(
            category="source_rate_limited",
            message="Remote API returned HTTP 429.",
            retryable=True,
            details={"bearer_token": "super-secret-token"},
        ),
    )
    def test_process_claim_cycle_submits_retryable_worker_execution_error(
        self,
        _execute_custom_api_get,
    ):
        client = _FakeClient(
            claimed_jobs=[
                ClaimedConnectorJobSummary(
                    job_id="job-1",
                    workflow_execution_id="exec-1",
                    workflow_step_execution_id="step-1",
                    scope_type="tenant_global",
                    source_stream="custom_api",
                    source_action="get",
                    capability_key="custom_api:get_json",
                )
            ],
            job_config={
                "source": {
                    "capability_key": "custom_api:get_json",
                    "base_url": "https://api.example.com",
                    "request": {"path": "/findings", "query_params": {}},
                    "limits": {"timeout_seconds": 30, "max_response_bytes": 4096},
                    "auth": {"mode": "none"},
                }
            },
        )

        result = process_claim_cycle(settings=self.settings, client=client)

        self.assertEqual(result.claimed_count, 1)
        self.assertEqual(result.succeeded_count, 0)
        self.assertEqual(result.error_count, 1)
        self.assertEqual(len(client.results), 1)
        self.assertEqual(client.results[0]["status"], "error")
        self.assertEqual(client.results[0]["error"]["category"], "source_rate_limited")
        self.assertTrue(client.results[0]["error"]["retryable"])
        self.assertEqual(
            client.results[0]["error"]["details"]["bearer_token"],
            "[REDACTED]",
        )

    @patch(
        "runtime.services.execute_custom_api_linear_steps",
        return_value=SimpleNamespace(
            records=[{"title": "Created task", "body": "Posted"}],
            summary={"records_count": 1, "final_output_alias": "post_1"},
            evidence={"response_hash": "sha256:abc", "step_hashes": []},
        ),
    )
    def test_process_claim_cycle_executes_linear_connector_steps_capability(
        self,
        linear_steps_mock,
    ):
        client = _FakeClient(
            claimed_jobs=[
                ClaimedConnectorJobSummary(
                    job_id="job-1",
                    workflow_execution_id="exec-1",
                    workflow_step_execution_id="step-1",
                    scope_type="tenant_global",
                    source_stream="custom_api",
                    source_action="get",
                    capability_key="custom_api:linear_steps",
                )
            ],
            job_config={
                "source": {
                    "capability_key": "custom_api:linear_steps",
                    "connector_family": "custom_api",
                    "base_url": "https://api.example.com",
                    "request": {"path": "/findings", "query_params": {}},
                    "limits": {"timeout_seconds": 30, "max_response_bytes": 4096},
                    "auth": {"mode": "none"},
                    "connector_steps": [
                        {
                            "step_key": "get_1",
                            "step_type": "connector_get",
                            "request": {"path": "/findings", "query_params": {}},
                            "limits": {"timeout_seconds": 30, "max_response_bytes": 4096},
                            "output_alias": "get_1",
                        },
                        {
                            "step_key": "post_1",
                            "step_type": "connector_post",
                            "request": {
                                "path": "/follow-up",
                                "query_params": {},
                                "body_json": {"finding_id": "{{ get_1.first.id }}"},
                            },
                            "limits": {"timeout_seconds": 30, "max_response_bytes": 4096},
                            "output_alias": "post_1",
                        },
                    ],
                    "final_output_alias": "post_1",
                }
            },
        )

        result = process_claim_cycle(settings=self.settings, client=client)

        self.assertEqual(result.claimed_count, 1)
        self.assertEqual(result.succeeded_count, 1)
        self.assertEqual(result.error_count, 0)
        linear_steps_mock.assert_called_once()
        self.assertEqual(client.results[0]["status"], "succeeded")
        self.assertEqual(client.results[0]["output"]["records"][0]["title"], "Created task")

    @patch(
        "runtime.services.execute_custom_api_linear_steps",
        side_effect=WorkerExecutionError(
            category="source_rate_limited",
            message="Remote API returned HTTP 429.",
            retryable=True,
            details={"api_key": "super-secret-key"},
        ),
    )
    def test_process_claim_cycle_submits_retryable_linear_step_error(
        self,
        _linear_steps_mock,
    ):
        client = _FakeClient(
            claimed_jobs=[
                ClaimedConnectorJobSummary(
                    job_id="job-1",
                    workflow_execution_id="exec-1",
                    workflow_step_execution_id="step-1",
                    scope_type="tenant_global",
                    source_stream="custom_api",
                    source_action="get",
                    capability_key="custom_api:linear_steps",
                )
            ],
            job_config={
                "source": {
                    "capability_key": "custom_api:linear_steps",
                    "connector_family": "custom_api",
                    "base_url": "https://api.example.com",
                    "request": {"path": "/findings", "query_params": {}},
                    "limits": {"timeout_seconds": 30, "max_response_bytes": 4096},
                    "auth": {"mode": "none"},
                    "connector_steps": [
                        {
                            "step_key": "get_1",
                            "step_type": "connector_get",
                            "request": {"path": "/findings", "query_params": {}},
                            "limits": {"timeout_seconds": 30, "max_response_bytes": 4096},
                            "output_alias": "get_1",
                        },
                        {
                            "step_key": "post_1",
                            "step_type": "connector_post",
                            "request": {
                                "path": "/follow-up",
                                "query_params": {},
                                "body_json": {"finding_id": "{{ get_1.first.id }}"},
                            },
                            "limits": {"timeout_seconds": 30, "max_response_bytes": 4096},
                            "output_alias": "post_1",
                        },
                    ],
                    "final_output_alias": "post_1",
                }
            },
        )

        result = process_claim_cycle(settings=self.settings, client=client)

        self.assertEqual(result.claimed_count, 1)
        self.assertEqual(result.succeeded_count, 0)
        self.assertEqual(result.error_count, 1)
        self.assertEqual(len(client.results), 1)
        self.assertEqual(client.results[0]["status"], "error")
        self.assertEqual(client.results[0]["error"]["category"], "source_rate_limited")
        self.assertTrue(client.results[0]["error"]["retryable"])
        self.assertEqual(
            client.results[0]["error"]["details"]["api_key"],
            "[REDACTED]",
        )

    @patch(
        "runtime.services.execute_custom_api_get",
        side_effect=requests.RequestException(
            "Authorization: Bearer secret-token failed for https://api.example.com/findings"
        ),
    )
    def test_process_claim_cycle_redacts_transport_error_message(
        self,
        _execute_custom_api_get,
    ):
        client = _FakeClient(
            claimed_jobs=[
                ClaimedConnectorJobSummary(
                    job_id="job-1",
                    workflow_execution_id="exec-1",
                    workflow_step_execution_id="step-1",
                    scope_type="tenant_global",
                    source_stream="custom_api",
                    source_action="get",
                    capability_key="custom_api:get_json",
                )
            ],
            job_config={
                "source": {
                    "capability_key": "custom_api:get_json",
                    "connector_family": "custom_api",
                    "base_url": "https://api.example.com",
                    "request": {
                        "path": "/findings",
                        "query_params": {"token": "super-secret"},
                    },
                    "limits": {"timeout_seconds": 30, "max_response_bytes": 4096},
                    "auth": {
                        "mode": "bearer_token",
                        "reference_key": "CONNECTOR_AUTH_PRIMARY",
                    },
                }
            },
        )

        result = process_claim_cycle(settings=self.settings, client=client)

        self.assertEqual(result.claimed_count, 1)
        self.assertEqual(result.succeeded_count, 0)
        self.assertEqual(result.error_count, 1)
        self.assertEqual(client.results[0]["error"]["category"], "transport_error")
        self.assertEqual(
            client.results[0]["error"]["message"],
            "Transport error while calling the remote API.",
        )
        self.assertEqual(
            client.results[0]["error"]["details"]["exception_type"],
            "RequestException",
        )

    @patch(
        "runtime.services.execute_custom_api_execution_plan",
        return_value=SimpleNamespace(
            records=[{"external_id": "record-1"}],
            summary={"records_count": 1, "execution_mode": "single_request"},
            evidence={"response_hash": "sha256:preview"},
        ),
    )
    def test_process_claim_cycle_executes_claimed_preview_runs(
        self,
        execution_plan_mock,
    ):
        client = _FakeClient(
            claimed_preview_runs=[
                ClaimedWorkflowPreviewRunSummary(
                    preview_run_id="preview-1",
                    workflow_id="workflow-1",
                    scope_type="tenant_global",
                    source_stream="custom_api",
                    source_action="get",
                    capability_key="custom_api:get_json",
                )
            ],
            preview_run_config={
                "preview_run_id": "preview-1",
                "sample_records_limit": 10,
                "source": {
                    "capability_key": "custom_api:get_json",
                    "base_url": "https://api.example.com",
                    "auth": {"mode": "none"},
                    "execution_plan": {
                        "contract_version": "generic_api.v1",
                        "execution_mode": "single_request",
                        "steps": [
                            {
                                "step_key": "get_1",
                                "step_type": "connector_get",
                                "request": {"path": "/findings", "query_params": {}},
                                "limits": {
                                    "timeout_seconds": 30,
                                    "max_response_bytes": 4096,
                                },
                                "output_alias": "get_1",
                            }
                        ],
                        "final_output_alias": "get_1",
                        "normalization": {"mode": "records_contract_v1"},
                    },
                },
            },
        )

        result = process_claim_cycle(settings=self.settings, client=client)

        self.assertEqual(result.claimed_count, 1)
        self.assertEqual(result.succeeded_count, 1)
        self.assertEqual(result.error_count, 0)
        execution_plan_mock.assert_called_once()
        self.assertEqual(len(client.preview_results), 1)
        self.assertEqual(client.preview_results[0]["status"], "succeeded")

    def test_dispatch_claim_cycle_enqueues_claimed_jobs(self):
        claimed_job = ClaimedConnectorJobSummary(
            job_id="job-1",
            workflow_execution_id="exec-1",
            workflow_step_execution_id="step-1",
            scope_type="tenant_global",
            source_stream="custom_api",
            source_action="get",
            capability_key="custom_api:get_json",
        )
        client = _FakeClient(claimed_jobs=[claimed_job])
        enqueued_payloads: list[dict[str, str]] = []

        result = dispatch_claim_cycle(
            settings=self.settings,
            client=client,
            enqueue_job=enqueued_payloads.append,
        )

        self.assertEqual(result.claimed_count, 1)
        self.assertEqual(result.dispatched_count, 1)
        self.assertEqual(result.error_count, 0)
        self.assertEqual(
            enqueued_payloads,
            [
                {
                    "job_id": "job-1",
                    "workflow_execution_id": "exec-1",
                    "workflow_step_execution_id": "step-1",
                    "scope_type": "tenant_global",
                    "source_stream": "custom_api",
                    "source_action": "get",
                    "capability_key": "custom_api:get_json",
                }
            ],
        )

    def test_dispatch_claim_cycle_enqueues_claimed_preview_runs(self):
        claimed_preview_run = ClaimedWorkflowPreviewRunSummary(
            preview_run_id="preview-1",
            workflow_id="workflow-1",
            scope_type="tenant_global",
            source_stream="custom_api",
            source_action="get",
            capability_key="custom_api:get_json",
        )
        client = _FakeClient(claimed_preview_runs=[claimed_preview_run])
        enqueued_payloads: list[dict[str, str]] = []

        result = dispatch_claim_cycle(
            settings=self.settings,
            client=client,
            enqueue_preview_run=enqueued_payloads.append,
        )

        self.assertEqual(result.claimed_count, 1)
        self.assertEqual(result.dispatched_count, 1)
        self.assertEqual(result.error_count, 0)
        self.assertEqual(
            enqueued_payloads,
            [
                {
                    "preview_run_id": "preview-1",
                    "workflow_id": "workflow-1",
                    "scope_type": "tenant_global",
                    "source_stream": "custom_api",
                    "source_action": "get",
                    "capability_key": "custom_api:get_json",
                }
            ],
        )

    def test_dispatch_claim_cycle_submits_retryable_error_when_enqueue_fails(self):
        claimed_job = ClaimedConnectorJobSummary(
            job_id="job-1",
            workflow_execution_id="exec-1",
            workflow_step_execution_id="step-1",
            scope_type="tenant_global",
            source_stream="custom_api",
            source_action="get",
            capability_key="custom_api:get_json",
        )
        client = _FakeClient(claimed_jobs=[claimed_job])

        def _raise_dispatch_failure(_payload):
            raise RuntimeError("redis unavailable")

        result = dispatch_claim_cycle(
            settings=self.settings,
            client=client,
            enqueue_job=_raise_dispatch_failure,
        )

        self.assertEqual(result.claimed_count, 1)
        self.assertEqual(result.dispatched_count, 0)
        self.assertEqual(result.error_count, 1)
        self.assertEqual(len(client.results), 1)
        self.assertEqual(client.results[0]["status"], "error")
        self.assertEqual(
            client.results[0]["error"]["category"],
            "executor_dispatch_failed",
        )
        self.assertTrue(client.results[0]["error"]["retryable"])

    @patch("runtime.tasks.build_tenarie_client")
    @patch("runtime.tasks.process_claimed_job", return_value=True)
    @patch("runtime.tasks.WorkerRuntimeSettings.from_env")
    def test_execute_claimed_job_task_rebuilds_claimed_job(
        self,
        mock_from_env,
        mock_process_claimed_job,
        mock_build_client,
    ):
        mock_from_env.return_value = self.settings
        mock_build_client.return_value = object()

        result = execute_claimed_job_task.run(
            {
                "job_id": "job-1",
                "workflow_execution_id": "exec-1",
                "workflow_step_execution_id": "step-1",
                "scope_type": "tenant_global",
                "source_stream": "custom_api",
                "source_action": "get",
                "capability_key": "custom_api:get_json",
            }
        )

        self.assertTrue(result)
        mock_build_client.assert_called_once_with(settings=self.settings)
        mock_process_claimed_job.assert_called_once()
        claimed_job = mock_process_claimed_job.call_args.kwargs["job"]
        self.assertEqual(claimed_job.job_id, "job-1")
        self.assertEqual(claimed_job.capability_key, "custom_api:get_json")
        self.assertEqual(execute_claimed_job_task.soft_time_limit, 660)
        self.assertEqual(execute_claimed_job_task.time_limit, 720)

    @patch("runtime.tasks.build_tenarie_client")
    @patch("runtime.tasks.process_claimed_preview_run", return_value=True)
    @patch("runtime.tasks.WorkerRuntimeSettings.from_env")
    def test_execute_claimed_preview_run_task_rebuilds_claimed_preview_run(
        self,
        mock_from_env,
        mock_process_claimed_preview_run,
        mock_build_client,
    ):
        mock_from_env.return_value = self.settings
        mock_build_client.return_value = object()

        result = execute_claimed_preview_run_task.run(
            {
                "preview_run_id": "preview-1",
                "workflow_id": "workflow-1",
                "scope_type": "tenant_global",
                "source_stream": "custom_api",
                "source_action": "get",
                "capability_key": "custom_api:get_json",
            }
        )

        self.assertTrue(result)
        mock_build_client.assert_called_once_with(settings=self.settings)
        mock_process_claimed_preview_run.assert_called_once()
        claimed_preview_run = mock_process_claimed_preview_run.call_args.kwargs[
            "preview_run"
        ]
        self.assertEqual(claimed_preview_run.preview_run_id, "preview-1")
        self.assertEqual(
            claimed_preview_run.capability_key,
            "custom_api:get_json",
        )
