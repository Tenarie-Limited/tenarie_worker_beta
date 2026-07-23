from __future__ import annotations

from unittest import TestCase

from tenarie_client.client import TenarieCoreClient


class _FakeResponse:
    def __init__(self, payload):
        self.payload = payload

    def raise_for_status(self):
        return None

    def json(self):
        return self.payload


class _FakeSession:
    def __init__(self, payload):
        self.payload = payload
        self.calls = []

    def request(self, **kwargs):
        self.calls.append(kwargs)
        return _FakeResponse(self.payload)


class TenarieCoreClientTests(TestCase):
    def test_client_rejects_non_https_base_url(self):
        with self.assertRaises(ValueError) as exc:
            TenarieCoreClient(
                base_url="http://tenant.example.com",
                api_token="worker-token",
            )

        self.assertIn("https://", str(exc.exception))

    def test_client_accepts_local_http_base_url_when_explicitly_allowed(self):
        client = TenarieCoreClient(
            base_url="http://localhost:8000",
            api_token="worker-token",
            allow_insecure_http=True,
        )

        self.assertEqual(client.base_url, "http://localhost:8000")

    def test_client_accepts_allowlisted_dev_http_ip_when_explicitly_allowed(self):
        client = TenarieCoreClient(
            base_url="http://192.168.1.25:8000",
            api_token="worker-token",
            allow_insecure_http=True,
            allowed_insecure_hosts=["192.168.1.25"],
        )

        self.assertEqual(client.base_url, "http://192.168.1.25:8000")

    def test_client_rejects_remote_http_base_url_even_when_insecure_http_is_allowed(self):
        with self.assertRaises(ValueError) as exc:
            TenarieCoreClient(
                base_url="http://tenant.example.com",
                api_token="worker-token",
                allow_insecure_http=True,
            )

        self.assertIn("TENARIE_INSECURE_DEV_CORE_HOSTS", str(exc.exception))

    def test_claim_jobs_uses_bearer_token_and_expected_path(self):
        session = _FakeSession(
            {
                "jobs": [
                    {
                        "job_id": "job-1",
                        "workflow_execution_id": "exec-1",
                        "workflow_step_execution_id": "step-1",
                        "scope_type": "tenant_global",
                        "source_stream": "custom_api",
                        "source_action": "get",
                        "capability_key": "custom_api:get_json",
                    }
                ]
            }
        )
        client = TenarieCoreClient(
            base_url="https://tenant.example.com",
            api_token="worker-token",
            session=session,
        )

        jobs = client.claim_jobs(
            worker_id="worker-1",
            capability_keys=["custom_api:get_json"],
            max_jobs=5,
        )

        self.assertEqual(len(jobs), 1)
        self.assertEqual(
            session.calls[0]["url"],
            "https://tenant.example.com/api/v1/workflows/connector-jobs/claim/",
        )
        self.assertEqual(
            session.calls[0]["headers"]["Authorization"],
            "Bearer worker-token",
        )

    def test_claim_preview_runs_uses_expected_path(self):
        session = _FakeSession(
            {
                "preview_runs": [
                    {
                        "preview_run_id": "preview-1",
                        "workflow_id": "workflow-1",
                        "scope_type": "tenant_global",
                        "source_stream": "custom_api",
                        "source_action": "get",
                        "capability_key": "custom_api:get_json",
                    }
                ]
            }
        )
        client = TenarieCoreClient(
            base_url="https://tenant.example.com",
            api_token="worker-token",
            session=session,
        )

        preview_runs = client.claim_preview_runs(
            worker_id="worker-1",
            capability_keys=["custom_api:get_json"],
            max_runs=5,
        )

        self.assertEqual(len(preview_runs), 1)
        self.assertEqual(
            session.calls[0]["url"],
            "https://tenant.example.com/api/v1/workflows/preview-runs/claim/",
        )
        self.assertEqual(
            preview_runs[0].preview_run_id,
            "preview-1",
        )

    def test_claim_provider_operation_jobs_uses_expected_path(self):
        session = _FakeSession(
            {
                "jobs": [
                    {
                        "job_id": "job-1",
                        "provider_operation_id": "operation-1",
                        "workflow_execution_id": "execution-1",
                        "phase": "status",
                        "sequence": 2,
                        "capability_key": "synthetic_async:v1",
                    }
                ]
            }
        )
        client = TenarieCoreClient(
            base_url="https://tenant.example.com",
            api_token="worker-token",
            session=session,
        )

        jobs = client.claim_provider_operation_jobs(
            worker_id="worker-1",
            capability_keys=["synthetic_async:v1"],
            max_jobs=5,
        )

        self.assertEqual(len(jobs), 1)
        self.assertEqual(jobs[0].phase, "status")
        self.assertEqual(
            session.calls[0]["url"],
            "https://tenant.example.com/api/v1/workflows/provider-operation-jobs/claim/",
        )
