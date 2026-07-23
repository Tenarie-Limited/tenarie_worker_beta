"""Tests for the deterministic durable-operation worker adapter."""

from unittest import TestCase

from connectors.custom_api import WorkerExecutionError
from connectors.synthetic_async import execute_synthetic_provider_operation


class SyntheticAsyncAdapterTests(TestCase):
    def _payload(self, phase: str, **config):
        return {
            "provider_operation_id": "operation-1",
            "phase": phase,
            "capability_key": "synthetic_async:v1",
            "operation": {
                "provider_reference": (
                    "synthetic:operation-1" if phase != "submit" else ""
                ),
                "poll_attempt_count": 0,
                "config": config,
            },
        }

    def test_lifecycle_outputs_only_bounded_metadata(self):
        submit = execute_synthetic_provider_operation(
            self._payload("submit", processing_polls=1)
        )
        status = execute_synthetic_provider_operation(
            self._payload("status", processing_polls=1)
        )
        download = execute_synthetic_provider_operation(
            self._payload("download", records_count=4, bytes_count=512)
        )
        normalized = execute_synthetic_provider_operation(
            self._payload("normalize", records_count=4, bytes_count=512)
        )

        self.assertEqual(submit["state"], "processing")
        self.assertEqual(status["state"], "ready")
        self.assertEqual(download["records_count"], 4)
        self.assertEqual(normalized["state"], "completed")
        for output in (submit, status, download, normalized):
            self.assertNotIn("records", output)
            self.assertNotIn("response", output)

    def test_configured_failure_is_structured(self):
        with self.assertRaises(WorkerExecutionError) as exc:
            execute_synthetic_provider_operation(
                self._payload("download", failure_phase="download")
            )

        self.assertEqual(exc.exception.category, "synthetic_provider_failure")
        self.assertFalse(exc.exception.retryable)
