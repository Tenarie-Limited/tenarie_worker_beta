from __future__ import annotations

from unittest import TestCase

from runtime.command_runtime import calculate_failure_delay


class CommandRuntimeTests(TestCase):
    def test_calculate_failure_delay_uses_exponential_backoff(self):
        self.assertEqual(
            calculate_failure_delay(base_interval_seconds=15, consecutive_failures=1),
            15,
        )
        self.assertEqual(
            calculate_failure_delay(base_interval_seconds=15, consecutive_failures=2),
            30,
        )
        self.assertEqual(
            calculate_failure_delay(base_interval_seconds=15, consecutive_failures=3),
            60,
        )

    def test_calculate_failure_delay_caps_at_five_minutes(self):
        self.assertEqual(
            calculate_failure_delay(base_interval_seconds=60, consecutive_failures=6),
            300,
        )
