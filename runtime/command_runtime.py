"""Shared runtime helpers for long-lived worker management commands."""

from __future__ import annotations

import signal


class GracefulShutdownController:
    """Track one operator-requested shutdown for a polling loop."""

    def __init__(self) -> None:
        self.stop_requested = False

    def install(self) -> None:
        """Register signal handlers for common process stop signals."""
        signal.signal(signal.SIGINT, self._request_stop)
        signal.signal(signal.SIGTERM, self._request_stop)

    def _request_stop(self, _signum: int, _frame) -> None:
        """Record that the current process should exit after the current cycle."""
        self.stop_requested = True


def calculate_failure_delay(*, base_interval_seconds: int, consecutive_failures: int) -> int:
    """Return one bounded retry delay for loop-level failures."""
    base_delay = max(1, int(base_interval_seconds))
    failure_count = max(1, int(consecutive_failures))
    return min(base_delay * (2 ** (failure_count - 1)), 300)
