"""Run the Celery-backed connector worker poller loop."""

from __future__ import annotations

import time

from django.core.management.base import BaseCommand
import requests

from runtime.command_runtime import GracefulShutdownController, calculate_failure_delay
from runtime.services import dispatch_claim_cycle
from runtime.worker_settings import WorkerRuntimeSettings


class Command(BaseCommand):
    """Poll for connector jobs and dispatch them to the executor queue."""

    help = "Run the connector worker poller loop with Celery-backed execution."

    def handle(self, *args, **options):
        settings = WorkerRuntimeSettings.from_env()
        shutdown_controller = GracefulShutdownController()
        shutdown_controller.install()
        consecutive_failures = 0
        self.stdout.write(
            self.style.SUCCESS(
                (
                    "Starting connector worker poller "
                    f"{settings.worker_id} "
                    f"with capabilities {', '.join(settings.capability_keys)}"
                )
            )
        )

        while not shutdown_controller.stop_requested:
            try:
                result = dispatch_claim_cycle(settings=settings)
            except requests.RequestException:
                consecutive_failures += 1
                delay_seconds = calculate_failure_delay(
                    base_interval_seconds=settings.poll_interval_seconds,
                    consecutive_failures=consecutive_failures,
                )
                self.stderr.write(
                    self.style.WARNING(
                        (
                            "Connector worker poller could not reach Tenarie Core. "
                            f"Retrying in {delay_seconds}s."
                        )
                    )
                )
            except Exception:
                consecutive_failures += 1
                delay_seconds = calculate_failure_delay(
                    base_interval_seconds=settings.poll_interval_seconds,
                    consecutive_failures=consecutive_failures,
                )
                self.stderr.write(
                    self.style.ERROR(
                        (
                            "Connector worker poller encountered an unexpected runtime failure. "
                            f"Retrying in {delay_seconds}s."
                        )
                    )
                )
            else:
                consecutive_failures = 0
                delay_seconds = settings.poll_interval_seconds
                self.stdout.write(
                    self.style.SUCCESS(
                        (
                            "Worker poller cycle complete: "
                            f"claimed={result.claimed_count}, "
                            f"dispatched={result.dispatched_count}, "
                            f"errors={result.error_count}"
                        )
                    )
                )
                if result.claimed_count == 0:
                    self.stdout.write(
                        self.style.WARNING("Worker poller idle: no eligible connector jobs.")
                    )

            if shutdown_controller.stop_requested:
                break
            time.sleep(delay_seconds)

        self.stdout.write(self.style.WARNING("Shutdown requested. Exiting worker poller."))
