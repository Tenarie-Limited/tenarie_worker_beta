"""Run one Celery-backed connector worker poller cycle."""

from __future__ import annotations

from django.core.management.base import BaseCommand

from runtime.services import dispatch_claim_cycle
from runtime.worker_settings import WorkerRuntimeSettings


class Command(BaseCommand):
    """Run one poller cycle and print a small dispatch summary."""

    help = "Run one connector worker poller cycle with Celery-backed execution."

    def handle(self, *args, **options):
        settings = WorkerRuntimeSettings.from_env()
        result = dispatch_claim_cycle(settings=settings)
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
