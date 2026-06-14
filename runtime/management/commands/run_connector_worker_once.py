"""Run one connector worker claim-and-process cycle."""

from __future__ import annotations

from django.core.management.base import BaseCommand

from runtime.services import process_claim_cycle
from runtime.worker_settings import WorkerRuntimeSettings


class Command(BaseCommand):
    """Run one worker cycle and print a small summary."""

    help = "Run one connector worker claim-and-process cycle."

    def handle(self, *args, **options):
        settings = WorkerRuntimeSettings.from_env()
        result = process_claim_cycle(settings=settings)
        self.stdout.write(
            self.style.SUCCESS(
                (
                    "Worker cycle complete: "
                    f"claimed={result.claimed_count}, "
                    f"succeeded={result.succeeded_count}, "
                    f"errors={result.error_count}"
                )
            )
        )
