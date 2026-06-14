"""Run one worker container healthcheck."""

from __future__ import annotations

import json

from django.core.management.base import BaseCommand, CommandError

from runtime.healthchecks import build_health_payload


class Command(BaseCommand):
    """Validate worker runtime configuration and optional broker reachability."""

    help = "Run one connector worker healthcheck."

    def add_arguments(self, parser):
        """Register optional healthcheck flags."""
        parser.add_argument(
            "--check-broker",
            action="store_true",
            help="Also verify the configured Celery broker can be reached.",
        )

    def handle(self, *args, **options):
        try:
            payload = build_health_payload(check_broker=bool(options.get("check_broker")))
        except Exception as exc:
            raise CommandError(str(exc)) from exc

        self.stdout.write(json.dumps(payload, sort_keys=True))
