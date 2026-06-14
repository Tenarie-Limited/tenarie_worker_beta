"""Health endpoints for the connector worker service."""

from __future__ import annotations

import logging

from django.http import JsonResponse

from .healthchecks import build_health_payload

logger = logging.getLogger(__name__)


def health_view(_request):
    """Return a minimal worker health payload."""
    try:
        payload = build_health_payload()
    except Exception:
        logger.exception("Connector worker healthcheck failed")
        return JsonResponse(
            {
                "status": "error",
                "message": "Healthcheck failed.",
            },
            status=500,
        )

    return JsonResponse(payload)
