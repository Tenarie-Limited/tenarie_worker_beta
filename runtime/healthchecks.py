"""Healthcheck helpers for the connector worker service."""

from __future__ import annotations

from config.celery import app as celery_app

from .worker_settings import WorkerRuntimeSettings


def build_health_payload(*, check_broker: bool = False) -> dict[str, object]:
    """Return one health payload for the current worker runtime."""
    WorkerRuntimeSettings.from_env()
    payload: dict[str, object] = {"status": "ok"}
    if check_broker:
        check_broker_connection()
        payload["broker"] = "ok"
    return payload


def check_broker_connection() -> None:
    """Require one healthy Celery broker connection."""
    try:
        with celery_app.connection_for_read() as connection:
            connection.ensure_connection(max_retries=1)
    except AttributeError as exc:
        raise RuntimeError(
            "The worker image is missing Redis broker support. Install Celery with the redis extra."
        ) from exc
