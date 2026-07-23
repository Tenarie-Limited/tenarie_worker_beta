"""Settings for the separate connector worker service."""

from __future__ import annotations

import os
from pathlib import Path
import secrets
from urllib.parse import quote

from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parent.parent
load_dotenv(BASE_DIR / ".env")

DEBUG = os.getenv("DJANGO_DEBUG", "False").strip().lower() == "true"
_DEV_SECRET_PLACEHOLDER = "connector-worker-dev-only-secret-key"
_INVALID_SECRET_KEYS = {
    "",
    _DEV_SECRET_PLACEHOLDER,
    "replace-with-a-unique-secret-key",
}


def _resolve_secret_key() -> str:
    """Return one safe Django secret key for this runtime."""
    configured_secret = str(os.getenv("DJANGO_SECRET_KEY", "")).strip()
    if configured_secret not in _INVALID_SECRET_KEYS:
        return configured_secret

    if DEBUG:
        return secrets.token_urlsafe(50)

    raise RuntimeError(
        "DJANGO_SECRET_KEY must be set to a unique value when DJANGO_DEBUG is False."
    )


SECRET_KEY = _resolve_secret_key()
ALLOWED_HOSTS = [
    host.strip()
    for host in os.getenv("DJANGO_ALLOWED_HOSTS", "localhost,127.0.0.1").split(",")
    if host.strip()
]

INSTALLED_APPS = [
    "django.contrib.auth",
    "django.contrib.contenttypes",
    "runtime",
]

MIDDLEWARE = [
    "django.middleware.security.SecurityMiddleware",
    "django.middleware.common.CommonMiddleware",
]

ROOT_URLCONF = "config.urls"
WSGI_APPLICATION = "config.wsgi.application"
ASGI_APPLICATION = "config.asgi.application"

TEMPLATES: list[dict] = []

DATABASES = {
    "default": {
        "ENGINE": "django.db.backends.sqlite3",
        "NAME": BASE_DIR / "connector_worker.sqlite3",
    }
}

DEFAULT_AUTO_FIELD = "django.db.models.BigAutoField"

LANGUAGE_CODE = "en-us"
TIME_ZONE = "UTC"
USE_I18N = True
USE_TZ = True


def _build_default_redis_url() -> str:
    """Return the default Redis URL for the local worker deployment."""
    host = str(os.getenv("REDIS_HOST", "127.0.0.1")).strip() or "127.0.0.1"
    port = int(os.getenv("REDIS_PORT", "6379"))
    db = int(os.getenv("REDIS_DB", "2"))
    password = str(os.getenv("REDIS_PASSWORD", "")).strip()
    auth_segment = f":{quote(password, safe='')}@" if password else ""
    return f"redis://{auth_segment}{host}:{port}/{db}"


DEFAULT_REDIS_URL = _build_default_redis_url()
CELERY_BROKER_URL = os.getenv("CELERY_BROKER_URL", DEFAULT_REDIS_URL)
CELERY_RESULT_BACKEND = os.getenv("CELERY_RESULT_BACKEND", CELERY_BROKER_URL)
CELERY_TASK_ALWAYS_EAGER = False
CELERY_TASK_EAGER_PROPAGATES = True
CELERY_WORKER_PREFETCH_MULTIPLIER = 1
CELERY_TASK_TRACK_STARTED = True
