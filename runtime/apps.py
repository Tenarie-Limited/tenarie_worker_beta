"""Django app config for the connector worker runtime."""

from django.apps import AppConfig


class RuntimeConfig(AppConfig):
    """App configuration for the worker runtime."""

    default_auto_field = "django.db.models.BigAutoField"
    name = "runtime"
