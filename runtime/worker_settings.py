"""Environment-backed runtime settings for the worker process.

The worker intentionally resolves all control-plane and execution settings in
one place so command entry points can depend on a single validated settings
object.
"""

from __future__ import annotations

from dataclasses import dataclass, field
import os

from connectors.constants import (
    DEFAULT_EXECUTION_MAX_REQUESTS,
    DEFAULT_EXECUTION_MAX_SECONDS,
    HARD_EXECUTION_MAX_REQUESTS,
    HARD_EXECUTION_MAX_SECONDS,
)

from .core_url_policy import validate_tenarie_core_base_url


@dataclass(frozen=True)
class WorkerRuntimeSettings:
    """Resolved runtime settings for one worker process.

    The dataclass stores already-normalized values, including the debug-only
    loopback transport flag for worker-to-core HTTP development.
    """

    tenarie_core_base_url: str
    tenarie_worker_api_token: str
    worker_id: str
    capability_keys: list[str]
    max_jobs: int
    poll_interval_seconds: int
    heartbeat_message: str
    connect_timeout_seconds: int
    read_timeout_seconds: int
    execution_max_requests: int = DEFAULT_EXECUTION_MAX_REQUESTS
    execution_max_seconds: int = DEFAULT_EXECUTION_MAX_SECONDS
    heartbeat_interval_seconds: int = 60
    allow_insecure_dev_core_transport: bool = False
    insecure_dev_core_hosts: list[str] = field(default_factory=list)

    @classmethod
    def from_env(cls) -> "WorkerRuntimeSettings":
        """Build runtime settings from environment variables."""
        base_url = str(os.getenv("TENARIE_CORE_BASE_URL", "")).strip().rstrip("/")
        api_token = str(os.getenv("TENARIE_WORKER_API_TOKEN", "")).strip()
        debug_enabled = os.getenv("DJANGO_DEBUG", "False").strip().lower() == "true"
        allow_insecure_dev_core_transport = (
            os.getenv("TENARIE_ALLOW_INSECURE_DEV_CORE_TRANSPORT", "")
            .strip()
            .lower()
            == "true"
        )
        insecure_dev_core_hosts = [
            value.strip()
            for value in os.getenv("TENARIE_INSECURE_DEV_CORE_HOSTS", "").split(",")
            if value.strip()
        ]
        worker_id = str(os.getenv("TENARIE_WORKER_ID", "")).strip()
        capability_keys = [
            value.strip()
            for value in os.getenv(
                "TENARIE_WORKER_CAPABILITY_KEYS",
                "custom_api:get_json,custom_api:linear_steps",
            ).split(",")
            if value.strip()
        ]

        if not base_url:
            raise ValueError("TENARIE_CORE_BASE_URL is required.")
        normalized_base_url = validate_tenarie_core_base_url(
            base_url,
            allow_insecure_http=(
                debug_enabled and allow_insecure_dev_core_transport
            ),
            allowed_insecure_hosts=insecure_dev_core_hosts,
        )
        if not api_token:
            raise ValueError("TENARIE_WORKER_API_TOKEN is required.")
        if not worker_id:
            raise ValueError("TENARIE_WORKER_ID is required.")
        if not capability_keys:
            raise ValueError("TENARIE_WORKER_CAPABILITY_KEYS must include at least one capability.")

        return cls(
            tenarie_core_base_url=normalized_base_url,
            tenarie_worker_api_token=api_token,
            allow_insecure_dev_core_transport=bool(
                debug_enabled and allow_insecure_dev_core_transport
            ),
            worker_id=worker_id,
            capability_keys=capability_keys,
            max_jobs=max(1, min(int(os.getenv("TENARIE_WORKER_MAX_JOBS", "5")), 20)),
            poll_interval_seconds=max(
                1,
                int(os.getenv("TENARIE_WORKER_POLL_INTERVAL_SECONDS", "15")),
            ),
            heartbeat_message=str(
                os.getenv("TENARIE_WORKER_HEARTBEAT_MESSAGE", "Worker started job")
            ).strip(),
            heartbeat_interval_seconds=max(
                10,
                min(
                    int(
                        os.getenv(
                            "TENARIE_WORKER_HEARTBEAT_INTERVAL_SECONDS",
                            "60",
                        )
                    ),
                    60,
                ),
            ),
            connect_timeout_seconds=max(
                1,
                int(os.getenv("TENARIE_WORKER_CONNECT_TIMEOUT_SECONDS", "5")),
            ),
            read_timeout_seconds=max(
                1,
                int(os.getenv("TENARIE_WORKER_READ_TIMEOUT_SECONDS", "30")),
            ),
            execution_max_requests=max(
                1,
                min(
                    int(
                        os.getenv(
                            "TENARIE_WORKER_EXECUTION_MAX_REQUESTS",
                            str(DEFAULT_EXECUTION_MAX_REQUESTS),
                        )
                    ),
                    HARD_EXECUTION_MAX_REQUESTS,
                ),
            ),
            execution_max_seconds=max(
                1,
                min(
                    int(
                        os.getenv(
                            "TENARIE_WORKER_EXECUTION_MAX_SECONDS",
                            str(DEFAULT_EXECUTION_MAX_SECONDS),
                        )
                    ),
                    HARD_EXECUTION_MAX_SECONDS,
                ),
            ),
            insecure_dev_core_hosts=insecure_dev_core_hosts,
        )
