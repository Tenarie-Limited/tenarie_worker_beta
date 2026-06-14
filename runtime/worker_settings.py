"""Environment-backed runtime settings for the worker process."""

from __future__ import annotations

from dataclasses import dataclass
import os
from urllib.parse import urlparse


@dataclass(frozen=True)
class WorkerRuntimeSettings:
    """Resolved runtime settings for one worker process."""

    tenarie_core_base_url: str
    tenarie_worker_api_token: str
    worker_id: str
    capability_keys: list[str]
    max_jobs: int
    poll_interval_seconds: int
    heartbeat_message: str
    connect_timeout_seconds: int
    read_timeout_seconds: int

    @classmethod
    def from_env(cls) -> "WorkerRuntimeSettings":
        """Build runtime settings from environment variables."""
        base_url = str(os.getenv("TENARIE_CORE_BASE_URL", "")).strip().rstrip("/")
        api_token = str(os.getenv("TENARIE_WORKER_API_TOKEN", "")).strip()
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
        parsed_base_url = urlparse(base_url)
        if parsed_base_url.scheme != "https" or not parsed_base_url.netloc:
            raise ValueError("TENARIE_CORE_BASE_URL must be one valid https:// URL.")
        if not api_token:
            raise ValueError("TENARIE_WORKER_API_TOKEN is required.")
        if not worker_id:
            raise ValueError("TENARIE_WORKER_ID is required.")
        if not capability_keys:
            raise ValueError("TENARIE_WORKER_CAPABILITY_KEYS must include at least one capability.")

        return cls(
            tenarie_core_base_url=base_url,
            tenarie_worker_api_token=api_token,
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
            connect_timeout_seconds=max(
                1,
                int(os.getenv("TENARIE_WORKER_CONNECT_TIMEOUT_SECONDS", "5")),
            ),
            read_timeout_seconds=max(
                1,
                int(os.getenv("TENARIE_WORKER_READ_TIMEOUT_SECONDS", "30")),
            ),
        )
