"""Validation helpers for the worker's Tenarie Core base URL.

This policy is intentionally narrower than source-request URL handling. It
applies only to worker-to-core transport and preserves the production `https://`
requirement while allowing a debug-only `http://` exception for loopback hosts
and a small explicit development allowlist.
"""

from __future__ import annotations

import ipaddress
from typing import Iterable
from urllib.parse import urlparse


def validate_tenarie_core_base_url(
    base_url: str,
    *,
    allow_insecure_http: bool = False,
    allowed_insecure_hosts: Iterable[str] | None = None,
) -> str:
    """Return one normalized core base URL or raise ``ValueError``."""
    normalized_base_url = str(base_url or "").strip().rstrip("/")
    parsed_base_url = urlparse(normalized_base_url)
    if not parsed_base_url.netloc:
        raise ValueError("TENARIE_CORE_BASE_URL must be one valid https:// URL.")

    scheme = parsed_base_url.scheme.lower()
    if scheme == "https":
        return normalized_base_url

    normalized_allowed_hosts = _normalize_allowed_insecure_hosts(allowed_insecure_hosts)
    if (
        scheme == "http"
        and allow_insecure_http
        and (
            _is_loopback_host(parsed_base_url.hostname)
            or _is_explicitly_allowed_dev_host(
                parsed_base_url.hostname,
                allowed_hosts=normalized_allowed_hosts,
            )
        )
    ):
        return normalized_base_url

    if scheme == "http" and allow_insecure_http:
        raise ValueError(
            "TENARIE_CORE_BASE_URL may use http:// only for localhost, 127.0.0.1, ::1, "
            "or one host/IP listed in TENARIE_INSECURE_DEV_CORE_HOSTS during debug development."
        )

    raise ValueError("TENARIE_CORE_BASE_URL must be one valid https:// URL.")


def _is_loopback_host(hostname: str | None) -> bool:
    """Return True when ``hostname`` resolves to a local loopback literal."""
    normalized_host = str(hostname or "").strip().lower()
    if normalized_host == "localhost":
        return True
    try:
        return ipaddress.ip_address(normalized_host).is_loopback
    except ValueError:
        return False


def _normalize_allowed_insecure_hosts(hosts: Iterable[str] | None) -> set[str]:
    """Return one exact-match set of allowed debug-only HTTP hosts."""
    normalized_hosts: set[str] = set()
    for host in hosts or ():
        normalized_host = str(host or "").strip().lower()
        if not normalized_host:
            continue
        try:
            normalized_host = str(ipaddress.ip_address(normalized_host))
        except ValueError:
            pass
        normalized_hosts.add(normalized_host)
    return normalized_hosts


def _is_explicitly_allowed_dev_host(
    hostname: str | None,
    *,
    allowed_hosts: set[str],
) -> bool:
    """Return True when one host or IP matches the explicit debug allowlist."""
    normalized_host = str(hostname or "").strip().lower()
    if not normalized_host:
        return False
    try:
        normalized_host = str(ipaddress.ip_address(normalized_host))
    except ValueError:
        pass
    return normalized_host in allowed_hosts
