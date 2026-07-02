"""Focused tests for the connector worker service.

The bootstrap helper keeps the standalone worker package importable from the
repository root test runner, where the main Django project already owns the
top-level `connectors` package name.
"""

from __future__ import annotations

from pathlib import Path
import sys


def _bootstrap_worker_service_imports() -> None:
    """Make the standalone worker packages importable from the repo test runner."""
    worker_root = Path(__file__).resolve().parents[1]
    worker_root_str = str(worker_root)
    if worker_root_str not in sys.path:
        sys.path.insert(0, worker_root_str)

    try:
        import connectors
    except ImportError:
        return

    worker_connectors_path = str(worker_root / "connectors")
    connectors_package_paths = list(getattr(connectors, "__path__", []))
    if worker_connectors_path not in connectors_package_paths:
        connectors.__path__.append(worker_connectors_path)


_bootstrap_worker_service_imports()
