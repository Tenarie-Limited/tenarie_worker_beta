#!/usr/bin/env python3
"""Install or update the Tenarie connector worker on Ubuntu 24.04.

Run this script as root from a clean, reviewed worker repository checkout:

    sudo python3 install_ubuntu.py

It installs the Docker prerequisites, creates or updates the local ``.env``,
and starts the bundled Redis, poller, and executor Compose services. Connector
credentials intentionally remain a manual, worker-local configuration step.
"""

from __future__ import annotations

import ast
import getpass
import os
import platform
import secrets
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from urllib.parse import urlparse


SERVICE_ROOT = Path(__file__).resolve().parent
ENV_TEMPLATE_PATH = SERVICE_ROOT / "env.example"
ENV_PATH = SERVICE_ROOT / ".env"
COMPOSE_PATH = SERVICE_ROOT / "compose.yaml"
WORKER_IMAGE = "tenarie-connector-worker:0.1.1-beta"
HEALTHCHECK_TIMEOUT_SECONDS = 90
HEALTHCHECK_POLL_INTERVAL_SECONDS = 2
DEFAULT_CAPABILITY_KEYS = "custom_api:get_json,custom_api:linear_steps"

INSTALLER_KEYS = {
    "DJANGO_SECRET_KEY",
    "DJANGO_DEBUG",
    "DJANGO_ALLOWED_HOSTS",
    "TENARIE_CORE_BASE_URL",
    "TENARIE_WORKER_API_TOKEN",
    "TENARIE_WORKER_ID",
    "TENARIE_WORKER_CAPABILITY_KEYS",
    "TENARIE_WORKER_MAX_JOBS",
    "TENARIE_WORKER_POLL_INTERVAL_SECONDS",
    "TENARIE_WORKER_HEARTBEAT_MESSAGE",
    "TENARIE_WORKER_HEARTBEAT_INTERVAL_SECONDS",
    "TENARIE_WORKER_CONNECT_TIMEOUT_SECONDS",
    "TENARIE_WORKER_READ_TIMEOUT_SECONDS",
    "TENARIE_WORKER_EXECUTION_MAX_REQUESTS",
    "TENARIE_WORKER_EXECUTION_MAX_SECONDS",
    "TENARIE_WORKER_EXECUTOR_CONCURRENCY",
    "REDIS_HOST",
    "REDIS_PORT",
    "REDIS_DB",
    "REDIS_PASSWORD",
}


class InstallError(RuntimeError):
    """Report an installation problem without exposing secret values."""


def run(
    command: list[str],
    *,
    cwd: Path | None = None,
    capture: bool = False,
    display_command: list[str] | None = None,
) -> subprocess.CompletedProcess[str]:
    """Run one command and convert expected failures to a safe installer error."""
    try:
        return subprocess.run(
            command,
            cwd=cwd,
            text=True,
            check=True,
            capture_output=capture,
        )
    except FileNotFoundError as exc:
        raise InstallError(f"Required command is unavailable: {command[0]}") from exc
    except subprocess.CalledProcessError as exc:
        detail = exc.stderr.strip() if exc.stderr else ""
        safe_command = display_command or command
        command_summary = safe_command if display_command else command[:3]
        raise InstallError(
            f"Command failed: {' '.join(command_summary)}. {detail}".strip()
        ) from exc


def command_succeeds(command: list[str], *, cwd: Path | None = None) -> bool:
    """Return whether a quiet readiness probe completed successfully."""
    try:
        completed = subprocess.run(
            command,
            cwd=cwd,
            text=True,
            check=False,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
    except FileNotFoundError as exc:
        raise InstallError(f"Required command is unavailable: {command[0]}") from exc
    return completed.returncode == 0


def prompt(label: str, *, default: str | None = None, required: bool = True) -> str:
    """Prompt for a visible one-line value."""
    while True:
        suffix = f" [{default}]" if default else ""
        value = input(f"{label}{suffix}: ").strip() or (default or "")
        if value or not required:
            return require_one_line(value, label=label)
        print("A value is required.")


def prompt_secret(label: str, *, existing_value: str | None = None) -> str:
    """Prompt for a secret without echoing it, preserving an existing value on blank."""
    suffix = " [press Enter to keep the existing value]" if existing_value else ""
    while True:
        value = getpass.getpass(f"{label}{suffix}: ")
        if value:
            return require_one_line(value, label=label)
        if existing_value:
            return existing_value
        print("A value is required.")


def confirm(label: str, *, default: bool = True) -> bool:
    """Prompt for an explicit yes/no decision."""
    choice = "Y/n" if default else "y/N"
    while True:
        answer = input(f"{label} [{choice}]: ").strip().lower()
        if not answer:
            return default
        if answer in {"y", "yes"}:
            return True
        if answer in {"n", "no"}:
            return False
        print("Enter y or n.")


def require_one_line(value: str, *, label: str) -> str:
    """Reject dotenv-injection characters from interactive input."""
    if "\x00" in value or "\n" in value or "\r" in value:
        raise InstallError(f"{label} must be one line.")
    return value


def require_ubuntu() -> None:
    """Confirm this script runs with the supported OS and Python runtime."""
    if os.geteuid() != 0:
        raise InstallError("Run as root: sudo python3 install_ubuntu.py")
    if platform.system() != "Linux":
        raise InstallError("This installer must run on Ubuntu 24.04.")
    try:
        release = Path("/etc/os-release").read_text(encoding="utf-8")
    except OSError as exc:
        raise InstallError("Unable to read /etc/os-release.") from exc
    if "ID=ubuntu" not in release or 'VERSION_ID="24.04"' not in release:
        raise InstallError("Ubuntu 24.04 is required.")
    if sys.version_info < (3, 12):
        raise InstallError("Python 3.12 or newer is required.")
    for path in (ENV_TEMPLATE_PATH, COMPOSE_PATH, SERVICE_ROOT / "Dockerfile"):
        if not path.is_file():
            raise InstallError(f"Run from a complete worker checkout; missing {path.name}.")


def require_clean_checkout() -> str:
    """Return the source commit after rejecting modified worker source files."""
    repository_root = run(
        ["git", "rev-parse", "--show-toplevel"], cwd=SERVICE_ROOT, capture=True
    ).stdout.strip()
    if not repository_root:
        raise InstallError("The worker must be installed from a Git repository checkout.")
    relative_service_path = str(SERVICE_ROOT.relative_to(Path(repository_root)))
    if not command_succeeds(
        ["git", "diff", "--quiet", "--", relative_service_path],
        cwd=Path(repository_root),
    ):
        raise InstallError("Refusing to build from modified worker source files.")
    status = run(
        ["git", "status", "--porcelain", "--untracked-files=all", "--", relative_service_path],
        cwd=Path(repository_root),
        capture=True,
    ).stdout.strip()
    if status:
        raise InstallError("Refusing to build from an unclean worker source checkout.")
    return run(["git", "rev-parse", "HEAD"], cwd=SERVICE_ROOT, capture=True).stdout.strip()


def install_docker_prerequisites() -> None:
    """Install Docker only when the engine or Compose plugin is unavailable."""
    docker_available = shutil.which("docker") is not None
    compose_available = docker_available and command_succeeds(["docker", "compose", "version"])
    if not docker_available or not compose_available:
        run(["apt-get", "update"])
        run(
            [
                "apt-get",
                "install",
                "-y",
                "ca-certificates",
                "curl",
                "docker.io",
                "docker-compose-v2",
                "git",
            ]
        )
    run(["systemctl", "enable", "--now", "docker"])
    run(["docker", "info"], display_command=["docker", "info"])
    run(["docker", "compose", "version"])


def load_env(path: Path) -> dict[str, str]:
    """Read simple dotenv assignments without evaluating shell expressions."""
    if not path.exists():
        return {}
    values: dict[str, str] = {}
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, raw_value = line.split("=", 1)
        key = key.strip()
        if not key:
            continue
        value = raw_value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in {"'", '"'}:
            try:
                value = ast.literal_eval(value)
            except (SyntaxError, ValueError):
                value = value[1:-1]
        values[key] = value
    return values


def dotenv_value(value: str) -> str:
    """Encode a value as a literal dotenv single-quoted string."""
    require_one_line(value, label="Environment value")
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"


def validate_core_url(value: str) -> str:
    """Accept one production HTTPS Tenarie Core base URL."""
    normalized = require_one_line(value.strip().rstrip("/"), label="Tenarie Core base URL")
    parsed = urlparse(normalized)
    try:
        port = parsed.port
    except ValueError as exc:
        raise InstallError("Tenarie Core base URL has an invalid port.") from exc
    if (
        parsed.scheme.lower() != "https"
        or not parsed.hostname
        or parsed.username
        or parsed.password
        or parsed.query
        or parsed.fragment
        or port == 0
    ):
        raise InstallError("Tenarie Core base URL must be one valid https:// URL without credentials or query data.")
    return normalized


def generated_worker_id() -> str:
    """Return a stable, readable default identifier for this host."""
    hostname = require_one_line(platform.node().strip() or "host", label="Host name")
    return f"connector-worker-{hostname}"


def render_environment(existing_values: dict[str, str]) -> str:
    """Render installer-owned values and preserve existing connector secret entries."""
    existing_core_url = existing_values.get("TENARIE_CORE_BASE_URL", "")
    core_url = validate_core_url(prompt("Tenarie Core base URL", default=existing_core_url or None))
    worker_api_token = prompt_secret(
        "Tenarie worker API key", existing_value=existing_values.get("TENARIE_WORKER_API_TOKEN")
    )
    worker_id = prompt(
        "Worker identifier",
        default=existing_values.get("TENARIE_WORKER_ID") or generated_worker_id(),
    )
    capability_keys = prompt(
        "Worker capability keys",
        default=existing_values.get("TENARIE_WORKER_CAPABILITY_KEYS") or DEFAULT_CAPABILITY_KEYS,
    )

    rotate_generated_secrets = bool(existing_values) and confirm(
        "Regenerate the Django and Redis secrets", default=False
    )
    django_secret = existing_values.get("DJANGO_SECRET_KEY", "")
    redis_password = existing_values.get("REDIS_PASSWORD", "")
    if rotate_generated_secrets or not django_secret or django_secret == "replace-with-a-unique-secret-key":
        django_secret = secrets.token_urlsafe(64)
    if rotate_generated_secrets or not redis_password or redis_password == "replace-with-redis-password":
        redis_password = secrets.token_urlsafe(32)

    values = {
        "DJANGO_SECRET_KEY": django_secret,
        "DJANGO_DEBUG": "False",
        "DJANGO_ALLOWED_HOSTS": existing_values.get("DJANGO_ALLOWED_HOSTS", "localhost,127.0.0.1"),
        "TENARIE_CORE_BASE_URL": core_url,
        "TENARIE_WORKER_API_TOKEN": worker_api_token,
        "TENARIE_WORKER_ID": worker_id,
        "TENARIE_WORKER_CAPABILITY_KEYS": capability_keys,
        "TENARIE_WORKER_MAX_JOBS": existing_values.get("TENARIE_WORKER_MAX_JOBS", "5"),
        "TENARIE_WORKER_POLL_INTERVAL_SECONDS": existing_values.get("TENARIE_WORKER_POLL_INTERVAL_SECONDS", "15"),
        "TENARIE_WORKER_HEARTBEAT_MESSAGE": existing_values.get(
            "TENARIE_WORKER_HEARTBEAT_MESSAGE", "Worker started job"
        ),
        "TENARIE_WORKER_HEARTBEAT_INTERVAL_SECONDS": existing_values.get(
            "TENARIE_WORKER_HEARTBEAT_INTERVAL_SECONDS", "60"
        ),
        "TENARIE_WORKER_CONNECT_TIMEOUT_SECONDS": existing_values.get(
            "TENARIE_WORKER_CONNECT_TIMEOUT_SECONDS", "5"
        ),
        "TENARIE_WORKER_READ_TIMEOUT_SECONDS": existing_values.get(
            "TENARIE_WORKER_READ_TIMEOUT_SECONDS", "30"
        ),
        "TENARIE_WORKER_EXECUTION_MAX_REQUESTS": existing_values.get(
            "TENARIE_WORKER_EXECUTION_MAX_REQUESTS", "400"
        ),
        "TENARIE_WORKER_EXECUTION_MAX_SECONDS": existing_values.get(
            "TENARIE_WORKER_EXECUTION_MAX_SECONDS", "600"
        ),
        "TENARIE_WORKER_EXECUTOR_CONCURRENCY": existing_values.get(
            "TENARIE_WORKER_EXECUTOR_CONCURRENCY", "2"
        ),
        "REDIS_HOST": "redis",
        "REDIS_PORT": "6379",
        "REDIS_DB": "2",
        "REDIS_PASSWORD": redis_password,
    }

    rendered_lines: list[str] = []
    rendered_keys: set[str] = set()
    for raw_line in ENV_TEMPLATE_PATH.read_text(encoding="utf-8").splitlines():
        stripped = raw_line.strip()
        if stripped and not stripped.startswith("#") and "=" in raw_line:
            key, _ = raw_line.split("=", 1)
            key = key.strip()
            if key in values:
                rendered_lines.append(f"{key}={dotenv_value(values[key])}")
                rendered_keys.add(key)
                continue
        rendered_lines.append(raw_line)

    missing_template_keys = INSTALLER_KEYS.intersection(values).difference(rendered_keys)
    if missing_template_keys:
        raise InstallError(
            f"env.example is missing installer settings: {', '.join(sorted(missing_template_keys))}."
        )

    preserved_lines = _preserved_connector_lines(existing_values, rendered_keys)
    if preserved_lines:
        rendered_lines.extend(
            [
                "",
                "# Existing connector-specific settings preserved by install_ubuntu.py.",
                *preserved_lines,
            ]
        )
    return "\n".join(rendered_lines).rstrip() + "\n"


def _preserved_connector_lines(existing_values: dict[str, str], rendered_keys: set[str]) -> list[str]:
    """Return existing non-installer assignments without revealing them in output."""
    if not ENV_PATH.exists():
        return []
    preserved: list[str] = []
    for raw_line in ENV_PATH.read_text(encoding="utf-8").splitlines():
        stripped = raw_line.strip()
        if not stripped or stripped.startswith("#") or "=" not in raw_line:
            continue
        key, _ = raw_line.split("=", 1)
        key = key.strip()
        if key and key not in rendered_keys and key not in INSTALLER_KEYS and key in existing_values:
            preserved.append(raw_line)
    return preserved


def write_private_file(path: Path, content: str) -> None:
    """Atomically replace the dotenv file with root-only permissions."""
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        with tempfile.NamedTemporaryFile(
            "w", encoding="utf-8", dir=path.parent, delete=False
        ) as handle:
            handle.write(content)
            temporary_path = Path(handle.name)
        temporary_path.chmod(0o600)
        temporary_path.replace(path)
        path.chmod(0o600)
    except OSError as exc:
        raise InstallError(f"Unable to write {path}: {exc}") from exc


def compose_command(*arguments: str) -> list[str]:
    """Build a Compose command pinned to this worker checkout and dotenv file."""
    return [
        "docker",
        "compose",
        "--project-directory",
        str(SERVICE_ROOT),
        "--env-file",
        str(ENV_PATH),
        *arguments,
    ]


def configure_worker_services() -> None:
    """Validate, build, and start the narrowly scoped connector-worker stack."""
    run(compose_command("config", "--quiet"), cwd=SERVICE_ROOT)
    # Both worker services intentionally share one build context and image tag.
    # Building one canonical service avoids concurrent exporters racing for it.
    run(compose_command("build", "worker-poller"), cwd=SERVICE_ROOT)
    run(
        compose_command("up", "--detach", "redis", "worker-executor", "worker-poller"),
        cwd=SERVICE_ROOT,
    )


def wait_for_readiness() -> None:
    """Wait for the configured worker to prove its local Redis connectivity."""
    healthcheck_command = compose_command(
        "exec", "--no-TTY", "worker-poller", "python", "manage.py", "worker_healthcheck", "--check-broker"
    )
    deadline = time.monotonic() + HEALTHCHECK_TIMEOUT_SECONDS
    while time.monotonic() < deadline:
        if command_succeeds(healthcheck_command, cwd=SERVICE_ROOT):
            run(healthcheck_command, cwd=SERVICE_ROOT)
            return
        time.sleep(HEALTHCHECK_POLL_INTERVAL_SECONDS)
    raise InstallError("Worker services did not become ready within 90 seconds.")


def report_release(commit: str) -> None:
    """Print non-secret source and image identity for the operator's deployment record."""
    image_id = run(
        ["docker", "image", "inspect", "--format", "{{.Id}}", WORKER_IMAGE],
        capture=True,
    ).stdout.strip()
    print(f"Using worker repository commit: {commit}")
    print(f"Built worker image ID: {image_id}")


def main() -> int:
    """Run the supported Ubuntu installation or update workflow."""
    try:
        require_ubuntu()
        commit = require_clean_checkout()
        install_docker_prerequisites()
        existing_values = load_env(ENV_PATH)
        if existing_values and not confirm(
            "Update the existing worker configuration while preserving connector secrets", default=True
        ):
            raise InstallError("Keeping the existing .env. No changes were made.")
        write_private_file(ENV_PATH, render_environment(existing_values))
        configure_worker_services()
        wait_for_readiness()
        report_release(commit)
        print("\nConnector worker services are ready.")
        print(f"Add connector-specific secrets to {ENV_PATH}; their names must exactly match each Connector auth reference key.")
        print("After adding or changing connector secrets, run this installer again or use docker compose up -d --force-recreate worker-executor worker-poller.")
    except (InstallError, KeyboardInterrupt) as exc:
        print(f"\nInstallation stopped: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
