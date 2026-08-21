"""Focused safety coverage for the Ubuntu connector-worker installer."""

from __future__ import annotations

import io
import stat
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import call, patch

import install_ubuntu as installer


class EnvironmentRenderingTests(unittest.TestCase):
    """Verify generated and preserved dotenv values keep the secret boundary intact."""

    def test_render_environment_generates_container_secrets_for_a_clean_install(self):
        with (
            patch("install_ubuntu.prompt", side_effect=[
                "https://tenant.example.com",
                "worker-one",
                installer.DEFAULT_CAPABILITY_KEYS,
            ]),
            patch("install_ubuntu.prompt_secret", return_value="worker-api-key"),
            patch("install_ubuntu.secrets.token_urlsafe", side_effect=["django-secret", "redis-secret"]),
        ):
            rendered = installer.render_environment({})

        self.assertIn("DJANGO_SECRET_KEY='django-secret'", rendered)
        self.assertIn("TENARIE_CORE_BASE_URL='https://tenant.example.com'", rendered)
        self.assertIn("TENARIE_WORKER_API_TOKEN='worker-api-key'", rendered)
        self.assertIn("REDIS_PASSWORD='redis-secret'", rendered)
        self.assertNotIn("replace-with-a-unique-secret-key", rendered)
        self.assertNotIn("REDIS_PASSWORD=replace-with-redis-password", rendered)

    def test_render_environment_preserves_connector_secret_assignments(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            env_path = Path(temporary_directory) / ".env"
            env_path.write_text(
                "DJANGO_SECRET_KEY='existing-django'\n"
                "REDIS_PASSWORD='existing-redis'\n"
                "CLOUDFLARE_API_TOKEN='provider-secret'\n",
                encoding="utf-8",
            )
            existing_values = installer.load_env(env_path)
            with (
                patch.object(installer, "ENV_PATH", env_path),
                patch("install_ubuntu.prompt", side_effect=[
                    "https://tenant.example.com",
                    "worker-one",
                    installer.DEFAULT_CAPABILITY_KEYS,
                ]),
                patch("install_ubuntu.prompt_secret", return_value="replacement-worker-key"),
                patch("install_ubuntu.confirm", return_value=False),
            ):
                rendered = installer.render_environment(existing_values)

        self.assertIn("DJANGO_SECRET_KEY='existing-django'", rendered)
        self.assertIn("REDIS_PASSWORD='existing-redis'", rendered)
        self.assertIn("CLOUDFLARE_API_TOKEN='provider-secret'", rendered)
        self.assertEqual(rendered.count("CLOUDFLARE_API_TOKEN="), 1)

    def test_validate_core_url_rejects_insecure_or_credential_bearing_urls(self):
        for value in (
            "http://tenant.example.com",
            "https://token@tenant.example.com",
            "https://tenant.example.com/?access_token=secret",
        ):
            with self.assertRaisesRegex(installer.InstallError, "https://"):
                installer.validate_core_url(value)

    def test_write_private_file_is_owner_only(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            path = Path(temporary_directory) / ".env"
            installer.write_private_file(path, "SAFE_SETTING='value'\n")

            self.assertEqual(path.read_text(encoding="utf-8"), "SAFE_SETTING='value'\n")
            self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o600)


class DockerInstallationTests(unittest.TestCase):
    """Verify clean-server dependency installation and Compose startup behavior."""

    def test_install_docker_prerequisites_installs_missing_engine_and_compose_plugin(self):
        with (
            patch("install_ubuntu.shutil.which", return_value=None),
            patch("install_ubuntu.run") as run,
        ):
            installer.install_docker_prerequisites()

        self.assertEqual(
            run.call_args_list,
            [
                call(["apt-get", "update"]),
                call(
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
                ),
                call(["systemctl", "enable", "--now", "docker"]),
                call(["docker", "info"], display_command=["docker", "info"]),
                call(["docker", "compose", "version"]),
            ],
        )

    def test_configure_worker_services_validates_before_building_and_starting(self):
        with patch("install_ubuntu.run") as run:
            installer.configure_worker_services()

        commands = [item.args[0] for item in run.call_args_list]
        self.assertIn("config", commands[0])
        self.assertIn("build", commands[1])
        self.assertEqual(commands[1][-1], "worker-poller")
        self.assertIn("up", commands[2])
        self.assertEqual(commands[2][-3:], ["redis", "worker-executor", "worker-poller"])

    def test_wait_for_readiness_reports_the_successful_broker_check(self):
        with (
            patch("install_ubuntu.command_succeeds", return_value=True),
            patch("install_ubuntu.run") as run,
        ):
            installer.wait_for_readiness()

        command = run.call_args.args[0]
        self.assertIn("worker_healthcheck", command)
        self.assertIn("--check-broker", command)


class InstallerSafetyTests(unittest.TestCase):
    """Verify output ordering and error reporting remain secret-safe."""

    def test_run_uses_redacted_display_command_in_a_failure(self):
        secret = "worker-api-key-must-not-appear"
        with patch(
            "install_ubuntu.subprocess.run",
            side_effect=subprocess.CalledProcessError(1, ["docker"], stderr="connection failed"),
        ):
            with self.assertRaises(installer.InstallError) as raised:
                installer.run(
                    ["docker", "compose", "--env-file", secret, "config"],
                    display_command=["docker", "compose", "--env-file", "<redacted>", "config"],
                )

        self.assertIn("<redacted>", str(raised.exception))
        self.assertNotIn(secret, str(raised.exception))

    def test_require_clean_checkout_rejects_untracked_worker_source(self):
        repository_root = Path("/repository")
        service_root = repository_root / "services" / "connector_worker"
        with (
            patch.object(installer, "SERVICE_ROOT", service_root),
            patch("install_ubuntu.command_succeeds", return_value=True),
            patch(
                "install_ubuntu.run",
                side_effect=[
                    subprocess.CompletedProcess([], 0, stdout=f"{repository_root}\n"),
                    subprocess.CompletedProcess([], 0, stdout="?? runtime/unreviewed.py\n"),
                ],
            ),
        ):
            with self.assertRaisesRegex(installer.InstallError, "unclean worker source checkout"):
                installer.require_clean_checkout()

    def test_main_prints_connector_secret_instruction_only_after_readiness(self):
        stdout = io.StringIO()
        events: list[str] = []
        with (
            patch("install_ubuntu.require_ubuntu"),
            patch("install_ubuntu.require_clean_checkout", return_value="commit"),
            patch("install_ubuntu.install_docker_prerequisites"),
            patch("install_ubuntu.load_env", return_value={}),
            patch("install_ubuntu.render_environment", return_value="SAFE_SETTING='value'\n"),
            patch("install_ubuntu.write_private_file"),
            patch("install_ubuntu.configure_worker_services", side_effect=lambda: events.append("configured")),
            patch("install_ubuntu.wait_for_readiness", side_effect=lambda: events.append("ready")),
            patch("install_ubuntu.report_release", side_effect=lambda _: events.append("reported")),
            patch.object(installer.sys, "stdout", stdout),
        ):
            result = installer.main()

        self.assertEqual(result, 0)
        self.assertEqual(events, ["configured", "ready", "reported"])
        self.assertIn("Add connector-specific secrets", stdout.getvalue())


if __name__ == "__main__":
    unittest.main()
