from __future__ import annotations

import importlib
from unittest import TestCase
from unittest.mock import patch

import config.settings as settings_module


class SettingsTests(TestCase):
    @patch.dict(
        "os.environ",
        {
            "DJANGO_DEBUG": "True",
            "DJANGO_SECRET_KEY": "",
        },
        clear=False,
    )
    def test_settings_generate_ephemeral_secret_key_in_debug_mode(self):
        reloaded_settings = importlib.reload(settings_module)

        self.assertTrue(reloaded_settings.SECRET_KEY)
        self.assertNotEqual(
            reloaded_settings.SECRET_KEY,
            "connector-worker-dev-only-secret-key",
        )

    @patch.dict(
        "os.environ",
        {
            "DJANGO_DEBUG": "False",
            "DJANGO_SECRET_KEY": "",
        },
        clear=False,
    )
    def test_settings_require_secret_key_when_debug_is_false(self):
        with self.assertRaises(RuntimeError) as exc:
            importlib.reload(settings_module)

        self.assertIn("DJANGO_SECRET_KEY", str(exc.exception))
