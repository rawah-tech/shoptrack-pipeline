import unittest

from shoptrack.config import (
    ConfigurationError,
    load_target_database_config,
)


class ConfigurationTests(unittest.TestCase):
    def setUp(self):
        self.environment = {
            "SHOPTRACK_DB_HOST": "127.0.0.1",
            "SHOPTRACK_DB_PORT": "5432",
            "SHOPTRACK_DB_NAME": "shoptrack_test",
            "SHOPTRACK_DB_USER": "shoptrack_test",
            "SHOPTRACK_DB_PASSWORD": "private-test-secret",
        }

    def test_valid_runtime_configuration(self):
        settings = load_target_database_config(self.environment)
        self.assertEqual(settings.host, "127.0.0.1")
        self.assertEqual(settings.port, 5432)
        self.assertEqual(settings.name, "shoptrack_test")
        self.assertEqual(settings.user, "shoptrack_test")
        self.assertEqual(settings.password, "private-test-secret")
        self.assertNotIn("private-test-secret", repr(settings))

    def test_missing_credentials_fail_without_exposing_passwords(self):
        env = dict(self.environment)
        env.pop("SHOPTRACK_DB_PASSWORD")
        with self.assertRaises(ConfigurationError) as caught:
            load_target_database_config(env)
        self.assertIn("SHOPTRACK_DB_PASSWORD", str(caught.exception))
        self.assertNotIn("private-test-secret", str(caught.exception))

    def test_invalid_postgres_port_is_rejected(self):
        for port in ("", "0", "-1", "65536", "not-a-number"):
            with self.subTest(port=port):
                env = dict(self.environment)
                env["SHOPTRACK_DB_PORT"] = port
                with self.assertRaises(ConfigurationError):
                    load_target_database_config(env)


if __name__ == "__main__":
    unittest.main()
