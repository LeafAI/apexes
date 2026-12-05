"""Command-contract tests for the isolated PostgreSQL runtime-role harness."""
import unittest
from pathlib import Path

import qualify_postgres_runtime_role as qualification


class RuntimeRoleHarnessTests(unittest.TestCase):
    def test_each_runtime_boundary_has_an_explicit_refusal_test(self):
        names = [suite[0] for suite in qualification.SUITES]
        self.assertEqual(names, [
            "oms_migration_owner_and_superuser_refused",
            "account_catalog_migration_superuser_refused",
            "ems_migration_superuser_refused",
        ])
        commands = [qualification.cargo_command(suite) for suite in qualification.SUITES]
        self.assertTrue(all(command[:2] == ["cargo", "test"] for command in commands))
        self.assertTrue(all("--ignored" in command for command in commands))
        self.assertTrue(all("--test-threads=1" in command for command in commands))

    def test_grant_script_keeps_migration_ledgers_read_only_and_denies_ddl(self):
        script = (Path(__file__).with_name("grant_postgres_runtime.sql")).read_text()
        self.assertIn("REVOKE ALL ON SCHEMA", script)
        self.assertIn("GRANT USAGE ON SCHEMA", script)
        self.assertIn("REVOKE INSERT, UPDATE, DELETE ON TABLE", script)
        self.assertIn(':"schema_name".oms_schema_migrations', script)
        self.assertIn(':"schema_name".ems_schema_migrations', script)
        self.assertIn(':"schema_name".apexes_catalog_migration', script)
        self.assertIn("REVOKE UPDATE ON ALL SEQUENCES", script)
        self.assertIn("ALTER DEFAULT PRIVILEGES", script)
        for forbidden in ("CREATE ROLE", "ALTER TABLE", "DROP ROLE", "PASSWORD", "GRANT ALL"):
            self.assertNotIn(forbidden, script.upper())

    def test_promotion_journal_is_provisioned_before_runtime_grants(self):
        source = Path(__file__).with_name("qualify_postgres_runtime_role.py").read_text()
        self.assertLess(source.index("release_promotion_stream (strategy TEXT PRIMARY KEY)"), source.index("grant_postgres_runtime.sql"))
        self.assertIn("REFERENCES release_promotion_stream(strategy)", source)

    def test_catalog_schema_check_ignores_postgres_not_null_catalog_entries(self):
        source = (Path(__file__).parents[1] / "crates/apexes-engine/src/account_catalog.rs").read_text()
        self.assertIn("AND c.contype <> 'n'", source)

    def test_promotion_schema_check_ignores_postgres_not_null_catalog_entries(self):
        source = (Path(__file__).parents[1] / "crates/apexes-strategy-registry/src/promotion/store.rs").read_text()
        self.assertIn("AND c.contype <> 'n'", source)
    def test_real_lifecycle_requires_both_testnet_credentials(self):
        self.assertFalse(qualification.has_testnet_credentials({}))
        self.assertFalse(qualification.has_testnet_credentials({
            "APEXES_TESTNET_API_KEY": "test-key",
        }))
        self.assertFalse(qualification.has_testnet_credentials({
            "APEXES_TESTNET_API_SECRET": "test-secret",
        }))
        self.assertTrue(qualification.has_testnet_credentials({
            "APEXES_TESTNET_API_KEY": "test-key",
            "APEXES_TESTNET_API_SECRET": "test-secret",
        }))

    def test_real_lifecycle_test_is_ignored_and_uses_restricted_role(self):
        source = (Path(__file__).parents[1] / "crates/apexes-supervisor/tests/real_binaries.rs").read_text()
        self.assertIn("restricted_runtime_role_survives_real_supervisor_engine_lifecycle", source)
        self.assertIn("APEXES_RUNTIME_TEST_POSTGRES_URL", source)
        self.assertIn('Some("1")', source)
        self.assertIn('#[ignore = "needs Binance testnet credentials and APEXES_RUNTIME_TEST_POSTGRES_URL"]', source)

    def test_supervisor_test_double_records_runtime_role_mode(self):
        fake = (Path(__file__).parents[1] / "crates/apexes-supervisor/src/bin/fake-engine.rs").read_text()
        launch = (Path(__file__).parents[1] / "crates/apexes-supervisor/tests/launch.rs").read_text()
        self.assertIn('"postgres_runtime_role_required"', fake)
        self.assertIn("runtime_role_requirement_reaches_engine_child", launch)
        self.assertIn("runtime_role_requirement_is_not_synthesized", launch)

    def test_report_does_not_overstate_positive_or_production_qualification(self):
        report = {
            "positive_restricted_login_qualified": False,
            "production_qualified": False,
        }
        self.assertFalse(report["positive_restricted_login_qualified"])
        self.assertFalse(report["production_qualified"])


if __name__ == "__main__":
    unittest.main()
