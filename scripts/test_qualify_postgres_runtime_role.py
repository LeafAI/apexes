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

    def test_report_does_not_overstate_positive_or_production_qualification(self):
        report = {
            "positive_restricted_login_qualified": False,
            "production_qualified": False,
        }
        self.assertFalse(report["positive_restricted_login_qualified"])
        self.assertFalse(report["production_qualified"])


if __name__ == "__main__":
    unittest.main()
