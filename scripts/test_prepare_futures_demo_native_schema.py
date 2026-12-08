"""Fresh schema portable preparation, independent pins and fail-closed invocation."""
import copy
import json
from pathlib import Path
import subprocess
import sys
import unittest
from unittest.mock import patch

import apply_futures_demo_native_grants as grants
import prepare_futures_demo_native_schema as schema
import review_futures_demo_operator as r
import test_apply_futures_demo_native_grants as grant_tests


class SchemaTests(unittest.TestCase):
    def setUp(self):
        # Reuse the staged fixture, but never use its plan or provision
        # inputs: preparation occurs before either role can be inspected.
        fixture = grant_tests.GrantsTests("test_offline_review_never_starts_process")
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        self.install, self.psql = fixture.install, fixture.psql
        old = fixture.args
        self.args = schema.parser().parse_args([
            "review", "--manifest-sha256", old.manifest_sha256,
            "--sql-sha256", r.sha((self.install / schema.SQL).read_bytes()),
            "--product", r.PRODUCT, "--credential-sha256", fixture.plan["credential_sha256"],
            "--database-name", old.database_name, "--database-oid", str(old.database_oid),
            "--admin-role", old.admin_role, "--admin-role-oid", "101",
            "--migration-role", old.migration_role, "--migration-role-oid", "102",
            "--runtime-role", old.runtime_role, "--runtime-role-oid", "103",
            "--host", old.host, "--port", str(old.port), "--connection", old.connection,
        ])

    def apply_args(self):
        args = copy.copy(self.args)
        args.action, args.confirm, args.psql = "apply", "fresh-demo-schema-only", str(self.psql)
        return args

    def test_review_requires_no_process_or_account(self):
        with patch.object(grants.subprocess, "run") as run:
            result = schema.perform(self.args, self.install)
        run.assert_not_called()
        self.assertEqual(result["schema"], "apexes_futures_demo_" + self.args.credential_sha256[:40])
        for name in ("administrator_process_succeeded", "schema_creation_reported",
                     "physical_database_identity_verified", "owner_provisioned",
                     "ownership_reserved", "exchange_state_verified", "strategy_execution_enabled",
                     "authenticated_demo_qualification_claimed", "automatic_restart_allowed"):
            self.assertIs(result[name], False, name)
        for name in ("independent_role_connection_inspection_required", "owner_provisioning_required",
                     "initial_runtime_grants_required"):
            self.assertIs(result[name], True, name)

    def test_explicit_process_uses_exact_sql_and_selected_catalog_identities(self):
        args = self.apply_args()
        with patch.object(grants.subprocess, "run", return_value=subprocess.CompletedProcess([], 0)) as run:
            result = schema.perform(args, self.install, {"PGPASSWORD": "fixture", "PGHOST": "other",
                                                        "APEXES_FUTURES_DEMO_API_KEY": "never-pass"})
        run.assert_called_once()
        argv, = run.call_args.args
        kw = run.call_args.kwargs
        self.assertEqual(argv[0], str(self.psql))
        self.assertEqual(argv[-2:], ["-f", "-"])
        for name in ("database_oid", "admin_role_oid", "migration_role_oid",
                     "runtime_role_oid", "credential_sha256"):
            self.assertIn(name + "=" + str(getattr(args, name)), argv)
        self.assertEqual(kw["input"], (self.install / schema.SQL).read_bytes())
        self.assertEqual(kw["env"]["PGPASSWORD"], "fixture")
        self.assertNotIn("PGHOST", kw["env"])
        self.assertNotIn("APEXES_FUTURES_DEMO_API_KEY", kw["env"])
        self.assertTrue(result["schema_creation_reported"])
        self.assertFalse(result["owner_provisioned"])

    def test_refuse_malformed_selection_before_process(self):
        for field, value in (("credential_sha256", "wrong"), ("product", "spot"),
                             ("manifest_sha256", "f" * 64), ("sql_sha256", "f" * 64),
                             ("admin_role_oid", 102), ("runtime_role_oid", 0),
                             ("migration_role_oid", 2**32), ("database_name", "dbname=x"),
                             ("runtime_role", self.args.migration_role),
                             ("connection", "tls"), ("host", "a,b"),
                             ("confirm", "initial-demo-runtime-grants"), ("psql", "psql")):
            args = self.apply_args()
            setattr(args, field, value)
            with self.subTest(field=field), patch.object(grants.subprocess, "run") as run:
                with self.assertRaises(r.Refusal):
                    schema.perform(args, self.install)
                run.assert_not_called()

    def test_no_mutation_on_review_or_ambiguous_exit(self):
        args = copy.copy(self.args)
        args.confirm = "fresh-demo-schema-only"
        with self.assertRaises(r.Refusal):
            schema.perform(args, self.install)
        args = self.apply_args()
        with patch.object(grants.subprocess, "run", return_value=subprocess.CompletedProcess([], 1)) as run:
            with self.assertRaisesRegex(r.Refusal, "inspect original database"):
                schema.perform(args, self.install)
            run.assert_called_once()
        with patch.object(grants.subprocess, "run", side_effect=subprocess.TimeoutExpired([], 45)) as run:
            with self.assertRaises(r.Refusal):
                schema.perform(args, self.install)
            run.assert_called_once()

    def test_remote_requires_tls(self):
        args = self.apply_args()
        args.host = "postgres.example.test"
        with self.assertRaises(r.Refusal):
            schema.perform(args, self.install)
        args.connection = "tls"
        with patch.object(grants.subprocess, "run", return_value=subprocess.CompletedProcess([], 0)) as run:
            schema.perform(args, self.install, {"PGSSLMODE": "disable"})
        self.assertEqual(run.call_args.kwargs["env"]["PGSSLMODE"], "verify-full")

    def test_tampered_or_missing_sql_refuses(self):
        path = self.install / schema.SQL
        path.chmod(0o600)
        path.write_bytes(b"SELECT 1;")
        with self.assertRaises(r.Refusal):
            schema.perform(self.args, self.install)
        path.unlink()
        with self.assertRaises(r.Refusal):
            schema.perform(self.args, self.install)

    def test_packaged_cli_refuses_or_reports_only_bounded_receipt(self):
        self.psql.write_text("#!/bin/sh\ncat >/dev/null\necho private\necho private >&2\nexit 0\n")
        args = self.apply_args()
        argv = [sys.executable, "-B", str(self.install / Path(schema.__file__).name), args.action]
        for name, value in vars(args).items():
            if name != "action" and value is not None:
                argv.extend(("--" + name.replace("_", "-"), str(value)))
        result = subprocess.run(argv, capture_output=True, timeout=10)
        self.assertEqual(result.returncode, 0)
        self.assertEqual(result.stderr, b"")
        self.assertNotIn(b"private", result.stdout)
        self.assertTrue(json.loads(result.stdout)["schema_creation_reported"])
        self.psql.write_text("#!/bin/sh\nexit 1\n")
        result = subprocess.run(argv, capture_output=True, timeout=10)
        self.assertEqual(result.returncode, 1)
        self.assertEqual(result.stdout, b"")
        self.assertIn(b"inspect original database", result.stderr)


if __name__ == "__main__":
    unittest.main()
