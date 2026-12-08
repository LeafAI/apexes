"""Portable initial grant setup: exact receipt/pins and one explicit invocation."""
import copy
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import apply_futures_demo_native_grants as grants
import review_futures_demo_operator as r
import review_futures_demo_setup as setup
import stage_futures_demo_native as stage
from test_review_futures_demo_operator import encoded, plan_fixture


class GrantsTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.install = self.root / "install"
        self.binary = self.root / "binary"
        self.binary.write_bytes(b"synthetic nonexecuted binary")
        self.binary.chmod(0o700)
        staged = stage.stage(self.binary, r.sha(self.binary.read_bytes()), self.install,
                             Path(grants.__file__).resolve().parent)
        self.plan = plan_fixture()
        self.plan_path = self.root / "plan"
        self.plan_path.write_bytes(encoded(self.plan))
        self.receipt_path = self.root / "receipt"
        self.receipt = {"setup_report_version": setup.SETUP_VERSION, "action": "provision",
                        "identity": {**{k: self.plan[k] for k in setup.IDENTITY},
                                     "plan_sha256": r.sha(self.plan_path.read_bytes())},
                        "schema": self.plan["schema"], "owner_sha256": self.plan["owner_sha256"],
                        "provisioned": True, "runtime_grants_required": True,
                        **dict.fromkeys(setup.AUTHORITY, False)}
        self.receipt_path.write_bytes(encoded(self.receipt))
        self.args = grants.parser().parse_args([
            "review", "--manifest-sha256", staged["manifest_sha256"],
            "--sql-sha256", r.sha((self.install / grants.SQL).read_bytes()),
            "--plan", str(self.plan_path), "--plan-sha256", r.sha(self.plan_path.read_bytes()),
            "--provision", str(self.receipt_path), "--provision-sha256", r.sha(self.receipt_path.read_bytes()),
            "--provision-exit", "0", "--product", r.PRODUCT,
            "--owner-sha256", self.plan["owner_sha256"],
            "--runtime-database-sha256", self.plan["runtime_database_sha256"],
            "--migration-database-sha256", self.plan["migration_database_sha256"],
            "--database-name", "isolated_demo", "--database-oid", "1234",
            "--migration-role", "demo_migrate", "--runtime-role", "demo_run",
            "--admin-role", "demo_admin", "--host", "127.0.0.1", "--port", "55479",
            "--connection", "local",
        ])
        self.psql = self.root / "psql"
        self.psql.write_text("#!/bin/sh\nexit 0\n")
        self.psql.chmod(0o700)

    def apply_args(self):
        args = copy.copy(self.args)
        args.action = "apply"
        args.confirm = "initial-demo-runtime-grants"
        args.psql = str(self.psql)
        return args

    def change_receipt(self, **values):
        self.receipt.update(values)
        self.receipt_path.write_bytes(encoded(self.receipt))
        self.args.provision_sha256 = r.sha(self.receipt_path.read_bytes())

    def test_offline_review_never_starts_process(self):
        with patch.object(grants.subprocess, "run") as run:
            result = grants.perform(self.args, self.install)
        run.assert_not_called()
        self.assertTrue(result["selected_provision_locally_consistent"])
        self.assertTrue(result["runtime_preflight_required"])
        for field in ("administrator_process_succeeded", "physical_database_identity_verified",
                      "exchange_state_verified", "authenticated_demo_qualification_claimed",
                      "ownership_reserved", "strategy_execution_enabled", "automatic_restart_allowed"):
            self.assertIs(result[field], False)

    def test_exact_sql_bytes_and_selected_roles_passed_once_without_secrets(self):
        args = self.apply_args()
        env = {"PGPASSWORD": "synthetic-admin", "PGPASSFILE": "/private/pass",
               "PGHOST": "wrong", "PGUSER": "wrong", "PGPORT": "1",
               "PGDATABASE": "wrong", "PGOPTIONS": "-c search_path=evil",
               "PGSERVICE": "wrong", "PGSERVICEFILE": "/wrong",
               "PGSSLMODE": "allow", "LD_PRELOAD": "/wrong",
               "APEXES_FUTURES_DEMO_DATABASE_URL": "private-runtime",
               "APEXES_FUTURES_DEMO_API_SECRET": "private-exchange"}
        with patch.object(grants.subprocess, "run", return_value=subprocess.CompletedProcess([], 0)) as run:
            result = grants.perform(args, self.install, env)
        run.assert_called_once()
        cmd, = run.call_args.args
        kwargs = run.call_args.kwargs
        self.assertEqual(cmd[0], str(self.psql))
        self.assertEqual(cmd[-2:], ["-f", "-"])
        self.assertIn("-X", cmd)
        self.assertIn("--no-password", cmd)
        self.assertIn("ON_ERROR_STOP=1", cmd)
        for role in (args.admin_role, args.runtime_role, args.migration_role):
            self.assertTrue(any(role in value for value in cmd))
        self.assertIn("owner_sha256=" + args.owner_sha256, cmd)
        self.assertIn("migration_database_sha256=" + args.migration_database_sha256, cmd)
        self.assertIn("runtime_database_sha256=" + args.runtime_database_sha256, cmd)
        self.assertEqual(kwargs["input"], (self.install / grants.SQL).read_bytes())
        self.assertEqual(kwargs["stdout"], subprocess.DEVNULL)
        self.assertEqual(kwargs["stderr"], subprocess.DEVNULL)
        self.assertEqual(kwargs["timeout"], grants.TIMEOUT)
        self.assertEqual(kwargs["env"], {"PGPASSWORD": "synthetic-admin", "PGPASSFILE": "/private/pass",
                                         "PGSSLMODE": "disable", "PGCONNECT_TIMEOUT": "5",
                                         "PGGSSENCMODE": "disable", "LC_ALL": "C"})
        self.assertNotIn("synthetic-admin", repr(cmd))
        self.assertNotIn("private-runtime", json.dumps(result))
        self.assertTrue(result["administrator_process_succeeded"])
        self.assertFalse(result["ownership_reserved"])

    def test_all_independent_pins_required(self):
        for key in ("manifest_sha256", "sql_sha256", "plan_sha256", "provision_sha256",
                    "owner_sha256", "migration_database_sha256", "runtime_database_sha256"):
            args = self.apply_args()
            setattr(args, key, "f" * 64)
            with self.subTest(key=key), patch.object(grants.subprocess, "run") as run:
                with self.assertRaises(r.Refusal):
                    grants.perform(args, self.install)
                run.assert_not_called()

    def test_original_provision_failure_cannot_be_overridden(self):
        args = self.apply_args()
        args.provision_exit = 1
        with patch.object(grants.subprocess, "run") as run:
            with self.assertRaises(r.Refusal):
                grants.perform(args, self.install)
            run.assert_not_called()
        self.change_receipt(runtime_grants_required=False)
        with self.assertRaises(r.Refusal):
            grants.perform(self.args, self.install)

    def test_provision_identity_and_authority_mismatch_refuse(self):
        self.change_receipt(strategy_execution_enabled=True)
        with self.assertRaises(r.Refusal):
            grants.perform(self.args, self.install)
        self.receipt["strategy_execution_enabled"] = False
        self.receipt["identity"]["runtime_database_sha256"] = "a" * 64
        self.change_receipt()
        with self.assertRaises(r.Refusal):
            grants.perform(self.args, self.install)

    def test_explicit_admin_confirmation_and_trusted_absolute_executable(self):
        for field, value in (("confirm", None), ("confirm", "execute"), ("psql", None),
                             ("psql", "psql")):
            args = self.apply_args()
            setattr(args, field, value)
            with self.subTest(field=field, value=value), patch.object(grants.subprocess, "run") as run:
                with self.assertRaises(r.Refusal):
                    grants.perform(args, self.install)
                run.assert_not_called()
        args = copy.copy(self.args)
        args.confirm = "initial-demo-runtime-grants"
        with self.assertRaises(r.Refusal):
            grants.perform(args, self.install)

    def test_reject_conninfo_and_ambiguous_roles(self):
        for field, value in (("database_name", "postgresql://other"), ("database_name", "dbname=other"),
                             ("runtime_role", self.args.migration_role), ("admin_role", self.args.runtime_role),
                             ("database_oid", 0), ("database_oid", 2**32), ("port", 65536),
                             ("host", "localhost,other"), ("host", "host=other"),
                             ("host", "/tmp/../tmp"), ("connection", "tls")):
            args = self.apply_args()
            setattr(args, field, value)
            with self.subTest(field=field, value=value), patch.object(grants.subprocess, "run") as run:
                with self.assertRaises(r.Refusal):
                    grants.perform(args, self.install)
                run.assert_not_called()

    def test_remote_requires_verified_tls(self):
        args = self.apply_args()
        args.host = "db.example.test"
        with self.assertRaises(r.Refusal):
            grants.perform(args, self.install)
        args.connection = "tls"
        with patch.object(grants.subprocess, "run", return_value=subprocess.CompletedProcess([], 0)) as run:
            grants.perform(args, self.install, {"PGSSLMODE": "disable", "PGSSLROOTCERT": "/ca"})
        self.assertEqual(run.call_args.kwargs["env"]["PGSSLMODE"], "verify-full")
        self.assertEqual(run.call_args.kwargs["env"]["PGSSLROOTCERT"], "/ca")

    def test_replaced_sql_or_unsafe_member_refuses(self):
        sql = self.install / grants.SQL
        original = sql.read_bytes()
        sql.chmod(0o600)
        sql.write_bytes(original + b"\n-- modified")
        with self.assertRaises(r.Refusal):
            grants.perform(self.args, self.install)
        sql.unlink()
        target = self.root / "other.sql"
        target.write_bytes(original)
        target.chmod(0o400)
        sql.symlink_to(target)
        with self.assertRaises(r.Refusal):
            grants.perform(self.args, self.install)
        sql.unlink()
        os.link(target, sql)
        with self.assertRaises(r.Refusal):
            grants.perform(self.args, self.install)

    def test_ambiguous_exit_does_not_retry_or_report_success(self):
        args = self.apply_args()
        for value in (subprocess.CompletedProcess([], 3), subprocess.TimeoutExpired([], 45), OSError()):
            with self.subTest(value=type(value)):
                kwargs = {"side_effect": value} if isinstance(value, BaseException) else {"return_value": value}
                with patch.object(grants.subprocess, "run", **kwargs) as run:
                    with self.assertRaisesRegex(r.Refusal, "inspect original database"):
                        grants.perform(args, self.install)
                    run.assert_called_once()

    def test_real_cli_executes_explicit_fixture_without_leaking_output(self):
        self.psql.write_text("#!/bin/sh\ncat >/dev/null\nprintf 'private stdout'\nprintf 'private stderr' >&2\nexit 0\n")
        args = self.apply_args()
        argv = [sys.executable, "-B", str(self.install / Path(grants.__file__).name), args.action]
        for name, value in vars(args).items():
            if name != "action" and value is not None:
                argv.extend(("--" + name.replace("_", "-"), str(value)))
        result = subprocess.run(argv, capture_output=True, timeout=10, check=False)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertTrue(json.loads(result.stdout)["administrator_process_succeeded"])
        self.assertNotIn(b"private stdout", result.stdout)
        self.assertEqual(result.stderr, b"")
        self.psql.write_text("#!/bin/sh\nexit 3\n")
        result = subprocess.run(argv, capture_output=True, timeout=10, check=False)
        self.assertEqual(result.returncode, 1)
        self.assertEqual(result.stdout, b"")
        self.assertIn(b"inspect selected inputs and original database", result.stderr)


if __name__ == "__main__":
    unittest.main()
