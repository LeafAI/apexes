"""Read-only native setup qualification and portable evidence regressions."""
import argparse
import copy
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import prepare_futures_demo_workspace as w
import qualify_futures_demo_native_setup as check
import review_futures_demo_operator as r
import review_futures_demo_setup as setup
import test_prepare_futures_demo_workspace as fixtures


class SetupCheckTests(unittest.TestCase):
    def setUp(self):
        fixture = fixtures.WorkspaceTests("test_portable_workspace_exact_bytes_and_no_authority")
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        receipt = fixture.create()
        self.fixture = fixture
        self.plan_raw = (fixture.output / w.PLAN).read_bytes()
        self.plan = r.decode_artifact(self.plan_raw)
        self.args = argparse.Namespace(
            workspace=fixture.output, workspace_sha256=receipt["manifest_sha256"],
            binary_sha256=fixture.binary_pin, selection_sha256=fixture.selection_pin,
            source_sha256=fixture.source_pin, plan_sha256=r.sha(self.plan_raw),
            owner_sha256=self.plan["owner_sha256"],
            migration_database_sha256=self.plan["migration_database_sha256"],
            runtime_database_sha256=self.plan["runtime_database_sha256"],
            install=fixture.install, output=fixture.root / "setup evidence",
            confirm="read-only-initial-runtime-check")
        self.urls = {check.MIGRATION: "synthetic-migration-url",
                     check.RUNTIME: "synthetic-runtime-url"}
        self.calls = []
        self.changed = {}

    def receipt(self, role):
        if role != "check-runtime":
            return {"database_sha256": self.plan[role + "_database_sha256"],
                    "source": check.MIGRATION if role == "migration" else check.RUNTIME,
                    "independent_verification_required": True}
        result = fixtures.receipt_for(self.plan, self.plan_raw,
                                      self.fixture.value["execution"])
        del result["preparation_version"]
        del result["offline_preparation_only"]
        result.update(runtime_preflight_version=r.VERSION, observed_idle_epoch=0,
                      runtime_claim_prerequisites_observed=True,
                      read_only_database_inspection=True, ownership_reserved=False,
                      exchange_state_verified=False)
        return result

    def fake(self, install, args, root, role, urls, plan, files):
        self.assertEqual(install, args.install)
        self.assertEqual(root, args.output)
        self.assertEqual(urls, self.urls)
        self.assertEqual(plan, self.plan)
        self.assertEqual((root / w.PLAN).read_bytes(), self.plan_raw)
        self.calls.append(role)
        receipt = self.receipt(role)
        receipt.update(self.changed.get(role, {}))
        return w.encoded(receipt)

    def capture(self, args=None, env=None):
        with patch.object(check, "invoke", side_effect=self.fake):
            return check.capture(args or self.args, self.urls if env is None else env)

    def review(self, result, **changes):
        args = copy.copy(self.args)
        args.bundle = self.args.output
        args.manifest_sha256 = result["manifest_sha256"]
        for name, value in changes.items():
            setattr(args, name, value)
        with patch.object(check, "invoke") as invoke:
            value = check.verify(args)
        invoke.assert_not_called()
        return value

    def rewrite(self, name, raw):
        path = self.args.output / name
        path.chmod(0o600)
        path.write_bytes(raw)
        path.chmod(0o400)

    def test_complete_local_evidence_is_portable_and_non_authoritative(self):
        result = self.capture()
        self.assertEqual(self.calls, ["migration", "runtime", "check-runtime"])
        self.assertEqual(result, self.review(result))
        self.assertEqual(result["observed_idle_epoch_as_reported"], 0)
        self.assertTrue(result["local_runtime_preflight_consistent"])
        self.assertTrue(result["separately_authorized_demo_observation_required"])
        for field in check.AUTHORITY:
            self.assertIs(result[field], False, field)
        self.assertEqual(set(os.listdir(self.args.output)), check.OUTPUTS | {check.MANIFEST})
        self.assertEqual(self.args.output.stat().st_mode & 0o777, 0o700)
        for member in self.args.output.iterdir():
            self.assertEqual(member.stat().st_mode & 0o777, 0o400)
            self.assertNotIn(b"synthetic-runtime-url", member.read_bytes())
            self.assertNotIn(b"synthetic-migration-url", member.read_bytes())
        new = self.fixture.root / "moved evidence"
        self.args.output.rename(new)
        self.args.output = new
        self.assertEqual(result, self.review(result))

    def test_prechecks_refuse_wrong_confirmation_pins_or_missing_roles(self):
        for field in ("workspace_sha256", "selection_sha256", "source_sha256",
                      "plan_sha256", "owner_sha256", "migration_database_sha256",
                      "runtime_database_sha256", "binary_sha256", "confirm"):
            args = copy.copy(self.args)
            setattr(args, field, "d" * 64)
            with self.subTest(field=field), patch.object(check, "invoke") as invoke:
                with self.assertRaises(r.Refusal):
                    check.capture(args, self.urls)
                invoke.assert_not_called()
                self.assertFalse(args.output.exists())
        for urls in ({}, {check.RUNTIME: "one"}, {check.RUNTIME: "one", check.MIGRATION: "one"}):
            with self.assertRaises(r.Refusal):
                self.capture(env=urls)
            self.assertFalse(self.args.output.exists())

    def test_ambient_postgres_defaults_refused_before_output_or_native_process(self):
        for name in ("PGSSLMODE", "PGOPTIONS", "PGPASSWORD", "PGHOSTADDR"):
            with self.subTest(name=name), patch.object(check, "invoke") as invoke:
                with self.assertRaisesRegex(r.Refusal, "ambient PostgreSQL"):
                    check.capture(self.args, {**self.urls, name: "private-setting"})
                invoke.assert_not_called()
                self.assertFalse(self.args.output.exists())

    def test_selected_environment_preserves_only_explicit_tls_context_and_roles(self):
        tls = {"SSL_CERT_FILE": "/selected/ca", "SSL_CERT_DIR": "/selected/certs"}
        self.assertEqual(check.selected_env({**self.urls, **tls, "HTTP_PROXY": "never",
                                           "OTHER_APP_TOKEN": "never"}), {**self.urls, **tls})

    def test_migration_mismatch_stops_before_runtime(self):
        self.changed["migration"] = {"source": check.RUNTIME}
        with self.assertRaises(r.Refusal):
            self.capture()
        self.assertEqual(self.calls, ["migration"])
        self.assertFalse((self.args.output / check.MANIFEST).exists())

    def test_runtime_digest_mismatch_stops_before_preflight(self):
        self.changed["runtime"] = {"database_sha256": self.plan["migration_database_sha256"]}
        with self.assertRaises(r.Refusal):
            self.capture()
        self.assertEqual(self.calls, ["migration", "runtime"])
        self.assertFalse((self.args.output / check.MANIFEST).exists())

    def test_nonzero_epoch_refuses_completed_evidence(self):
        self.changed["check-runtime"] = {"observed_idle_epoch": 1}
        with self.assertRaises(r.Refusal):
            self.capture()
        self.assertEqual(self.calls, ["migration", "runtime", "check-runtime"])
        self.assertFalse((self.args.output / check.MANIFEST).exists())

    def test_preflight_cannot_claim_ownership(self):
        self.changed["check-runtime"] = {"ownership_reserved": True}
        with self.assertRaises(r.Refusal):
            self.capture()
        self.assertFalse((self.args.output / check.MANIFEST).exists())

    def test_verify_refuses_mutated_or_unselected_receipts(self):
        result = self.capture()
        original = (self.args.output / check.RECEIPTS["runtime"]).read_bytes()
        self.rewrite(check.RECEIPTS["runtime"], original + b" ")
        with self.assertRaises(r.Refusal):
            self.review(result)
        self.rewrite(check.RECEIPTS["runtime"], original)
        with self.assertRaises(r.Refusal):
            self.review(result, plan_sha256="e" * 64)
        (self.args.output / "unexpected").write_bytes(b"x")
        with self.assertRaises(r.Refusal):
            self.review(result)

    def test_refuse_existing_output_without_touching_contents(self):
        self.args.output.mkdir(mode=0o700)
        marker = self.args.output / "original"
        marker.write_bytes(b"retain")
        with self.assertRaises(FileExistsError):
            self.capture()
        self.assertEqual(marker.read_bytes(), b"retain")
        self.assertEqual(self.calls, [])

    def test_no_generic_or_exchange_environment_reaches_actual_invocation(self):
        files, plan = check.workspace_files(self.args.workspace, self.args)
        urls = {**self.urls, "SSL_CERT_FILE": "/selected/ca",
                "DATABASE_URL": "never", "APEXES_FUTURES_DEMO_API_SECRET": "never",
                "HTTP_PROXY": "never", "PYTHONPATH": "never"}
        for role in check.RECEIPTS:
            raw = w.encoded(self.receipt(role))
            def fake_process(argv, **kw):
                key = check.MIGRATION if role == "migration" else check.RUNTIME
                self.assertEqual(kw["env"], {"HOME": str(self.args.output), "PATH": "/nonexistent",
                                            "LC_ALL": "C", "RUST_BACKTRACE": "0", key: urls[key],
                                            "SSL_CERT_FILE": "/selected/ca"})
                self.assertEqual(argv[1:3], ["-I", "-B"])
                self.assertNotIn("execute", argv)
                self.assertNotIn("observe", argv)
                self.assertEqual(kw["timeout"], 30)
                if role == "check-runtime":
                    self.assertIn("check-runtime", argv)
                    self.assertIn(str(self.args.output / w.CONFIG), argv)
                    self.assertIn(self.args.plan_sha256, argv)
                else:
                    self.assertEqual(argv[-2:], ["inspect-db", role])
                kw["stdout"].write(raw)
                return subprocess.CompletedProcess(argv, 0)
            with self.subTest(role=role), patch.object(check.subprocess, "run", side_effect=fake_process):
                self.assertEqual(check.invoke(self.args.install, self.args, self.args.output,
                                              role, urls, plan, files), raw)

    def test_process_failure_and_timeout_are_not_retried(self):
        files, plan = check.workspace_files(self.args.workspace, self.args)
        for failure in (subprocess.CompletedProcess([], 1), subprocess.TimeoutExpired([], 30), OSError()):
            kw = {"side_effect": failure} if isinstance(failure, BaseException) else {"return_value": failure}
            with self.subTest(failure=type(failure)), patch.object(check.subprocess, "run", **kw) as run:
                with self.assertRaises(r.Refusal):
                    check.invoke(self.args.install, self.args, self.args.output, "migration",
                                 self.urls, plan, files)
                run.assert_called_once()

    def test_no_validated_receipt_when_process_returns_secret_stderr(self):
        files, plan = check.workspace_files(self.args.workspace, self.args)
        def noisy(argv, **kw):
            kw["stdout"].write(w.encoded(self.receipt("migration")))
            kw["stderr"].write(b"private connection")
            return subprocess.CompletedProcess(argv, 0)
        with patch.object(check.subprocess, "run", side_effect=noisy):
            with self.assertRaisesRegex(r.Refusal, "native read-only action refused"):
                check.invoke(self.args.install, self.args, self.args.output, "migration",
                             self.urls, plan, files)


if __name__ == "__main__":
    unittest.main()
