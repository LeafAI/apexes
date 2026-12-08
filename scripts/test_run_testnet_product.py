"""Product dispatch integration using actual wrappers and a staged test binary.

No exchange, database, Docker or Rust build is performed.
"""
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

import run_testnet_futures_demo as select
import run_futures_demo_native as native
import stage_futures_demo_native as stage

ROOT = Path(__file__).resolve().parents[1]
PRODUCT = "binance-usdm-demo"
PREFIX = ["--product", PRODUCT]
PIN = "a" * 64
FIXTURE = {
    select.KEY: "fixture-demo-api-key",
    select.SECRET: "fixture-demo-api-secret",
    native.RELAY_TOKEN: "fixture-demo-relay-token",
    select.RUNTIME: "fixture-runtime-url",
    select.MIGRATION: "fixture-migration-url",
    "APEXES_FUTURES_DEMO_UNKNOWN": "fixture-unknown-demo",
    "APEXES_CRED_BINANCE_MAIN_TESTNET_API_KEY": "fixture-spot-testnet",
    "APEXES_CRED_BINANCE_MAIN_MAINNET_API_SECRET": "fixture-spot-mainnet",
    "APEXES_CRED_BINANCE_MAIN_API_SECRET": "fixture-legacy",
    "APEXES_BINANCE_CONFIG": "fixture-spot-config",
    "APEXES_NETWORK": "mainnet",
    "BINANCE_API_KEY": "fixture-generic-key",
    "DATABASE_URL": "fixture-generic-db",
    "API_KEY": "fixture-generic-api-key",
    "API_SECRET": "fixture-generic-api-secret",
    "KEY_PAIR": "fixture-generic-key-pair",
}
ROLE_CASES = [
    (("plan", "config.json"), set()),
    (("prepare-execute", "config.json"), set()),
    (("inspect-db", "runtime"), {select.RUNTIME}),
    (("inspect-db", "migration"), {select.MIGRATION}),
    (("provision", "config.json"), {select.MIGRATION}),
    (("inspect-recovery", "config.json"), {select.RUNTIME}),
    (("check-runtime", "config.json"), {select.RUNTIME}),
    (("observe", "config.json"), {select.RUNTIME, select.KEY, select.SECRET}),
    (("audit-recovery", "config.json"), {select.RUNTIME, select.KEY, select.SECRET}),
    (("execute", "config.json"), {select.RUNTIME, select.KEY, select.SECRET}),
    (("audit-recovery-income", "config.json"), {select.RUNTIME, select.KEY, select.SECRET}),
    (("audit-recovery-history", "config.json"), {select.RUNTIME, select.KEY, select.SECRET}),
    (("audit-recovery-flat", "config.json"), {select.RUNTIME, select.KEY, select.SECRET}),
    (("inspect-local-archive", "config.json"), {select.MIGRATION}),
    (("preserve-local-archive", "config.json"), {select.MIGRATION}),
    (("audit-archived-flat", "config.json"), {select.MIGRATION, select.KEY, select.SECRET}),
    (("finalize-archived-flat", "config.json"), {select.MIGRATION, select.KEY, select.SECRET}),
    (("inspect-finalized-archive", "config.json"), {select.MIGRATION}),
    (("reconcile-terminal", "config.json"), {select.RUNTIME, select.KEY, select.SECRET}),
]


class SelectionTests(unittest.TestCase):
    def test_source_selection_preserves_exact_arguments(self):
        args = ["execute", "a path with spaces.json", "--confirm-product", PRODUCT,
                "--confirm-plan-sha256", "selected", "--max-orders", "2"]
        for prefix in ([], ["--source"]):
            s = select.parse([*prefix, *args])
            self.assertIsNone(s.install)
            self.assertIsNone(s.pin)
            self.assertEqual(s.arguments, tuple(args))
            self.assertEqual(select.command(s, Path("/source/scripts")),
                             ["/bin/bash", "/source/scripts/run-futures-demo-operator.sh", *args])

    def test_native_selection_requires_independent_exact_pin(self):
        s = select.parse(["--native-install", "some directory", "--binary-sha256", PIN,
                          "plan", "path with spaces"])
        self.assertEqual(s.install, Path(os.path.abspath("some directory")))
        self.assertEqual(s.pin, PIN)
        self.assertEqual(s.arguments, ("plan", "path with spaces"))
        for wrong in ("", "A" * 64, "a" * 63, "z" * 64, "a" * 65):
            with self.subTest(pin=wrong), self.assertRaises(select.Refusal):
                select.parse(["--native-install", "install", "--binary-sha256",
                              wrong, "plan", "config"])

    def test_manifest_pin_is_native_prefix_only(self):
        s = select.parse(["--native-install", "install", "--binary-sha256", PIN,
                          "--manifest-sha256", "b" * 64, "plan", "config"])
        self.assertEqual(s.manifest_pin, "b" * 64)
        self.assertEqual(s.arguments, ("plan", "config"))
        for args in (
            ["--source", "plan", "config", "--manifest-sha256", PIN],
            ["--manifest-sha256", PIN, "plan", "config"],
            ["--native-install", "install", "--binary-sha256", PIN, "--manifest-sha256", "bad", "plan", "config"],
            ["--native-install", "install", "--binary-sha256", PIN, "plan", "config", "--manifest-sha256", PIN],
            ["--native-install", "install", "--binary-sha256", PIN, "--manifest-sha256", PIN],
        ):
            with self.subTest(args=args), self.assertRaises(select.Refusal):
                select.parse(args)

    def test_no_implicit_action_or_second_implementation_selection(self):
        cases = [
            [], ["--source"], ["execute"], ["plan", "config", "extra"],
            ["spot", "config"], ["mainnet", "config"], ["trade", "config"],
            ["--native-install", "install", "plan", "config"],
            ["--native-install", "install", "--binary-sha256", PIN],
            ["--native-install", "--source", "--binary-sha256", PIN, "plan", "config"],
            ["--source", "--native-install", "dir", "--binary-sha256", PIN, "plan", "config"],
            ["--binary-sha256", PIN, "plan", "config"],
            ["execute", "config", "--product", "binance-spot-testnet"],
            ["execute", "config", "--product=binance-spot-testnet"],
            ["execute", "config", "--source"], ["execute", "config", "--native-install=other"],
            ["execute", "config", "--binary-sha256", PIN],
            ["inspect-db", "spot"], ["inspect-db", "runtime", "extra"],
            ["plan", "--native-install"], ["prepare-execute", ""],
        ]
        for args in cases:
            with self.subTest(args=args), self.assertRaises(select.Refusal):
                select.parse(args)

    def test_action_scoped_environment(self):
        for arguments, expected in ROLE_CASES:
            with self.subTest(action=arguments):
                env = select.child_environment(arguments, {**FIXTURE, "PATH": "fixture", "HOME": "/home"})
                self.assertEqual(env, {
                    **{name: FIXTURE[name] for name in expected},
                    "PATH": "fixture", "HOME": "/home",
                })
        self.assertEqual(FIXTURE["APEXES_NETWORK"], "mainnet")


class ProductLauncherTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory(prefix="apexes-product-")
        self.addCleanup(tmp.cleanup)
        # macOS exposes TMPDIR through /var, while getcwd()/subprocess
        # return the canonical /private/var path. Keep fixture argv/cwd
        # expectations aligned with the paths actually executed.
        self.root = Path(tmp.name).resolve()
        self.scripts = self.root / "scripts"
        self.scripts.mkdir()
        self.bin = self.root / "bin"
        self.bin.mkdir()
        for name in ("run-testnet.sh", "run_testnet_futures_demo.py", "run-futures-demo-operator.sh",
                     "run_futures_demo_native.py"):
            shutil.copyfile(ROOT / "scripts" / name, self.scripts / name)
        self.caller = self.root / "caller directory"
        self.caller.mkdir()
        self.config = self.caller / "selected config.json"
        self.config.write_text("{}\n", encoding="utf-8")
        self.log = self.root / "invoked.json"
        self.status = self.root / "fixture-status"
        self.status.write_text("0")
        self.env = {
            **{k: v for k, v in os.environ.items() if k not in native.PG_DEFAULTS}, **FIXTURE,
            "PATH": str(self.bin) + ":" + os.path.dirname(sys.executable) + ":" + os.defpath,
        }
        self.fakescript = (
            "#!" + sys.executable + "\n"
            "import json, os, sys\n"
            "from pathlib import Path\n"
            "selected = [k for k in os.environ if k.startswith(('APEXES_FUTURES_DEMO_', 'APEXES_CRED_'))"
            " or k in " + repr(sorted(select.GENERIC)) + "]\n"
            "Path(" + repr(str(self.log)) + ").write_text(json.dumps("
            "dict(argv=sys.argv[1:], cwd=os.getcwd(), env={k: os.environ[k] for k in selected}, "
            "environment=dict(os.environ))))\n"
            "print('fixture stdout')\n"
            "print('fixture stderr', file=sys.stderr)\n"
            "sys.exit(int(Path(" + repr(str(self.status)) + ").read_text()))\n"
        )
        self.fake("cargo", self.fakescript)
        for name in ("psql", "docker", "nc"):
            self.fake(name, "#!/bin/sh\nprintf 'unexpected Spot child' >&2\nexit 99\n")
        self.original = self.root / "original native binary"
        self.original.write_text(self.fakescript, encoding="utf-8")
        self.original.chmod(0o700)
        self.digest = hashlib.sha256(self.original.read_bytes()).hexdigest()
        self.install = self.root / "private staged installation"
        self.confirm = ["--confirm-product", PRODUCT, "--confirm-owner-sha256", "owner",
                        "--confirm-runtime-db-sha256", "runtime", "--confirm-plan-sha256", "plan"]

    def fake(self, name, source):
        p = self.bin / name
        p.write_text(source, encoding="utf-8")
        p.chmod(0o700)

    def stage(self):
        stage.stage(self.original, self.digest, self.install, ROOT / "scripts")

    def run_launcher(self, *arguments, status=0, env=None):
        self.log.unlink(missing_ok=True)
        self.status.write_text(str(status))
        result = subprocess.run(
            ["/bin/bash", "-x", str(self.scripts / "run-testnet.sh"), *arguments],
            cwd=self.caller, capture_output=True, text=True, timeout=10,
            env={**self.env, **(env or {})}, check=False,
        )
        for secret in FIXTURE.values():
            if secret != "mainnet":
                self.assertNotIn(secret, result.stdout + result.stderr)
        self.assertNotIn("unexpected Spot child", result.stderr)
        record = json.loads(self.log.read_text()) if self.log.exists() else None
        return result, record

    def native_args(self, *arguments, pin=None):
        return [*PREFIX, "--native-install", str(self.install),
                "--binary-sha256", self.digest if pin is None else pin, *arguments]

    def assert_refused(self, *args, **kwargs):
        result, record = self.run_launcher(*args, **kwargs)
        self.assertNotEqual(result.returncode, 0)
        self.assertIsNone(record, "refusal unexpectedly reached selected executable")

    def assert_environment(self, record, allowed):
        self.assertEqual(record["env"], {name: FIXTURE[name] for name in allowed})

    def test_help_and_invalid_product_do_not_invoke_either_launcher(self):
        for args in (["--help"], [*PREFIX, "--help"], ["--product=" + PRODUCT, "--help"]):
            result, record = self.run_launcher(*args)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn(PRODUCT, result.stdout)
            self.assertIsNone(record)
        for args in (
            ["--product"], ["--product="], ["--product", "mainnet"],
            ["--product", "binance-usdm-mainnet", "execute", "config"],
            ["--product", "spot", "--check"], ["--check", *PREFIX],
            [*PREFIX], [*PREFIX, "--check"], [*PREFIX, "--strategy", "strategy.drift"],
            [*PREFIX, "execute", self.config.name], [*PREFIX, "plan", "missing.json"],
            [*PREFIX, "plan", self.config.name, "--product", PRODUCT],
            [*PREFIX, "plan", self.config.name, "--binary-sha256", PIN],
        ):
            with self.subTest(args=args):
                self.assert_refused(*args)

    def test_source_plan_relative_config_no_credentials_and_exact_status(self):
        for selector in (PREFIX, ["--product=" + PRODUCT], [*PREFIX, "--source"]):
            result, record = self.run_launcher(*selector, "plan", self.config.name, status=3)
            self.assertEqual(result.returncode, 3)
            self.assertEqual(result.stdout, "fixture stdout\n")
            self.assertIn("fixture stderr", result.stderr)
            self.assertEqual(record["argv"], [
                "run", "--locked", "-p", "apexes-engine", "--bin", "futures-demo-operator",
                "--", "plan", str(self.config),
            ])
            self.assertEqual(record["cwd"], str(self.root))
            self.assert_environment(record, set())

    def test_source_setup_and_execution_keep_only_action_specific_variables(self):
        for action, flags, allowed in [
            ("prepare-execute", self.confirm, set()),
            ("check-runtime", self.confirm, {select.RUNTIME}),
            ("inspect-recovery", self.confirm, {select.RUNTIME}),
            ("provision", [*self.confirm, "--confirm-migration-db-sha256", "migration"], {select.MIGRATION}),
            ("observe", self.confirm, {select.RUNTIME, select.KEY, select.SECRET}),
            ("audit-recovery", [*self.confirm, "--confirm-epoch", "1", "--confirm-session-id", "session"],
             {select.RUNTIME, select.KEY, select.SECRET}),
            ("execute", [*self.confirm, "--max-orders", "2"], {select.RUNTIME, select.KEY, select.SECRET}),
        ]:
            with self.subTest(action=action):
                result, record = self.run_launcher(*PREFIX, action, self.config.name, *flags)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(record["argv"][7:], [action, str(self.config), *flags])
                self.assert_environment(record, allowed)
        for role, allowed in (("runtime", {select.RUNTIME}), ("migration", {select.MIGRATION})):
            result, record = self.run_launcher(*PREFIX, "inspect-db", role)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(record["argv"][7:], ["inspect-db", role])
            self.assert_environment(record, allowed)

    def test_source_explicit_relay_execution_only_inherits_relay_token(self):
        flags = self.confirm + ["--duration-seconds", "10", "--drain-seconds", "5",
                                "--max-orders", "1", "--max-market-events", "10",
                                "--market-source", "loopback-relay", "--relay-port", "1234",
                                "--drain-policy", "observe-only"]
        for action, allowed in (
            ("execute", {select.RUNTIME, select.KEY, select.SECRET, native.RELAY_TOKEN}),
            ("prepare-execute", set()), ("check-runtime", {select.RUNTIME}),
        ):
            with self.subTest(action=action):
                result, record = self.run_launcher(*PREFIX, action, self.config.name, *flags)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(record["argv"][7:], [action, str(self.config), *flags])
                self.assert_environment(record, allowed)

    def test_source_reconciliation_requires_all_distinct_confirmations(self):
        extra = ["--confirm-epoch", "1", "--confirm-session-id", "session",
                 "--confirm-pending-order", "pending", "--confirm-inspection-sha256", PIN,
                 "--confirm-history-selection-sha256", PIN, "--confirm-history-not-before-ms", "8000",
                 "--confirm-journal-write", "reconcile-terminal-only"]
        flags = self.confirm + extra
        result, record = self.run_launcher(*PREFIX, "reconcile-terminal", self.config.name, *flags)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(record["argv"][7:], ["reconcile-terminal", str(self.config), *flags])
        self.assert_environment(record, {select.RUNTIME, select.KEY, select.SECRET})
        for i in range(0, len(flags), 2):
            self.assert_refused(*PREFIX, "reconcile-terminal", self.config.name,
                                *flags[:i], *flags[i+2:])
            self.assert_refused(*PREFIX, "reconcile-terminal", self.config.name,
                                *flags, *flags[i:i+2])
        self.assert_refused(*PREFIX, "audit-recovery-history", self.config.name, *flags)
        self.assert_refused(*PREFIX, "reconcile-terminal", self.config.name,
                            *flags, "--confirm-migration-db-sha256", PIN)
        self.assert_refused(*PREFIX, "reconcile-terminal", self.config.name,
                            *flags, "--resume", "true")

    def test_archive_routes_require_distinct_migration_and_write_confirmations(self):
        common = self.confirm + ["--confirm-migration-db-sha256", PIN,
                                 "--confirm-epoch", "1", "--confirm-session-id", "session"]
        retained = ["--confirm-archive-sha256", PIN, "--confirm-archive-bytes", "4096",
                    "--confirm-order-count", "2", "--confirm-fill-count", "2"]
        for action, extra, allowed in (
            ("inspect-local-archive", [], {select.MIGRATION}),
            ("inspect-finalized-archive", retained, {select.MIGRATION}),
            ("finalize-archived-flat", retained + ["--confirm-inspection-sha256", PIN,
                "--confirm-history-selection-sha256", PIN, "--confirm-history-not-before-ms", "9000",
                "--confirm-dedicated-account", "exclusive-demo-account",
                "--confirm-finalization-write", "finalize-original-flat-only"], {select.MIGRATION, select.KEY, select.SECRET}),
            ("preserve-local-archive", ["--confirm-archive-sha256", PIN,
                "--confirm-archive-write", "preserve-local-only"], {select.MIGRATION}),
            ("audit-archived-flat", ["--confirm-archive-sha256", PIN,
                "--confirm-inspection-sha256", PIN], {select.MIGRATION, select.KEY, select.SECRET}),
        ):
            flags = common + extra
            result, record = self.run_launcher(*PREFIX, action, self.config.name, *flags)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(record["argv"][7:], [action, str(self.config), *flags])
            self.assert_environment(record, allowed)
            for i in range(0, len(flags), 2):
                self.assert_refused(*PREFIX, action, self.config.name, *flags[:i], *flags[i+2:])
                self.assert_refused(*PREFIX, action, self.config.name, *flags, *flags[i:i+2])
            self.assert_refused(*PREFIX, action, self.config.name, *flags, "--resume", "true")
        self.assert_refused(*PREFIX, "audit-archived-flat", self.config.name, *common,
            "--confirm-archive-sha256", PIN, "--confirm-inspection-sha256", PIN,
            "--confirm-archive-write", "preserve-local-only")
        self.assert_refused(*PREFIX, "audit-recovery-flat", self.config.name, *common)

    def test_native_actual_staged_loader_keeps_exact_argv_and_no_build_fallback(self):
        self.stage()
        # A failed source fallback would be visible even if its status matched.
        for args, allowed in ROLE_CASES:
            if args[0] not in native.ACTIONS:
                continue  # the selected operator must actually implement the action
            with self.subTest(args=args):
                action_args = list(args)
                if args[1] == "config.json":
                    action_args[1] = self.config.name
                    if args[0] != "plan":
                        action_args.extend(self.confirm)
                result, record = self.run_launcher(*self.native_args(*action_args), status=3)
                self.assertEqual(result.returncode, 3, result.stderr)
                self.assertEqual(result.stdout, "fixture stdout\n")
                self.assertIn("fixture stderr", result.stderr)
                self.assertEqual(record["argv"], action_args)
                self.assertEqual(record["cwd"], str(self.caller))
                self.assert_environment(record, allowed)

    def test_pinned_product_dispatch_uses_trusted_launcher_and_exact_environment(self):
        # Stage a deliberately nonworking installed launcher from the
        # synthetic trusted fixture. The pinned route must not execute it.
        scripts = self.root / "stage-support"
        scripts.mkdir()
        for name in (stage.LAUNCHER, *stage.SUPPORT):
            shutil.copyfile(ROOT / "scripts" / name, scripts / name)
        (scripts / stage.LAUNCHER).write_text("raise SystemExit(99)\n")
        receipt = stage.stage(self.original, self.digest, self.install, scripts)
        args = self.native_args("--manifest-sha256", receipt["manifest_sha256"],
                                "inspect-db", "runtime")
        result, record = self.run_launcher(*args, status=3)
        self.assertEqual(result.returncode, 3, result.stderr)
        self.assertEqual(record["argv"], ["inspect-db", "runtime"])
        self.assert_environment(record, {select.RUNTIME})
        self.assertEqual(record["cwd"], str(self.caller))
        self.assert_refused(*self.native_args("--manifest-sha256", "f" * 64, "plan", self.config.name))
        loader = self.install / stage.LAUNCHER
        loader.chmod(0o600)
        loader.write_text("raise SystemExit(98)\n")
        loader.chmod(0o400)
        self.assert_refused(*args)

    def test_missing_wrong_or_incomplete_native_install_never_falls_back(self):
        self.assert_refused(*self.native_args("plan", self.config.name))
        self.stage()
        self.assert_refused(*self.native_args("plan", self.config.name, pin="0" * 64))
        self.assert_refused(*self.native_args("plan", self.config.name, pin="A" * 64))
        (self.install / "manifest.json").unlink()
        self.assert_refused(*self.native_args("plan", self.config.name))

    def test_native_directory_and_loader_must_be_private_regular_and_owner_controlled(self):
        self.stage()
        args = self.native_args("plan", self.config.name)
        self.install.chmod(0o755)
        self.assert_refused(*args)
        self.install.chmod(0o700)
        link = self.root / "alias"
        link.symlink_to(self.install, target_is_directory=True)
        self.assert_refused(*PREFIX, "--native-install", str(link), "--binary-sha256",
                            self.digest, "plan", self.config.name)
        loader = self.install / stage.LAUNCHER
        loader.chmod(0o600)
        self.assert_refused(*args)
        loader.chmod(0o400)
        loader.rename(self.install / "original.py")
        loader.symlink_to(self.install / "original.py")
        self.assert_refused(*args)

    def test_unknown_installed_action_has_no_fallback(self):
        self.stage()
        self.assert_refused(*self.native_args("mainnet", self.config.name))
        for action in select.ACTION_ENV.keys() - native.ACTIONS:
            with self.subTest(action=action):
                self.assert_refused(*self.native_args(action, self.config.name))


if __name__ == "__main__":
    unittest.main()
