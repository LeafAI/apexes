"""Action-scoped native process environment, with real staged subprocesses."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

import run_futures_demo_native as native
import run_testnet_futures_demo as selector
import stage_futures_demo_native as stage

ROOT = Path(__file__).resolve().parent
# Independent expected action families; do not generate the expectations
# from the implementation's policy.
OFFLINE = ("plan", "prepare-execute")
MIGRATION = ("provision", "inspect-local-archive", "preserve-local-archive",
             "inspect-finalized-archive")
RUNTIME = ("check-runtime", "inspect-recovery")
VENUE_RUNTIME = ("observe", "execute", "audit-recovery", "audit-recovery-income",
                 "audit-recovery-history", "audit-recovery-flat", "reconcile-terminal")
VENUE_MIGRATION = ("audit-archived-flat", "finalize-archived-flat")
CASES = [
    *[((action, "selected.json"), set()) for action in OFFLINE],
    *[((action, "selected.json"), {native.MIGRATION}) for action in MIGRATION],
    *[((action, "selected.json"), {native.RUNTIME}) for action in RUNTIME],
    *[((action, "selected.json"), {native.RUNTIME, native.KEY, native.SECRET})
      for action in VENUE_RUNTIME],
    *[((action, "selected.json"), {native.MIGRATION, native.KEY, native.SECRET})
      for action in VENUE_MIGRATION],
    (("inspect-db", "migration"), {native.MIGRATION}),
    (("inspect-db", "runtime"), {native.RUNTIME}),
    (("execute", "selected.json", "--market-source", "loopback-relay", "--relay-port", "1234"),
     {native.RUNTIME, native.KEY, native.SECRET, native.RELAY_TOKEN}),
    (("execute", "selected.json", "--relay-port=65535", "--market-source=loopback-relay"),
     {native.RUNTIME, native.KEY, native.SECRET, native.RELAY_TOKEN}),
    (("execute", "selected.json", "--market-source", "direct"),
     {native.RUNTIME, native.KEY, native.SECRET}),
    (("prepare-execute", "selected.json", "--market-source", "loopback-relay", "--relay-port", "1234"), set()),
    (("check-runtime", "selected.json", "--market-source", "loopback-relay", "--relay-port", "1234"), {native.RUNTIME}),
]
CREDENTIALS = {name: "synthetic-" + name for name in
               (native.KEY, native.SECRET, native.RUNTIME, native.MIGRATION, native.RELAY_TOKEN)}
EXTRANEOUS = {name: "synthetic-" + name for name in (
    "DATABASE_URL", "API_KEY", "API_SECRET", "KEY_PAIR", "BINANCE_API_KEY",
    "BINANCE_API_SECRET", "APEXES_BINANCE_CONFIG", "APEXES_NETWORK",
    "APEXES_CRED_BINANCE_MAIN_TESTNET_API_KEY", "APEXES_FUTURES_DEMO_UNKNOWN",
    "APEXES_TESTNET_API_KEY", "APEXES_GATEWAY_TOKEN", "OTHER_APP_TOKEN",
    "AWS_SECRET_ACCESS_KEY", "GITHUB_TOKEN", "SSH_AUTH_SOCK", "CARGO_HOME",
    "RUSTFLAGS", "PYTHONSTARTUP", "PYTHONPATH", "LD_LIBRARY_PATH",
    "DYLD_INSERT_LIBRARIES", "BASH_ENV", "RUST_LOG", "__CF_USER_TEXT_ENCODING")}
CONTEXT = {"HOME": "/synthetic/home", "PATH": "/synthetic/path",
           "LANG": "C", "TZ": "UTC", "TMPDIR": "/synthetic/temp"}
TLS = {"SSL_CERT_FILE": "/synthetic/ca", "SSL_CERT_DIR": "/synthetic/certs"}
PROXY = {"HTTPS_PROXY": "http://synthetic.invalid:8080", "NO_PROXY": "localhost",
         "http_proxy": "http://synthetic.invalid:8080", "all_proxy": "http://synthetic.invalid:8080"}


class PolicyTests(unittest.TestCase):
    def test_explicit_action_table_covers_all_native_actions(self):
        self.assertEqual({args[0] for args, _ in CASES}, native.ACTIONS)
        self.assertEqual(selector.ACTION_ENV, native.ACTION_ENV)
        self.assertEqual(selector.GENERIC, native.GENERIC)
        for args, allowed in CASES:
            with self.subTest(args=args):
                self.assertEqual(native.action_permissions(args), allowed)

    def test_exact_allowlist_for_all_actions(self):
        incoming = {**CONTEXT, **TLS, **PROXY, **CREDENTIALS, **EXTRANEOUS,
                    "RUST_BACKTRACE": "full"}
        for args, allowed in CASES:
            with self.subTest(args=args):
                expected = {**CONTEXT, "RUST_BACKTRACE": "0",
                            **{k: CREDENTIALS[k] for k in allowed}}
                if allowed:
                    expected.update(TLS)
                if native.KEY in allowed:
                    expected.update(PROXY)
                self.assertEqual(native.native_environment(args, incoming), expected)
        self.assertEqual(incoming["RUST_BACKTRACE"], "full")
        self.assertEqual(incoming[native.SECRET], CREDENTIALS[native.SECRET])

    def test_ambient_postgres_defaults_refuse_database_actions_not_offline(self):
        # Include settings that SQLx applies before parsing its URL,
        # including TLS mode; silently stripping those could downgrade TLS.
        for name in sorted(native.PG_DEFAULTS):
            env = {**CREDENTIALS, name: "synthetic-ambient"}
            for args, allowed in CASES:
                with self.subTest(name=name, args=args):
                    if allowed:
                        with self.assertRaisesRegex(native.Refusal, "ambient PostgreSQL"):
                            native.native_environment(args, env)
                    else:
                        self.assertEqual(native.native_environment(args, env),
                                         {"RUST_BACKTRACE": "0"})

    def test_empty_ambient_postgres_variable_is_not_silently_accepted(self):
        for name in ("PGOPTIONS", "PGSSLMODE", "PGPASSWORD"):
            with self.assertRaises(native.Refusal):
                native.native_environment(("inspect-db", "runtime"), {name: ""})

    def test_role_selection_must_be_exact_before_credential_inheritance(self):
        for args in ((), ("trade", "config"), ("inspect-db",),
                     ("inspect-db", "both"), ("inspect-db", "runtime", "extra"),
                     ("inspect-db", "--runtime")):
            with self.subTest(args=args), self.assertRaises(native.Refusal):
                native.native_environment(args, CREDENTIALS)

    def test_missing_selected_values_never_fall_back_or_synthesize(self):
        for args, _ in CASES:
            env = native.native_environment(args, {**EXTRANEOUS, "HOME": "/home"})
            self.assertEqual(env, {"HOME": "/home", "RUST_BACKTRACE": "0"})

    def test_ambiguous_or_nonrelay_selections_never_forward_relay_token(self):
        for flags in (
            (), ("--market-source", "direct"), ("--market-source", "loopback-relay"),
            ("--relay-port", "1234"), ("--market-source", "direct", "--relay-port", "1234"),
            ("--market-source", "loopback-relay", "--relay-port", "0"),
            ("--market-source", "loopback-relay", "--relay-port", "65536"),
            ("--market-source", "loopback-relay", "--relay-port", "１２３４"),
            ("--market-source", "loopback-relay", "--relay-port", "-1"),
            ("--market-source", "loopback-relay", "--relay-port", "999999999999"),
            ("--market-source", "direct", "--market-source=loopback-relay", "--relay-port", "1234"),
            ("--market-source", "loopback-relay", "--relay-port=1234", "--relay-port", "1234"),
            ("--market-source", "loopback-relay", "--relay-port=1234", "--"),
            ("--confirm-product", "--market-source", "loopback-relay", "--relay-port", "1234"),
            ("--market-source", "loopback-relay", "--relay-port", "--confirm-product"),
            ("--other=--market-source", "loopback-relay", "--relay-port", "1234"),
            ("--market-source", "loopback-relay", "--relay-port", "1234", "extra"),
        ):
            args = ("execute", "selected.json", *flags)
            with self.subTest(args=args):
                self.assertNotIn(native.RELAY_TOKEN, native.native_environment(args, CREDENTIALS))
                self.assertNotIn(native.RELAY_TOKEN, selector.child_environment(args, CREDENTIALS))

    def test_explicit_relay_selection_is_order_independent_and_source_scoped(self):
        for flags in (
            ("--market-source", "loopback-relay", "--relay-port", "1"),
            ("--relay-port=65535", "--market-source=loopback-relay"),
            ("--confirm-product", "binance-usdm-demo", "--relay-port", "0001234",
             "--market-source", "loopback-relay", "--max-orders=1"),
        ):
            for action in ("execute", "prepare-execute", "check-runtime", "observe"):
                args = (action, "selected.json", *flags)
                with self.subTest(args=args):
                    for filter_env in (native.native_environment, selector.child_environment):
                        selected = filter_env(args, CREDENTIALS)
                        self.assertEqual(native.RELAY_TOKEN in selected, action == "execute")
                        if action == "execute":
                            self.assertEqual(selected[native.RELAY_TOKEN], CREDENTIALS[native.RELAY_TOKEN])

    def test_source_selector_retains_legacy_build_context(self):
        env = {**CREDENTIALS, "CARGO_HOME": "/selected/cargo", "RUSTFLAGS": "-C opt-level=2"}
        self.assertEqual(selector.child_environment(("plan", "config"), env),
                         {"CARGO_HOME": "/selected/cargo", "RUSTFLAGS": "-C opt-level=2"})


class ProcessTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory(prefix="native-environment-")
        self.addCleanup(temp.cleanup)
        # Darwin exposes temporary directories via /var -> /private/var.
        # Compare the actual physical cwd, not a spelling of its alias.
        self.root = Path(temp.name).resolve(strict=True)
        self.record = self.root / "executed.json"
        self.install = self.root / "private stage"
        self.binary = self.root / "native fixture"
        # Observe the actual child's environment in a synthetic fixture,
        # not the launcher's filtered mapping. The recording path is
        # compiled into the fixture, never forwarded in an environment key.
        self.binary.write_text(
            "#!" + sys.executable + "\n"
            "import json, os, sys\n"
            "from pathlib import Path\n"
            "Path(" + repr(str(self.record)) + ").write_text(json.dumps({"
            "'env':dict(os.environ),'argv':sys.argv[1:],'cwd':os.getcwd()}))\n"
            "print('fixture output')\n"
            "print('fixture stderr', file=sys.stderr)\n"
            "sys.exit(3)\n", encoding="utf-8")
        self.binary.chmod(0o700)
        self.pin = hashlib.sha256(self.binary.read_bytes()).hexdigest()
        staged = stage.stage(self.binary, self.pin, self.install, ROOT)
        self.manifest = staged["manifest_sha256"]
        # Do not set loader injection or interpreter hooks on the launcher
        # process itself. Their removal from the native child is covered
        # above; injecting them into the launcher is not a safe fixture.
        self.incoming = {
            "HOME": str(self.root), "PATH": os.path.dirname(sys.executable) + os.pathsep + os.defpath,
            "LC_ALL": "C", "TZ": "UTC", **TLS, **PROXY, **CREDENTIALS,
            **{k: v for k, v in EXTRANEOUS.items() if not k.startswith(("LD_", "DYLD_", "PYTHON", "BASH_", "__CF_"))},
            "RUST_BACKTRACE": "full",
        }

        self.darwin_python_context = {}
        if sys.platform == "darwin":
            baseline = subprocess.run(
                [sys.executable, "-I", "-B", "-c",
                 "import os,json; print(json.dumps(os.environ.get('__CF_USER_TEXT_ENCODING')))"],
                env={k: self.incoming[k] for k in ("HOME", "PATH", "LC_ALL", "TZ")},
                cwd=self.root, capture_output=True, text=True, timeout=10, check=True)
            value = json.loads(baseline.stdout)
            if value is not None:
                self.assertRegex(value, r"^0x[0-9a-fA-F]+:0x[0-9a-fA-F]+:0x[0-9a-fA-F]+$")
                self.darwin_python_context["__CF_USER_TEXT_ENCODING"] = value

    def run_route(self, route, args, extra=None):
        self.record.unlink(missing_ok=True)
        if route == "installed":
            prefix = [sys.executable, "-I", "-B", str(self.install / stage.LAUNCHER),
                      "--binary-sha256", self.pin]
        elif route == "trusted":
            prefix = [sys.executable, "-I", "-B", str(ROOT / stage.LAUNCHER),
                      "--launch-install", str(self.install), "--binary-sha256", self.pin,
                      "--manifest-sha256", self.manifest]
        else:
            prefix = [sys.executable, "-I", "-B", str(ROOT / "run_testnet_futures_demo.py"),
                      "--native-install", str(self.install), "--binary-sha256", self.pin]
            if route == "product-pinned":
                prefix += ["--manifest-sha256", self.manifest]
        process = subprocess.run([*prefix, *args], env={**self.incoming, **(extra or {})},
                                 cwd=self.root, capture_output=True, text=True, timeout=10, check=False)
        for value in (*CREDENTIALS.values(), *EXTRANEOUS.values()):
            self.assertNotIn(value, process.stdout + process.stderr)
        result = json.loads(self.record.read_text()) if self.record.exists() else None
        return process, result

    def assert_selected(self, process, record, args, allowed):
        self.assertEqual(process.returncode, 3, process.stderr)
        self.assertEqual(process.stdout, "fixture output\n")
        self.assertEqual(process.stderr, "fixture stderr\n")
        self.assertEqual(record["argv"], list(args))
        self.assertEqual(record["cwd"], str(self.root))
        expected = {k: self.incoming[k] for k in ("HOME", "PATH", "LC_ALL", "TZ")}
        expected["RUST_BACKTRACE"] = "0"
        expected.update({k: CREDENTIALS[k] for k in allowed})
        if allowed:
            expected.update(TLS)
        if native.KEY in allowed:
            expected.update(PROXY)
        # CPython on Darwin adds a CoreFoundation encoding setting during
        # interpreter initialization, even with a clean exec environment.
        # Compare that single platform-generated value to a fresh independent
        # interpreter baseline, never to an arbitrary inherited caller value.
        if sys.platform == "darwin":
            generated = self.darwin_python_context
            expected.update(generated)
        self.assertEqual(record["env"], expected)

    def test_actual_installed_child_all_actions_and_roles(self):
        for args, allowed in CASES:
            with self.subTest(args=args):
                self.assert_selected(*self.run_route("installed", args), args, allowed)

    def test_trusted_and_product_native_routes_have_same_environment(self):
        for route in ("trusted", "product", "product-pinned"):
            for args, allowed in CASES:
                with self.subTest(route=route, args=args):
                    self.assert_selected(*self.run_route(route, args), args, allowed)

    def test_postgres_ambient_refusal_never_reaches_any_native_child(self):
        for route in ("installed", "trusted", "product", "product-pinned"):
            for name in ("PGSSLMODE", "PGOPTIONS", "PGPASSWORD", "PGHOSTADDR"):
                with self.subTest(route=route, name=name):
                    process, record = self.run_route(route, ("inspect-db", "runtime"),
                                                     {name: "private ambient setting"})
                    self.assertNotEqual(process.returncode, 0)
                    self.assertEqual(process.stdout, "")
                    self.assertNotIn("private ambient setting", process.stderr)
                    self.assertIsNone(record)
            self.assert_selected(*self.run_route(route, ("plan", "selected.json"),
                                                 {"PGSSLMODE": "verify-full"}),
                                 ("plan", "selected.json"), set())

    def test_offline_verification_never_launches_child_even_with_credentials(self):
        process = subprocess.run([sys.executable, "-I", "-B", str(ROOT / stage.LAUNCHER),
                                  "--verify-install", str(self.install), "--binary-sha256", self.pin,
                                  "--manifest-sha256", self.manifest],
                                 env=self.incoming, capture_output=True, text=True, timeout=10)
        self.assertEqual(process.returncode, 0, process.stderr)
        self.assertFalse(self.record.exists())
        self.assertTrue(json.loads(process.stdout)["local_installation_consistent"])
        self.assertNotIn(CREDENTIALS[native.SECRET], process.stdout + process.stderr)


if __name__ == "__main__":
    unittest.main()
