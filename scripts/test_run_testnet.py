"""Launcher integration tests with fake commands, never exchange or Docker."""
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
KEY, SECRET = "A"*64, "B"*64


class LauncherTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.bin = self.root / "bin"
        self.bin.mkdir()
        self.scripts = self.root / "scripts"
        self.scripts.mkdir()
        self.deploy = self.root / "deploy"
        self.deploy.mkdir()
        (self.deploy / "strategy.example.drift").write_text("fixture")
        self.launcher = self.scripts / "run-testnet.sh"
        for name in ("run-testnet.sh", "spot_testnet_preflight.py", "production_release_gate.py"):
            shutil.copyfile(ROOT / "scripts" / name, self.scripts / name)
        self.config = self.root / "binance.yaml"
        self.config.write_text(f"testnet:\n  hmac-sha256:\n    api-key: {KEY}\n    secret-key: {SECRET}\n")
        self.config.chmod(0o600)
        self.log = self.root / "calls"
        self.state = self.root / "ready"
        self.env = dict(os.environ, PATH=str(self.bin)+":"+os.defpath,
                        APEXES_BINANCE_CONFIG=str(self.config),
                        FIXTURE_ROOT=str(self.root), FIXTURE_PYTHON=sys.executable)
        self.fake("python3", """#!/bin/bash
set -eu
case "${2:-}" in
credentials) exec "$FIXTURE_PYTHON" "$@" ;;
clock) echo clock >> "$FIXTURE_ROOT/calls"; [ "${CLOCK_FAIL:-0}" = 0 ] || exit 1; echo 0 ;;
database-ready) echo ready >> "$FIXTURE_ROOT/calls"; [ -f "$FIXTURE_ROOT/ready" ] ;;
database-exists) echo inventory >> "$FIXTURE_ROOT/calls"; echo no ;;
database-create) echo create >> "$FIXTURE_ROOT/calls"; touch "$FIXTURE_ROOT/ready" ;;
*) exec "$FIXTURE_PYTHON" "$@" ;;
esac
""")
        self.fake("psql", "#!/bin/bash\nexit 99\n")
        self.fake("nc", """#!/bin/bash
echo listener >> "$FIXTURE_ROOT/calls"
exit 0
""")
        self.fake("docker", """#!/bin/bash
echo "docker $1" >> "$FIXTURE_ROOT/calls"
[ "$1" = ps ] && echo apexes-postgres
""")
        self.fake("cargo", """#!/bin/bash
set -eu
[[ -z "${API_KEY+x}${API_SECRET+x}${KEY_PAIR+x}${APEXES_CRED_BINANCE_MAIN_TESTNET_API_KEY+x}${APEXES_CRED_BINANCE_MAIN_TESTNET_API_SECRET+x}" ]] || exit 98
echo build >> "$FIXTURE_ROOT/calls"
[[ "$*" == *--locked* ]] || exit 1
[ "${BUILD_FAIL:-0}" = 0 ] || exit 1
mkdir -p target/release
for name in apexes-engine apexes-market-data-gateway; do
  printf '#!/bin/bash\nexit 99\n' > "target/release/$name"
  chmod +x "target/release/$name"
done
cat > target/release/apexes-operator <<'OPERATOR'
#!/bin/bash
set -eu
[[ "$APEXES_CRED_BINANCE_MAIN_TESTNET_API_KEY" == $(printf 'A%.0s' {1..64}) ]]
[[ "$APEXES_CRED_BINANCE_MAIN_TESTNET_API_SECRET" == $(printf 'B%.0s' {1..64}) ]]
echo operator >> "$FIXTURE_ROOT/calls"
OPERATOR
chmod +x target/release/apexes-operator
""")

    def fake(self, name, source):
        path = self.bin / name
        path.write_text(source)
        path.chmod(0o700)

    def run_launcher(self, *args, **env):
        result = subprocess.run(["bash", "-x", str(self.launcher), *args], cwd=self.root,
                                env=dict(self.env, **env), capture_output=True, text=True, timeout=10)
        self.assertNotIn(KEY, result.stdout+result.stderr)
        self.assertNotIn(SECRET, result.stdout+result.stderr)
        return result, self.log.read_text().splitlines() if self.log.exists() else []

    def test_check_ready_never_provisions_or_launches(self):
        self.state.touch()
        result, calls = self.run_launcher("--check")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(calls, ["clock", "ready", "build"])
        self.assertIn("no service, database or app started", result.stdout)

    def test_explicit_spot_product_keeps_legacy_check_behavior(self):
        self.state.touch()
        for product in (("--product", "binance-spot-testnet"), ("--product=binance-spot-testnet",)):
            with self.subTest(product=product):
                self.log.unlink(missing_ok=True)
                result, calls = self.run_launcher(*product, "--check")
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(calls, ["clock", "ready", "build"])

    def test_demo_credentials_never_reach_spot_children(self):
        self.state.touch()
        original = (self.bin / "cargo").read_text()
        original = original.replace("set -eu", "set -eu\n[[ -z $(compgen -e | grep '^APEXES_FUTURES_DEMO_' || true) ]] || exit 97", 1)
        self.fake("cargo", original)
        result, calls = self.run_launcher("--product", "binance-spot-testnet",
            APEXES_FUTURES_DEMO_API_KEY="demo-key", APEXES_FUTURES_DEMO_API_SECRET="demo-secret",
            APEXES_FUTURES_DEMO_DATABASE_URL="demo-db", APEXES_FUTURES_DEMO_MIGRATION_DATABASE_URL="demo-migration")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(calls, ["clock", "ready", "build", "operator"])

    def test_inherited_exported_credentials_not_passed_to_build(self):
        self.state.touch()
        result, calls = self.run_launcher(API_KEY="old", API_SECRET="old", KEY_PAIR="old",
                                          APEXES_CRED_BINANCE_MAIN_TESTNET_API_KEY="old",
                                          APEXES_CRED_BINANCE_MAIN_TESTNET_API_SECRET="old")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(calls, ["clock", "ready", "build", "operator"])

    def test_check_not_ready_never_starts_or_creates(self):
        result, calls = self.run_launcher("--check")
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(calls, ["clock", "ready"])
        self.assertFalse(self.state.exists())

    def test_normal_launch_can_provision_missing_managed_database(self):
        result, calls = self.run_launcher()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(calls, ["clock", "ready", "listener", "inventory", "docker ps",
                                 "create", "ready", "build", "operator"])

    def test_clock_refusal_precedes_any_service_operation(self):
        result, calls = self.run_launcher(CLOCK_FAIL="1")
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(calls, ["clock"])

    def test_unsafe_credentials_precede_network_and_database(self):
        self.config.chmod(0o644)
        result, calls = self.run_launcher()
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(calls, [])

    def test_build_failure_never_launches_stale_binary(self):
        self.state.touch()
        result, calls = self.run_launcher(BUILD_FAIL="1")
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(calls, ["clock", "ready", "build"])


if __name__ == "__main__":
    unittest.main()
