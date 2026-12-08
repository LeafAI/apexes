"""Separate pinned native relay package and launch, with no real network."""
import hashlib
import json
import os
from pathlib import Path
import struct
import subprocess
import sys
import tempfile
import unittest

import package_futures_demo_macos as artifact
import run_futures_demo_native as native
import run_futures_demo_relay as relay
import stage_futures_demo_native as stage

ROOT = Path(__file__).resolve().parent
PROFILE = native.RELAY_PROFILE
TOKEN = "SyntheticRelayTokenNeverReal0123456789"


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


class RelayPackageTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory(prefix="apexes-relay-package-")
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve(strict=True)
        self.binary = self.root / "relay fixture"
        self.record = self.root / "selected.json"
        self.binary.write_text(
            "#!" + sys.executable + "\n"
            "import json,os,sys\nfrom pathlib import Path\n"
            "Path(" + repr(str(self.record)) + ").write_text(json.dumps({"
            "'env':dict(os.environ),'argv':sys.argv[1:],'cwd':os.getcwd()}))\n"
            "print('relay fixture')\nsys.exit(7)\n")
        self.binary.chmod(0o700)
        self.pin = sha(self.binary.read_bytes())
        self.install = self.root / "relay install"
        self.env = {"HOME": str(self.root), "PATH": os.defpath, "LC_ALL": "C",
                    native.RELAY_TOKEN: TOKEN,
                    native.KEY: "synthetic-exchange-key", native.SECRET: "synthetic-exchange-secret",
                    native.RUNTIME: "synthetic-runtime", native.MIGRATION: "synthetic-migration",
                    "DATABASE_URL": "synthetic-db", "APEXES_NETWORK": "mainnet",
                    "GITHUB_TOKEN": "synthetic-other", "PGPASSWORD": "synthetic-pg",
                    "SSL_CERT_FILE": "/selected/ca", "HTTPS_PROXY": "http://example.invalid:80",
                    "RUST_BACKTRACE": "full"}

    def stage(self):
        receipt = stage.stage(self.binary, self.pin, self.install, ROOT, profile=PROFILE)
        self.manifest = receipt["manifest_sha256"]
        return receipt

    def run_relay(self, action, *args, trusted=True, env=None, pin=None, manifest=None):
        self.record.unlink(missing_ok=True)
        script = (ROOT if trusted else self.install) / "run_futures_demo_relay.py"
        cmd = [sys.executable, "-I", "-B", str(script), action,
               "--binary-sha256", pin or self.pin,
               "--manifest-sha256", manifest or self.manifest]
        if trusted:
            cmd += ["--install", str(self.install)]
        return subprocess.run(cmd + list(args), cwd=self.root, env=self.env if env is None else env,
                              capture_output=True, text=True, timeout=10, check=False)

    def assert_refused(self, process):
        self.assertNotEqual(process.returncode, 0)
        self.assertEqual(process.stdout, "")
        self.assertFalse(self.record.exists())
        for value in (TOKEN, "synthetic-exchange-secret", "synthetic-runtime"):
            self.assertNotIn(value, process.stderr)

    def test_separate_staged_identity_and_portable_offline_verification(self):
        receipt = self.stage()
        self.assertEqual(receipt["package_version"], PROFILE.version)
        self.assertEqual(set(os.listdir(self.install)), PROFILE.support | {PROFILE.binary, "manifest.json"})
        for trusted in (True, False):
            p = self.run_relay("verify", trusted=trusted, env={})
            self.assertEqual(p.returncode, 0, p.stderr)
            report = json.loads(p.stdout)
            self.assertEqual(report["package_version"], PROFILE.version)
            self.assertEqual(report["manifest_sha256"], self.manifest)
            self.assertTrue(report["independent_manifest_pin_matched"])
            self.assertFalse(report["native_execution_authorized"])
            self.assertFalse(report["authenticated_demo_qualification_claimed"])
            self.assertFalse(self.record.exists())
        with self.assertRaises((native.Refusal, OSError)):
            native.verify_installation(self.install, self.pin, self.manifest)

    def test_actual_child_environment_and_canonical_scope(self):
        self.stage()
        for trusted in (True, False):
            p = self.run_relay("launch", "--port", "9750", "--instruments", "ETHUSDT,BTCUSDT",
                               trusted=trusted)
            self.assertEqual(p.returncode, 7, p.stderr)
            self.assertEqual(p.stdout, "relay fixture\n")
            record = json.loads(self.record.read_bytes())
            self.assertEqual(record["argv"], ["--port", "9750", "--instruments", "BTCUSDT,ETHUSDT"])
            self.assertEqual(record["cwd"], str(self.root))
            expected = {k: self.env[k] for k in ("HOME", "PATH", "LC_ALL", native.RELAY_TOKEN,
                                                "SSL_CERT_FILE", "HTTPS_PROXY")}
            expected["RUST_BACKTRACE"] = "0"
            # CPython on Darwin may synthesize its own encoding context.
            # Match an independent clean interpreter's value, not a caller's.
            if sys.platform == "darwin":
                baseline = subprocess.check_output(
                    [sys.executable, "-I", "-B", "-c",
                     "import json,os;print(json.dumps(os.environ.get('__CF_USER_TEXT_ENCODING')))"],
                    env=expected, cwd=self.root, text=True)
                value = json.loads(baseline)
                if value is not None:
                    expected["__CF_USER_TEXT_ENCODING"] = value
            self.assertEqual(record["env"], expected)

    def test_invalid_ports_and_scopes_refuse_before_exec(self):
        self.stage()
        for port, symbols in (("0", "BTCUSDT"), ("65536", "BTCUSDT"), ("-1", "BTCUSDT"),
                              ("1", "BTCUSDT,BTCUSDT"), ("1", "btcusdt"),
                              ("1", "BTCUSD"), ("1", "BTCUSDT,"),
                              ("1", "AUSDT,BUSDT,CUSDT,DUSDT,EUSDT"),
                              ("1", "A"*15+"USDT"), ("1", "BTCUSDT, ETHUSDT"),
                              ("1", "ＢＴＣUSDT")):
            with self.subTest(port=port, symbols=symbols):
                self.assert_refused(self.run_relay("launch", "--port", port, "--instruments", symbols))
        self.assert_refused(self.run_relay("launch", "--port", "1"))
        self.assert_refused(self.run_relay("verify", "--port", "1"))

    def test_missing_invalid_token_and_unrelated_credentials_refuse(self):
        self.stage()
        for value in (None, "", "x"*31, "x"*513, "x"*31+",", "x"*31+" ", "x"*31+"é"):
            env = {k:v for k,v in self.env.items() if k != native.RELAY_TOKEN}
            if value is not None:
                env[native.RELAY_TOKEN] = value
            self.assert_refused(self.run_relay("launch", "--port", "1", "--instruments", "BTCUSDT", env=env))

    def test_independent_manifest_and_binary_pins_required(self):
        self.stage()
        self.assert_refused(self.run_relay("verify", manifest="f"*64))
        self.assert_refused(self.run_relay("verify", pin="f"*64))
        self.assert_refused(self.run_relay("launch", "--port", "1", "--instruments", "BTCUSDT",
                                           manifest="f"*64))

    def test_tampered_support_file_refuses_via_trusted_source(self):
        self.stage()
        support = self.install / "run_futures_demo_relay.py"
        support.chmod(0o600)
        support.write_text("raise SystemExit(99)\n")
        support.chmod(0o400)
        self.assert_refused(self.run_relay("verify"))
        self.assert_refused(self.run_relay("launch", "--port", "1", "--instruments", "BTCUSDT"))

    def test_extra_member_and_wrong_package_refuse(self):
        self.stage()
        extra = self.install / "owner.json"
        extra.write_text("{}")
        self.assert_refused(self.run_relay("verify"))
        extra.unlink()
        # Operator installation cannot be selected as a public relay.
        self.install = self.root / "operator install"
        other = stage.stage(self.binary, self.pin, self.install, ROOT)
        self.manifest = other["manifest_sha256"]
        self.assert_refused(self.run_relay("verify"))

    def test_existing_output_and_bad_input_leave_no_completed_package(self):
        self.stage()
        before = (self.install / "manifest.json").read_bytes()
        with self.assertRaises(FileExistsError):
            stage.stage(self.binary, self.pin, self.install, ROOT, profile=PROFILE)
        self.assertEqual((self.install / "manifest.json").read_bytes(), before)
        new = self.root / "bad"
        with self.assertRaises(stage.Refusal):
            stage.stage(self.binary, "f"*64, new, ROOT, profile=PROFILE)
        self.assertFalse((new / "manifest.json").exists())

    def test_macos_relay_archive_is_separate_and_reinstallable(self):
        self.binary.write_bytes(struct.pack("<8I", 0xFEEDFACF, artifact.CPUS["arm64"],
                                            0, 2, 0, 0, 0, 0) + b"nonexecuted fixture")
        self.pin = sha(self.binary.read_bytes())
        archive = self.root / "relay.tar"
        receipt = artifact.pack(self.binary, self.pin, "arm64", archive, profile=PROFILE)
        self.assertEqual(receipt["artifact_version"], "apexes-futures-demo-relay-macos-artifact-v1")
        with self.assertRaises(stage.Refusal):
            artifact.install(archive, receipt["archive_sha256"], self.pin, "arm64", self.install)
        self.assertFalse(self.install.exists())
        with self.assertRaises(stage.Refusal):
            artifact.install(archive, receipt["archive_sha256"], self.pin, "x86_64",
                             self.install, profile=PROFILE)
        self.assertFalse(self.install.exists())
        self.assertEqual(artifact.install(archive, receipt["archive_sha256"], self.pin, "arm64",
                                          self.install, profile=PROFILE), receipt)
        self.manifest = receipt["manifest_sha256"]
        p = self.run_relay("verify", env={})
        self.assertEqual(p.returncode, 0, p.stderr)
        self.assertFalse(self.record.exists())

    def test_relay_child_policy_does_not_copy_unknown_process_settings(self):
        values = {native.RELAY_TOKEN: TOKEN, "LD_PRELOAD": "never", "PYTHONPATH": "never",
                  "BASH_ENV": "never", "PGSSLMODE": "never", "__CF_USER_TEXT_ENCODING": "never",
                  native.KEY: "never", native.SECRET: "never", "HOME": "/selected"}
        self.assertEqual(relay.relay_environment(values),
                         {native.RELAY_TOKEN: TOKEN, "HOME": "/selected", "RUST_BACKTRACE": "0"})


if __name__ == "__main__":
    unittest.main()
