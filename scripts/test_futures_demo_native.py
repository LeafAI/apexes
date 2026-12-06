"""Offline tests of native staging and explicit launch; no real venue calls."""
import hashlib
import json
import os
from pathlib import Path
import shutil
import stat
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import run_futures_demo_native as launch
import stage_futures_demo_native as stage


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


class NativeDeploymentTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory(prefix="apexes-native-")
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.binary = self.root / "selected native binary"
        self.binary.write_text(
            "#!/bin/sh\n"
            "printf '%s\\n' \"$@\"\n"
            "printf 'fixture stderr\\n' >&2\n"
            "exit \"${FIXTURE_STATUS:-0}\"\n",
            encoding="utf-8",
        )
        self.binary.chmod(0o700)
        self.digest = sha(self.binary.read_bytes())
        self.output = self.root / "private install"
        self.scripts = Path(stage.__file__).resolve().parent

    def install(self):
        return stage.stage(self.binary, self.digest, self.output, self.scripts)

    def run_launch(self, *args, expected=None, env=None, output=None):
        output = output or self.output
        cmd = [sys.executable, "-B", str(output / stage.LAUNCHER),
               "--binary-sha256", expected if expected is not None else self.digest,
               *args]
        return subprocess.run(cmd, cwd=self.root, capture_output=True, text=True,
                              env={**os.environ, **(env or {})}, timeout=10, check=False)

    def assert_refused(self, result):
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(result.stdout, "")
        self.assertNotIn("fixture stderr", result.stderr)

    def test_stage_exact_bytes_and_private_allowlisted_files(self):
        receipt = self.install()
        manifest_bytes = (self.output / "manifest.json").read_bytes()
        manifest = json.loads(manifest_bytes)
        self.assertEqual(receipt["manifest_sha256"], sha(manifest_bytes))
        self.assertEqual(manifest["native_binary_sha256"], self.digest)
        self.assertEqual(manifest["product"], "binance-usdm-demo")
        self.assertIs(manifest["authenticated_demo_qualification_claimed"], False)
        names = {stage.BIN, stage.LAUNCHER, *stage.SUPPORT}
        self.assertEqual(set(manifest["files"]), names)
        self.assertEqual(set(os.listdir(self.output)), names | {"manifest.json"})
        self.assertEqual(stat.S_IMODE(self.output.stat().st_mode), 0o700)
        for name in names:
            source = self.binary if name == stage.BIN else self.scripts / name
            member = self.output / name
            self.assertEqual(member.read_bytes(), source.read_bytes())
            self.assertEqual(manifest["files"][name]["sha256"], sha(member.read_bytes()))
            self.assertEqual(manifest["files"][name]["bytes"], member.stat().st_size)
            self.assertEqual(stat.S_IMODE(member.stat().st_mode),
                             0o500 if name == stage.BIN else 0o400)
        self.assertEqual(stat.S_IMODE((self.output / "manifest.json").stat().st_mode), 0o400)

    def test_all_explicit_actions_and_exact_arguments(self):
        self.install()
        for action in sorted(launch.ACTIONS):
            with self.subTest(action=action):
                arguments = [action, "runtime"] if action == "inspect-db" else [
                    action, "path with spaces/plan.json", "--confirm-product",
                    "binance-usdm-demo", "--confirm-plan-sha256", "selected digest",
                ]
                result = self.run_launch(*arguments)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(result.stdout.splitlines(), arguments)
                self.assertEqual(result.stderr, "fixture stderr\n")

    def test_process_exit_and_stderr_preserved(self):
        self.install()
        for status in (0, 1, 2, 3, 137):
            result = self.run_launch("execute", "plan.json",
                                     env={"FIXTURE_STATUS": str(status)})
            self.assertEqual(result.returncode, status, result.stderr)
            self.assertEqual(result.stdout, "execute\nplan.json\n")
            self.assertEqual(result.stderr, "fixture stderr\n")

    def test_no_cargo_or_path_lookup_or_original_binary_required(self):
        self.install()
        self.binary.unlink()
        trap = self.root / "bin"
        trap.mkdir()
        marker = self.root / "called"
        for name in ("cargo", stage.BIN):
            item = trap / name
            item.write_text(f"#!/bin/sh\ntouch '{marker}'\nexit 99\n")
            item.chmod(0o700)
        result = self.run_launch("plan", "plan.json", env={"PATH": str(trap)})
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertFalse(marker.exists())

    def test_missing_invalid_action_and_bad_digest_never_launch(self):
        self.install()
        self.assert_refused(self.run_launch())
        for action in ("trade", "mainnet", "spot", "restart", "recover", "--version"):
            self.assert_refused(self.run_launch(action))
        for pin in ("", "a" * 64, self.digest.upper(), "0" * 63, "x" * 64):
            self.assert_refused(self.run_launch("plan", "plan.json", expected=pin))
        run = subprocess.run([sys.executable, str(self.output / stage.LAUNCHER),
                              "plan", "plan.json"], capture_output=True, text=True,
                             timeout=5, check=False)
        self.assert_refused(run)

    def test_source_prevalidation_does_not_create_destination(self):
        for pin in ("", "A" * 64, "a" * 63, "x" * 64):
            with self.assertRaises(stage.Refusal):
                stage.stage(self.binary, pin, self.output, self.scripts)
            self.assertFalse(self.output.exists())
        self.binary.chmod(0o600)
        with self.assertRaises(stage.Refusal):
            self.install()
        self.assertFalse(self.output.exists())
        alias = self.root / "alias"
        alias.symlink_to(self.binary)
        with self.assertRaises(OSError):
            stage.stage(alias, self.digest, self.output, self.scripts)
        self.assertFalse(self.output.exists())
        fifo = self.root / "fifo"
        os.mkfifo(fifo)
        with self.assertRaises(stage.Refusal):
            stage.stage(fifo, self.digest, self.output, self.scripts)
        self.assertFalse(self.output.exists())

    def test_missing_support_file_does_not_create_destination(self):
        incomplete = self.root / "support"
        incomplete.mkdir()
        shutil.copyfile(self.scripts / stage.LAUNCHER, incomplete / stage.LAUNCHER)
        with self.assertRaises(OSError):
            stage.stage(self.binary, self.digest, self.output, incomplete)
        self.assertFalse(self.output.exists())

    def test_staging_refuses_existing_destination_or_symlink(self):
        self.output.mkdir()
        marker = self.output / "marker"
        marker.write_text("keep")
        with self.assertRaises(FileExistsError):
            self.install()
        alias = self.root / "alias"
        alias.symlink_to(self.output, target_is_directory=True)
        with self.assertRaises(FileExistsError):
            stage.stage(self.binary, self.digest, alias, self.scripts)
        self.assertEqual(set(os.listdir(self.output)), {"marker"})
        self.assertEqual(marker.read_text(), "keep")

    def test_wrong_hash_and_interrupted_stage_have_no_completion_manifest(self):
        with self.assertRaisesRegex(stage.Refusal, "SHA-256 mismatch"):
            stage.stage(self.binary, "a" * 64, self.output, self.scripts)
        self.assertFalse((self.output / "manifest.json").exists())
        self.assertFalse((self.output / stage.LAUNCHER).exists())
        with self.assertRaises(FileExistsError):
            self.install()
        self.output = self.root / "interrupted"
        original = stage.copy_pinned
        def fail_support(path, destination, limit, expected=None, executable=False):
            if destination.name == stage.LAUNCHER:
                raise OSError("injected interruption")
            return original(path, destination, limit, expected, executable)
        with patch.object(stage, "copy_pinned", side_effect=fail_support):
            with self.assertRaises(OSError):
                self.install()
        self.assertEqual(set(os.listdir(self.output)), {stage.BIN})
        with self.assertRaises(FileExistsError):
            self.install()

    def test_modified_binary_and_private_permissions_refused(self):
        self.install()
        native = self.output / stage.BIN
        raw = native.read_bytes()
        for mode in (0o700, 0o555, 0o400, 0o4500):
            native.chmod(mode)
            self.assert_refused(self.run_launch("plan", "plan.json"))
        native.chmod(0o700)
        native.write_bytes(raw + b"# changed\n")
        native.chmod(0o500)
        self.assert_refused(self.run_launch("plan", "plan.json"))
        native.chmod(0o700)
        native.write_bytes(raw)
        native.chmod(0o500)
        self.output.chmod(0o755)
        self.assert_refused(self.run_launch("plan", "plan.json"))
        self.output.chmod(0o700)
        self.assertEqual(self.run_launch("plan", "plan.json").returncode, 0)

    def test_symlink_fifo_and_hardlink_executable_refused(self):
        self.install()
        native = self.output / stage.BIN
        native.unlink()
        native.symlink_to(self.binary)
        self.assert_refused(self.run_launch("plan", "plan.json"))
        native.unlink()
        os.mkfifo(native, 0o500)
        self.assert_refused(self.run_launch("plan", "plan.json"))
        native.unlink()
        self.binary.chmod(0o500)
        os.link(self.binary, native)
        self.assert_refused(self.run_launch("plan", "plan.json"))

    def test_launcher_refuses_symlink_install_directory(self):
        self.install()
        alias = self.root / "aliased install"
        alias.symlink_to(self.output, target_is_directory=True)
        self.assert_refused(self.run_launch("plan", "plan.json", output=alias))

    def test_manifest_digest_not_accepted_as_binary_pin(self):
        receipt = self.install()
        self.assert_refused(self.run_launch("plan", "plan.json",
                                           expected=receipt["manifest_sha256"]))

    def test_incomplete_or_invalid_manifest_refused_before_launch(self):
        self.install()
        marker = self.output / "manifest.json"
        raw = marker.read_bytes()
        marker.unlink()
        self.assert_refused(self.run_launch("plan", "plan.json"))
        for data in (b"not json", b"[]", b"{}", raw.replace(
                b"binance-usdm-demo", b"binance-spot-testnet")):
            marker.write_bytes(data)
            marker.chmod(0o400)
            self.assert_refused(self.run_launch("plan", "plan.json"))
            marker.unlink()
        marker.write_bytes(raw)
        marker.chmod(0o400)
        self.assertEqual(self.run_launch("plan", "plan.json").returncode, 0)
        (self.output / stage.SUPPORT[0]).unlink()
        self.assert_refused(self.run_launch("plan", "plan.json"))

    def test_size_limits_checked_without_copying_huge_inputs(self):
        with patch.object(stage, "MAX_BINARY_BYTES", 1):
            with self.assertRaises(stage.Refusal):
                self.install()
        self.assertFalse(self.output.exists())
        self.install()
        with patch.object(launch, "MAX_BYTES", 1):
            with self.assertRaises(launch.Refusal):
                launch.verify_binary(self.output, self.digest)

    def test_cli_staging_diagnostics_do_not_expose_input_paths(self):
        cmd = [sys.executable, "-B", str(Path(stage.__file__)),
               "--binary", str(self.binary), "--binary-sha256", self.digest,
               "--output", str(self.output)]
        result = subprocess.run(cmd, capture_output=True, text=True, timeout=5, check=False)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout)["native_binary_sha256"], self.digest)
        result = subprocess.run(cmd, capture_output=True, text=True, timeout=5, check=False)
        self.assertEqual(result.returncode, 1)
        self.assertNotIn(str(self.output), result.stderr)
        self.assertEqual(result.stdout, "")


if __name__ == "__main__":
    unittest.main()
