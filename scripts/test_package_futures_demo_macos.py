"""Offline native packaging regressions; fake Mach-O headers are never executed."""
import hashlib
import io
import json
import os
from pathlib import Path
import stat
import struct
import subprocess
import sys
import tarfile
import tempfile
import unittest

import package_futures_demo_macos as artifact
import stage_futures_demo_native as stage


def sha(data):
    return hashlib.sha256(data).hexdigest()


class MacArtifactTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory(prefix="apexes-macos-package-")
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.binary = self.root / "native fixture"
        self.binary.write_bytes(struct.pack("<8I", 0xFEEDFACF,
            artifact.CPUS["arm64"], 0, 2, 0, 0, 0, 0) + b"synthetic fixture")
        self.binary.chmod(0o700)
        self.pin = sha(self.binary.read_bytes())
        self.archive = self.root / "package.tar"
        self.output = self.root / "new private installation"

    def pack(self):
        return artifact.pack(self.binary, self.pin, "arm64", self.archive)

    def install(self, archive=None, pin=None, binary_pin=None, arch="arm64"):
        archive = archive or self.archive
        return artifact.install(archive, pin or sha(archive.read_bytes()),
                                binary_pin or self.pin, arch, self.output)

    def rewrite(self, transform):
        changed = self.root / "changed.tar"
        with tarfile.open(self.archive, "r:") as source, tarfile.open(
                changed, "w", format=tarfile.USTAR_FORMAT) as output:
            for entry in source:
                data = source.extractfile(entry).read()
                result = transform(entry, data)
                for member, raw in result:
                    member.size = len(raw)
                    output.addfile(member, io.BytesIO(raw))
        return changed

    def refuse(self, *args, **kwargs):
        with self.assertRaises((stage.Refusal, OSError, tarfile.TarError)):
            self.install(*args, **kwargs)
        self.assertFalse(self.output.exists())

    def test_round_trip_exact_members_and_permissions(self):
        result = self.pack()
        self.assertEqual(result, self.install())
        self.assertEqual(set(os.listdir(self.output)), artifact.MEMBERS)
        self.assertEqual((self.output / stage.BIN).read_bytes(), self.binary.read_bytes())
        self.assertEqual(stat.S_IMODE(self.output.stat().st_mode), 0o700)
        self.assertEqual(result["archive_sha256"], sha(self.archive.read_bytes()))
        self.assertEqual(result["native_binary_sha256"], self.pin)
        self.assertEqual(result["architecture"], "arm64")
        self.assertIs(result["authenticated_demo_qualification_claimed"], False)
        for name in artifact.MEMBERS:
            self.assertEqual(stat.S_IMODE((self.output / name).stat().st_mode),
                             artifact.mode(name))
        manifest = (self.output / artifact.MANIFEST).read_bytes()
        self.assertEqual(result["manifest_sha256"], sha(manifest))
        for name, info in json.loads(manifest)["files"].items():
            self.assertEqual(sha((self.output / name).read_bytes()), info["sha256"])

    def test_reinstalled_recovery_tools_preserve_independently_pinned_evidence(self):
        from test_review_futures_demo_recovery import fixture
        from test_review_futures_demo_operator import encoded

        self.pack()
        self.install()
        args, plan, local, audit = fixture()
        files = {"plan": plan, "inspection": encoded(local), "audit": encoded(audit)}
        selection = []
        sources = []
        for name, data in files.items():
            path = self.root / (name + ".stdout")
            path.write_bytes(data)
            path.chmod(0o600)
            sources += ["--" + name, str(path)]
            selection += ["--" + name + "-sha256", sha(data)]
        for key in ("product", "owner_sha256", "runtime_database_sha256", "epoch",
                    "session_id", "inspection_exit_code", "audit_exit_code"):
            selection += ["--" + key.replace("_", "-"), str(getattr(args, key))]
        review = [sys.executable, "-B", str(self.output / "review_futures_demo_recovery.py")]
        bundle = [sys.executable, "-B", str(self.output / "bundle_futures_demo_recovery.py")]
        private = self.root / "retained recovery"
        reviewed = json.loads(subprocess.check_output(review + sources + selection))
        captured = json.loads(subprocess.check_output(
            bundle + ["capture", "--output", str(private)] + sources + selection))
        self.assertEqual(captured["local_review"], reviewed)
        self.assertFalse(captured["resume_authorized"])
        verify = bundle + ["verify", "--bundle", str(private),
                           "--manifest-sha256", captured["manifest_sha256"]] + selection
        self.assertEqual(json.loads(subprocess.check_output(verify)), captured)
        (private / "audit.stdout").write_bytes(b"substituted")
        refusal = subprocess.run(verify, capture_output=True, check=False)
        self.assertNotEqual(refusal.returncode, 0)
        self.assertFalse(refusal.stdout)

    def test_installed_recovery_rehearsal_verifies_without_native_execution(self):
        from test_review_futures_demo_recovery import scoped_fixture
        from test_review_futures_demo_operator import encoded

        self.pack()
        self.install()
        args, plan, local, _, history = scoped_fixture()
        flags = []
        for name, raw in (("plan", plan), ("inspection", encoded(local)), ("audit", encoded(history))):
            path = self.root / (name + ".stdout")
            path.write_bytes(raw)
            path.chmod(0o600)
            flags += ["--" + name, str(path), "--" + name + "-sha256", sha(raw)]
        for key in ("product", "owner_sha256", "runtime_database_sha256", "epoch",
                    "session_id", "inspection_exit_code", "audit_exit_code"):
            flags += ["--" + key.replace("_", "-"), str(getattr(args, key))]
        command = [sys.executable, "-B", str(self.output / "rehearse_futures_demo_recovery.py")]
        raw = subprocess.check_output(command + ["rehearse"] + flags)
        result = json.loads(raw)
        self.assertEqual(result["hypothetical_delta"]["trade_count"], 1)
        self.assertFalse(result["recovery_finalization_authorized"])
        retained = self.root / "rehearsal.stdout"
        retained.write_bytes(raw)
        retained.chmod(0o600)
        self.assertEqual(raw, subprocess.check_output(
            command + ["verify"] + flags + ["--rehearsal", str(retained),
                                           "--rehearsal-sha256", sha(raw)]))

    def test_installed_flat_readiness_verifies_two_pinned_observations(self):
        from test_review_futures_demo_flat_readiness import flat_fixture
        import review_futures_demo_flat_readiness as flat
        import bundle_futures_demo_evidence as storage

        self.pack()
        self.install()
        args, plan, local, first, repeat = flat_fixture()
        inputs = {"plan": plan, "inspection": storage.encoded(local),
                  "audit": storage.encoded(first),
                  "repeat_inspection": storage.encoded(local),
                  "repeat_audit": storage.encoded(repeat)}
        flags = []
        for name, raw in inputs.items():
            path = self.root / (name + ".stdout")
            path.write_bytes(raw)
            path.chmod(0o600)
            flag = name.replace("_", "-")
            flags += ["--" + flag, str(path), "--" + flag + "-sha256", sha(raw)]
            if name != "plan":
                flags += ["--" + flag + "-exit-code", "0"]
        for key in ("product", "owner_sha256", "runtime_database_sha256", "epoch", "session_id"):
            flags += ["--" + key.replace("_", "-"), str(getattr(args, key))]
        cmd = [sys.executable, "-B", str(self.output / "review_futures_demo_flat_readiness.py")]
        reviewed = subprocess.check_output(cmd + ["review", *flags])
        candidate = json.loads(reviewed)
        self.assertEqual(candidate["disposition"], "flat_terminal_history_candidate")
        for flag in flat.DENIED:
            self.assertIs(candidate[flag], False)
        retained = self.root / "candidate.stdout"
        retained.write_bytes(reviewed)
        retained.chmod(0o600)
        checked = subprocess.check_output(cmd + ["verify", *flags,
            "--readiness", str(retained), "--readiness-sha256", sha(reviewed)])
        self.assertEqual(reviewed, checked)
    def test_installed_terminal_selection_uses_only_pinned_offline_evidence(self):
        from test_review_futures_demo_recovery import scoped_fixture
        from test_review_futures_demo_operator import encoded
        import review_futures_demo_terminal as terminal

        self.pack()
        self.install()
        args, plan, local, _, history = scoped_fixture()
        flags = []
        for name, raw in (("plan", plan), ("inspection", encoded(local)), ("audit", encoded(history))):
            path = self.root / (name + ".stdout")
            path.write_bytes(raw)
            path.chmod(0o600)
            flags += ["--" + name, str(path), "--" + name + "-sha256", sha(raw)]
        for key in ("product", "owner_sha256", "runtime_database_sha256", "epoch",
                    "session_id", "inspection_exit_code", "audit_exit_code"):
            flags += ["--" + key.replace("_", "-"), str(getattr(args, key))]
        cmd = [sys.executable, "-B", str(self.output / "review_futures_demo_terminal.py"),
               "select", *flags]
        selected = json.loads(subprocess.check_output(cmd))
        self.assertEqual(selected["confirmed_history_selection_sha256"], terminal.selection_pin(history))
        self.assertFalse(selected["journal_write_authorized"])
        self.assertFalse(selected["resume_authorized"])
        self.assertEqual(selected["confirmed_pending_order"], local["pending_order"])

    def test_installed_terminal_custody_round_trip_with_missing_receipt(self):
        from test_bundle_futures_demo_terminal import CustodyTests

        self.pack()
        self.install()
        case = CustodyTests()
        case.setUp()
        self.addCleanup(case.doCleanups)
        case.receipt = None
        case.args.receipt_exit_code = None
        case.args.receipt_exit_unknown = True
        case.prepare()
        selection = ["--receipt-missing", "--receipt-exit-unknown",
                     "--post-inspection-sha256", case.args.post_inspection_sha256,
                     "--post-inspection-exit-code", "0"]
        paths = ["--post-inspection", str(case.args.post_inspection)]
        for name in ("plan", "inspection", "audit"):
            selection += ["--" + name + "-sha256", getattr(case.args, name + "_sha256")]
            paths += ["--" + name, str(getattr(case.args, name))]
        for key in ("product", "owner_sha256", "runtime_database_sha256", "epoch", "session_id",
                    "inspection_exit_code", "audit_exit_code"):
            selection += ["--" + key.replace("_", "-"), str(getattr(case.args, key))]
        cmd = [sys.executable, "-B", str(self.output / "bundle_futures_demo_terminal.py")]
        captured = subprocess.check_output(cmd + ["capture", *paths, *selection,
                                                   "--output", str(case.args.output)])
        result = json.loads(captured)
        self.assertEqual(result["local_evidence_status"], "selected_projection_observed_receipt_unverified")
        self.assertFalse(result["automatic_retry_allowed"])
        self.assertEqual(captured, subprocess.check_output(cmd + [
            "verify", *selection, "--bundle", str(case.args.output),
            "--manifest-sha256", result["manifest_sha256"]]))

    def test_deterministic_archive_bytes(self):
        first = self.pack()
        output = self.root / "second.tar"
        second = artifact.pack(self.binary, self.pin, "arm64", output)
        self.assertEqual(first, second)
        self.assertEqual(self.archive.read_bytes(), output.read_bytes())

    def test_intel_requires_matching_macho(self):
        self.binary.write_bytes(struct.pack("<8I", 0xFEEDFACF,
            artifact.CPUS["x86_64"], 0, 2, 0, 0, 0, 0) + b"fixture")
        self.pin = sha(self.binary.read_bytes())
        with self.assertRaises(stage.Refusal):
            self.pack()
        self.assertFalse(self.archive.exists())
        receipt = artifact.pack(self.binary, self.pin, "x86_64", self.archive)
        self.refuse(arch="arm64")
        self.assertEqual(receipt, self.install(arch="x86_64"))

    def test_wrong_archive_or_binary_pin_refused(self):
        self.pack()
        self.refuse(pin="a" * 64)
        self.refuse(binary_pin="b" * 64)
        self.refuse(pin="A" * 64)
        self.refuse(binary_pin="bad")

    def test_wrong_architecture_and_non_executable_headers(self):
        for raw in (b"not a binary", struct.pack("<8I", 0xFEEDFACF,
                artifact.CPUS["arm64"], 0, 6, 0, 0, 0, 0)):
            self.binary.write_bytes(raw)
            with self.assertRaises(stage.Refusal):
                artifact.pack(self.binary, sha(raw), "arm64", self.archive)
            self.assertFalse(self.archive.exists())

    def test_archive_existing_and_install_existing_are_not_overwritten(self):
        self.pack()
        first = self.archive.read_bytes()
        with self.assertRaises(FileExistsError):
            self.pack()
        self.assertEqual(first, self.archive.read_bytes())
        self.output.mkdir()
        marker = self.output / "keep"
        marker.write_text("unchanged")
        with self.assertRaises(FileExistsError):
            self.install()
        self.assertEqual(set(os.listdir(self.output)), {"keep"})

    def test_archive_symlink_and_fifo_refused(self):
        self.pack()
        link = self.root / "alias"
        link.symlink_to(self.archive)
        self.refuse(archive=link, pin=sha(self.archive.read_bytes()))
        fifo = self.root / "fifo"
        os.mkfifo(fifo)
        self.refuse(archive=fifo, pin="a" * 64)

    def test_path_traversal_and_extra_members_refused(self):
        self.pack()
        def transform(entry, raw):
            if entry.name == stage.BIN:
                entry.name = "../escape"
            return [(entry, raw)]
        self.refuse(archive=self.rewrite(transform))
        self.assertFalse((self.root / "escape").exists())
        def extra(entry, raw):
            if entry.name == artifact.MANIFEST:
                other = tarfile.TarInfo("extra")
                return [(entry, raw), (other, b"extra")]
            return [(entry, raw)]
        self.refuse(archive=self.rewrite(extra))

    def test_duplicate_missing_and_link_members_refused(self):
        self.pack()
        for transform in (
                lambda entry, raw: [] if entry.name == stage.BIN else [(entry, raw)],
                lambda entry, raw: [(entry, raw), (entry, raw)]
                if entry.name == stage.BIN else [(entry, raw)]):
            self.refuse(archive=self.rewrite(transform))
        def link(entry, raw):
            if entry.name == stage.BIN:
                entry.type = tarfile.SYMTYPE
                entry.linkname = "/bin/sh"
                raw = b""
            return [(entry, raw)]
        self.refuse(archive=self.rewrite(link))

    def test_wrong_member_mode_and_size_refused(self):
        self.pack()
        def unsafe(entry, raw):
            if entry.name == stage.BIN:
                entry.mode = 0o777
            return [(entry, raw)]
        self.refuse(archive=self.rewrite(unsafe))
        def oversized(entry, raw):
            if entry.name == stage.LAUNCHER:
                raw = b"x" * (stage.MAX_SCRIPT_BYTES + 1)
            return [(entry, raw)]
        self.refuse(archive=self.rewrite(oversized))

    def test_modified_support_and_manifest_refused_even_with_archive_pin(self):
        self.pack()
        for name in (stage.LAUNCHER, artifact.MANIFEST):
            self.refuse(archive=self.rewrite(lambda entry, raw:
                [(entry, raw + b"\nchanged")] if entry.name == name else [(entry, raw)]))

    def test_duplicate_manifest_keys_refused(self):
        self.pack()
        def duplicate(entry, raw):
            if entry.name == artifact.MANIFEST:
                raw = b'{"product":"binance-usdm-demo",' + raw[1:]
            return [(entry, raw)]
        self.refuse(archive=self.rewrite(duplicate))

    def test_native_binary_tamper_detected_with_recomputed_archive_digest(self):
        self.pack()
        self.refuse(archive=self.rewrite(lambda entry, raw:
            [(entry, raw + b"tamper")] if entry.name == stage.BIN else [(entry, raw)]))


if __name__ == "__main__":
    unittest.main()
