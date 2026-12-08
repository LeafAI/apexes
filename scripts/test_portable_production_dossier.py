"""Independent exact signed dossier transfer, using disposable gate evidence."""
import copy
import io
import os
from pathlib import Path
import shutil
import struct
import subprocess
import sys
import unittest
from unittest.mock import patch

import canary_audit as audit
import portable_production_dossier as portable
import production_release_gate as gate
import signed_production_gates as signed
import test_signed_production_gates as fixtures

ROOT = Path(__file__).resolve().parent


class PortableTests(unittest.TestCase):
    def setUp(self):
        f = fixtures.SignedGateTests("test_exact_dossier_two_reviewers_all_signatures")
        f.setUp()
        self.addCleanup(f.doCleanups)
        self.f = f
        self.args = copy.copy(f.args)
        self.args.output = f.root / "dossier.bin"
        self.args.archive = self.args.output
        self.args.archive_sha256 = None

    def sign(self):
        self.f.write_inputs()
        self.f.write_bundle(self.f.signed_bundle())
        for name in ("manifest_sha256", "registry_sha256", "bundle_sha256"):
            setattr(self.args, name, getattr(self.f.args, name))

    def export(self):
        self.sign()
        report = portable.export(self.args)
        self.args.archive_sha256 = report["archive_sha256"]
        return report

    def rewrite(self, raw):
        self.args.archive.write_bytes(raw)
        self.args.archive_sha256 = signed.sha(raw)

    def frames(self):
        raw = self.args.archive.read_bytes()
        self.assertTrue(raw.startswith(portable.MAGIC))
        stream = io.BytesIO(raw[len(portable.MAGIC):])
        frames = []
        while True:
            size = stream.read(8)
            if not size:
                break
            frames.append(stream.read(struct.unpack(">Q", size)[0]))
        return frames

    def repack(self, frames):
        self.rewrite(portable.MAGIC + b"".join(struct.pack(">Q", len(raw)) + raw for raw in frames))

    def no_authority(self, report):
        for name in ("production_qualified", "deployment_authorized", "trading_authorized",
                     "evidence_truth_attested", "independent_human_review_attested",
                     "external_custody_attested"):
            self.assertIs(report[name], False, name)

    def test_round_trip_exact_bytes_and_all_signatures_without_originals(self):
        report = self.export()
        self.assertEqual(self.args.archive.stat().st_mode & 0o777, 0o600)
        expected = [self.args.manifest.read_bytes(), self.args.registry.read_bytes(),
                    self.args.bundle.read_bytes()]
        expected += [(self.f.dossier_root / self.f.dossier["gates"][name]["evidence"]).read_bytes()
                     for name in gate.GATES]
        self.assertEqual(self.frames(), expected)
        self.assertEqual(report["archive_bytes"], self.args.archive.stat().st_size)
        self.assertEqual(report["archive_sha256"], signed.sha(self.args.archive.read_bytes()))
        self.assertEqual(report["gate_count"], len(gate.GATES))
        self.assertTrue(report["all_gate_signatures_verified"])
        self.assertTrue(report["exact_preimages_verified"])
        self.no_authority(report)
        shutil.rmtree(self.f.dossier_root)
        self.args.registry.unlink()
        self.args.bundle.unlink()
        for key in self.f.keys.values():
            key.unlink()
        # Isolate credentials and other process configuration while keeping
        # the caller's selected OpenSSL 3 executable available. On macOS the
        # system /usr/bin/openssl is LibreSSL and lacks the Ed25519 support
        # required by the verifier; clearing PATH would silently select it.
        selected_openssl = shutil.which("openssl")
        self.assertIsNotNone(selected_openssl, "OpenSSL is required for Ed25519 review")
        review_env = {"PATH": str(Path(selected_openssl).resolve().parent)}
        with patch.dict(os.environ, review_env, clear=True):
            independently_reviewed = portable.review(self.args)
        self.assertEqual(independently_reviewed, report)

    def test_nested_binary_and_noncanonical_metadata_remain_byte_exact(self):
        row = self.f.dossier["gates"]["workspace_ci"]
        old = self.f.dossier_root / row["evidence"]
        nested = self.f.dossier_root / "nested" / "evidence"
        nested.parent.mkdir()
        payload = bytes(range(256)) * 1025
        nested.write_bytes(payload)
        old.unlink()
        row.update(evidence="nested/evidence", sha256=signed.sha(payload))
        self.f.write_inputs()
        # The original signature uses the exact manifest pin, not a
        # reserialized JSON document.
        raw = self.f.args.manifest.read_bytes() + b" \n"
        self.f.args.manifest.write_bytes(raw)
        self.f.args.manifest_sha256 = signed.sha(raw)
        self.f.write_bundle(self.f.signed_bundle())
        for name in ("manifest_sha256", "registry_sha256", "bundle_sha256"):
            setattr(self.args, name, getattr(self.f.args, name))
        report = portable.export(self.args)
        self.args.archive_sha256 = report["archive_sha256"]
        self.assertEqual(self.frames()[0], raw)
        self.assertEqual(self.frames()[3], payload)
        self.assertEqual(portable.review(self.args), report)

    def test_repinning_changed_gate_bytes_does_not_revalidate(self):
        self.export()
        frames = self.frames()
        frames[3] += b"tampered"
        self.repack(frames)
        with self.assertRaisesRegex(ValueError, "preimage"):
            portable.review(self.args)

    def test_frame_order_and_exact_inventory(self):
        self.export()
        original = self.frames()
        for frames in (original[:3] + original[4:], original + [b"extra"],
                       original[:3] + [original[4], original[3]] + original[5:]):
            with self.subTest(count=len(frames)):
                self.repack(frames)
                with self.assertRaises(ValueError):
                    portable.review(self.args)

    def test_truncated_overlong_or_zero_frames_refused(self):
        self.export()
        original = self.args.archive.read_bytes()
        for raw in (original[:-1], original + b"\n", portable.MAGIC + b"\x00"*8,
                    portable.MAGIC + struct.pack(">Q", gate.MAX_MANIFEST + 1),
                    b"wrong" + original):
            with self.subTest(length=len(raw)):
                self.rewrite(raw)
                with self.assertRaises(ValueError):
                    portable.review(self.args)

    def test_wrong_archive_and_selection_pins_refused(self):
        self.export()
        for name in ("archive_sha256", "manifest_sha256", "registry_sha256",
                     "bundle_sha256", "commit", "release_sha256"):
            previous = getattr(self.args, name)
            setattr(self.args, name, "f" * len(previous))
            with self.subTest(name=name), self.assertRaises(ValueError):
                portable.review(self.args)
            setattr(self.args, name, previous)

    def test_bad_signature_with_valid_metadata_and_archive_pins_refuses(self):
        self.export()
        frames = self.frames()
        bundle = audit.parse(frames[2], signed.MAX_BUNDLE)
        bundle["signatures"]["workspace_ci"] = "0" * 128
        frames[2] = audit.canonical(bundle)
        self.args.bundle_sha256 = signed.sha(frames[2])
        self.repack(frames)
        with self.assertRaises((ValueError, subprocess.SubprocessError)):
            portable.review(self.args)

    def test_bad_signature_never_publishes_export(self):
        self.sign()
        bundle = audit.parse(self.args.bundle.read_bytes(), signed.MAX_BUNDLE)
        bundle["signatures"]["workspace_ci"] = "0" * 128
        self.f.write_bundle(bundle)
        self.args.bundle_sha256 = self.f.args.bundle_sha256
        with self.assertRaises((ValueError, subprocess.SubprocessError)):
            portable.export(self.args)
        self.assertFalse(self.args.output.exists())
        self.assertEqual(list(self.f.root.glob(".production-dossier-*")), [])

    def test_paths_rejected_before_extraction_even_if_metadata_repinned(self):
        self.sign()
        for unsafe in ("../escape", "/absolute", "foo//bar", "foo/./bar", "manifest.json",
                       "manifest.json/child", "foo/\x00bar"):
            dossier = copy.deepcopy(self.f.dossier)
            dossier["gates"]["workspace_ci"]["evidence"] = unsafe
            with self.subTest(path=unsafe), self.assertRaises(ValueError):
                portable.evidence_paths(dossier, self.args)
        dossier = copy.deepcopy(self.f.dossier)
        dossier["gates"]["workspace_ci"]["evidence"] = "shared"
        dossier["gates"]["binance_testnet_startup"]["evidence"] = "shared/child"
        with self.assertRaisesRegex(ValueError, "collision"):
            portable.evidence_paths(dossier, self.args)
        dossier["gates"]["binance_testnet_startup"]["evidence"] = "shared"
        with self.assertRaisesRegex(ValueError, "duplicate"):
            portable.evidence_paths(dossier, self.args)

    def test_missing_modified_or_symlinked_source_refuses_without_output(self):
        self.sign()
        row = self.f.dossier["gates"]["workspace_ci"]
        path = self.f.dossier_root / row["evidence"]
        raw = path.read_bytes()
        path.unlink()
        with self.assertRaises(ValueError):
            portable.export(self.args)
        path.write_bytes(raw + b"x")
        with self.assertRaises(ValueError):
            portable.export(self.args)
        path.unlink()
        target = self.f.root / "unselected"
        target.write_bytes(raw)
        path.symlink_to(target)
        with self.assertRaises((ValueError, OSError)):
            portable.export(self.args)
        self.assertFalse(self.args.output.exists())

    def test_combined_bound_refuses_export_and_review(self):
        self.export()
        cap = self.args.archive.stat().st_size - 1
        with patch.object(portable, "MAX_ARCHIVE", cap):
            with self.assertRaises(ValueError):
                portable.review(self.args)
            self.args.output = self.f.root / "limited"
            with self.assertRaises(ValueError):
                portable.export(self.args)
            self.assertFalse(self.args.output.exists())
        self.assertEqual(list(self.f.root.glob(".production-dossier-*")), [])

    def test_output_no_overwrite_and_archive_link_refusal(self):
        self.export()
        raw = self.args.archive.read_bytes()
        with self.assertRaises(FileExistsError):
            portable.export(self.args)
        self.assertEqual(self.args.archive.read_bytes(), raw)
        link = self.f.root / "archive-link"
        link.symlink_to(self.args.archive)
        original = self.args.archive
        self.args.archive = link
        with self.assertRaises(OSError):
            portable.review(self.args)
        self.args.archive = original
        hard = self.f.root / "archive-hardlink"
        os.link(original, hard)
        with self.assertRaisesRegex(ValueError, "unsafe archive"):
            portable.review(self.args)

    def test_cli_export_and_review_without_source_or_signing_keys(self):
        self.sign()
        common = [sys.executable, str(ROOT / "portable_production_dossier.py")]
        for name in ("commit", "release_sha256", "manifest_sha256", "registry_sha256", "bundle_sha256"):
            common.extend(["--" + name.replace("_", "-"), getattr(self.args, name)])
        command = common + ["export", "--manifest", str(self.args.manifest),
                            "--registry", str(self.args.registry), "--bundle", str(self.args.bundle),
                            "--output", str(self.args.output)]
        result = subprocess.run(command, capture_output=True, timeout=20)
        self.assertEqual(result.returncode, 0, result.stderr)
        pin = audit.parse(result.stdout)["archive_sha256"]
        shutil.rmtree(self.f.dossier_root)
        self.args.registry.unlink()
        self.args.bundle.unlink()
        for path in self.f.keys.values():
            path.unlink()
        output = self.f.root / "review.json"
        command = common + ["review", "--archive", str(self.args.archive),
                            "--archive-sha256", pin, "--output", str(output)]
        result = subprocess.run(command, capture_output=True, timeout=20)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(output.stat().st_mode & 0o777, 0o600)
        self.no_authority(audit.parse(output.read_bytes()))
        self.assertNotEqual(subprocess.run(command, capture_output=True, timeout=20).returncode, 0)


if __name__ == "__main__":
    unittest.main()
