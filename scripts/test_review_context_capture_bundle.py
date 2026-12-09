"""Exercise exact operator bundle review through synthetic retained subprocess bytes."""
import argparse
import copy
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

import canary_audit as audit
import capture_live_context_pair as capture
import review_context_capture_bundle as bundle
import review_context_qualification as review
import test_capture_live_context_pair as fixture_capture
from test_review_context_qualification import fixture


class BundleTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        pg = self.root / "pg"
        pg.mkdir()
        for tool in ("initdb", "pg_ctl"):
            path = pg / tool
            path.write_text("#!/bin/sh\nexit 1\n")
            path.chmod(0o700)
        self.capture_args = argparse.Namespace(
            mainnet_read_only=True, revision="a"*40, pg_bindir=pg,
            output=self.root/"evidence", binary=self.root/"qualifier")
        for prefix, product in capture.PRODUCTS:
            selected, _ = fixture(product)
            raw = audit.canonical(selected)
            path = self.root/f"{prefix}.json"
            path.write_bytes(raw)
            setattr(self.capture_args, prefix+"_selection", path)
            setattr(self.capture_args, prefix+"_selection_sha256", review.digest(raw))
        self.capture("capital")

    def capture(self, mode):
        args = self.capture_args
        if args.output.exists():
            args.output = self.root / ("evidence-"+mode)
        args.binary.write_text(fixture_capture.fake_binary(mode))
        args.binary.chmod(0o700)
        args.binary_sha256 = review.digest(args.binary.read_bytes())
        with mock.patch.object(capture, "Cluster", fixture_capture.FakeCluster):
            self.code, raw = capture.capture(
                args, lambda p: (p+"-fixture-key", p+"-fixture-secret"),
                allow_test_root=True)
        self.args = argparse.Namespace(
            capture=args.output, capture_sha256=review.digest(raw),
            revision=args.revision, binary_sha256=args.binary_sha256,
            spot_selection_sha256=args.spot_selection_sha256,
            usdm_selection_sha256=args.usdm_selection_sha256,
            require_capital_views=True, output=None)
        self.manifest = json.loads(raw)

    def repin(self, manifest=None):
        raw = audit.canonical(self.manifest if manifest is None else manifest)
        (self.args.capture/"capture.json").write_bytes(raw)
        self.args.capture_sha256 = review.digest(raw)

    def test_complete_roundtrip_preserves_every_original_byte_and_no_authority(self):
        originals = {p.name: p.read_bytes() for p in self.args.capture.iterdir()}
        result = bundle.review_bundle(self.args)
        self.assertEqual(self.code, 0)
        self.assertTrue(result["retained_capture_consistency_verified"])
        self.assertTrue(result["both_current_modeled_rule_comparisons_verified"])
        self.assertTrue(result["both_selected_source_claims_complete"])
        self.assertTrue(result["both_strategy_capital_view_claims_complete"])
        self.assertEqual(result["capture_sha256"], self.args.capture_sha256)
        for key in (*capture.LIMITS, "local_capital_reconciliation_verified",
                    "reported_native_process_exits_independently_verified",
                    "runtime_revision_independently_verified",
                    "capture_host_independently_authenticated"):
            self.assertIs(result[key], False, key)
        for prefix, _ in capture.PRODUCTS:
            for pin in ("receipt_sha256", "selection_sha256"):
                self.assertEqual(result[prefix][pin], self.manifest[prefix][pin])
            self.assertEqual(result[prefix]["current_rule_response_sha256"],
                             self.manifest[prefix]["rule_response_sha256"])
        self.assertEqual(originals, {p.name:p.read_bytes() for p in self.args.capture.iterdir()})
        self.assertNotIn(b"fixture-secret", audit.canonical(result))

    def test_independent_pins_and_revision_cannot_be_substituted(self):
        for attr in ("capture_sha256", "binary_sha256", "revision",
                     "spot_selection_sha256", "usdm_selection_sha256"):
            changed = copy.copy(self.args)
            setattr(changed, attr, "f"*(40 if attr=="revision" else 64))
            with self.assertRaises(ValueError, msg=attr):
                bundle.review_bundle(changed)
        changed = copy.copy(self.args)
        changed.usdm_selection_sha256 = changed.spot_selection_sha256
        with self.assertRaises(ValueError):
            bundle.review_bundle(changed)

    def test_manifest_strict_claims_and_type_checks_even_with_new_pin(self):
        cases = [
            ("schema_version", True), ("kind", "other"),
            ("both_receipts_retained", False),
            ("both_selected_source_claims_complete", 1),
            ("both_strategy_capital_view_claims_complete", False),
            ("independent_current_rule_review_completed", True),
            ("local_capital_reconciliation_verified", True),
            ("historical_archive_authenticated", True),
            ("private_balance", "100"),
        ]
        for key, value in cases:
            changed = copy.deepcopy(self.manifest)
            changed[key] = value
            self.repin(changed)
            with self.assertRaises(ValueError, msg=key):
                bundle.review_bundle(self.args)

    def test_attempt_claims_and_intervals_cannot_be_forged_with_new_manifest_pin(self):
        for key, value in [
            ("product", "Spot"), ("native_exit_code", True),
            ("native_exit_code", 2), ("outcome", "partial_claim"),
            ("receipt_schema_version", 1),
            ("selected_source_claim_complete", False),
            ("strategy_capital_view_claim_complete", False),
            ("started_at", "2099-01-01T00:00:00Z"),
            ("finished_at", "2000-01-01T00:00:00Z"),
            ("started_at", self.manifest["spot"]["started_at"]),
        ]:
            changed = copy.deepcopy(self.manifest)
            changed["usdm"][key] = value
            self.repin(changed)
            with self.assertRaises(ValueError, msg=key):
                bundle.review_bundle(self.args)

    def test_every_retained_file_is_pinned(self):
        for name in sorted(bundle.INVENTORY-{"capture.json"}):
            path = self.args.capture/name
            original = path.read_bytes()
            path.write_bytes(original+b" ")
            with self.assertRaises(ValueError, msg=name):
                bundle.review_bundle(self.args)
            path.write_bytes(original)

    def test_substituted_public_rules_refused_even_if_all_dependent_hashes_match(self):
        root = self.args.capture
        path = root/"usdm-current-exchange-info.json"
        info = json.loads(path.read_bytes())
        info["symbols"][0]["filters"][0]["tickSize"] = "0.02"
        raw = audit.canonical(info)
        path.write_bytes(raw)
        receipt = root/"usdm-receipt.json"
        envelope = json.loads(receipt.read_bytes())
        envelope["current_rules"]["payload_sha256"] = review.digest(raw)
        receipt_raw = audit.canonical(envelope)
        receipt.write_bytes(receipt_raw)
        self.manifest["usdm"]["rule_response_sha256"] = review.digest(raw)
        self.manifest["usdm"]["receipt_sha256"] = review.digest(receipt_raw)
        self.repin()
        with self.assertRaises(ValueError):
            bundle.review_bundle(self.args)

    def test_extra_missing_linked_or_noncanonical_files_refused(self):
        root = self.args.capture
        extra = root/"unexpected.txt"
        extra.write_text("unexpected")
        with self.assertRaises(ValueError):
            bundle.review_bundle(self.args)
        extra.unlink()
        path = root/"spot-receipt.json"
        original = path.read_bytes()
        path.unlink()
        with self.assertRaises(ValueError):
            bundle.review_bundle(self.args)
        outside = self.root/"outside"
        outside.write_bytes(original)
        path.symlink_to(outside)
        with self.assertRaises((OSError, ValueError)):
            bundle.review_bundle(self.args)
        path.unlink()
        path.hardlink_to(outside)
        with self.assertRaises(ValueError):
            bundle.review_bundle(self.args)
        path.unlink()
        path.write_bytes(original)
        manifest = root/"capture.json"
        raw = json.dumps(self.manifest, indent=2).encode()
        manifest.write_bytes(raw)
        self.args.capture_sha256 = review.digest(raw)
        with self.assertRaises(ValueError):
            bundle.review_bundle(self.args)

    def test_partial_pair_and_legacy_capital_compatibility(self):
        self.capture("capital_partial")
        self.assertEqual(self.code, 2)
        with self.assertRaises(ValueError):
            bundle.review_bundle(self.args)
        self.args.require_capital_views = False
        result = bundle.review_bundle(self.args)
        self.assertFalse(result["both_selected_source_claims_complete"])
        self.assertFalse(result["both_strategy_capital_view_claims_complete"])
        self.capture("complete")
        with self.assertRaises(ValueError):
            bundle.review_bundle(self.args)
        self.args.require_capital_views = False
        result = bundle.review_bundle(self.args)
        self.assertTrue(result["both_selected_source_claims_complete"])
        self.assertFalse(result["both_strategy_capital_view_claims_complete"])

    def test_incomplete_pair_never_produces_successful_bundle_review(self):
        self.capture("refusal")
        self.assertEqual(self.code, 1)
        with self.assertRaises(ValueError):
            bundle.review_bundle(self.args)

    def cli(self, *extra):
        args = self.args
        return subprocess.run([
            sys.executable, "-B", str(Path(bundle.__file__)),
            "--capture", str(args.capture),
            "--capture-sha256", args.capture_sha256,
            "--revision", args.revision, "--binary-sha256", args.binary_sha256,
            "--spot-selection-sha256", args.spot_selection_sha256,
            "--usdm-selection-sha256", args.usdm_selection_sha256, *extra,
        ], capture_output=True, check=False)

    def test_cli_exact_report_exclusive_output_and_refusal_has_no_stdout(self):
        output = self.root/"review.json"
        p = self.cli("--require-capital-views", "--output", str(output))
        self.assertEqual(p.returncode, 0, p.stderr)
        self.assertEqual(p.stdout, output.read_bytes())
        self.assertEqual(json.loads(p.stdout), bundle.review_bundle(self.args))
        p = self.cli("--output", str(output))
        self.assertEqual(p.returncode, 1)
        self.assertEqual(p.stdout, b"")
        p = self.cli("--output", str(self.args.capture/"review.json"))
        self.assertEqual(p.returncode, 1)
        self.assertEqual(p.stdout, b"")
        self.assertFalse((self.args.capture/"review.json").exists())
        self.capture("capital_partial")
        p = self.cli()
        self.assertEqual(p.returncode, 2, p.stderr)
        self.assertFalse(json.loads(p.stdout)["both_selected_source_claims_complete"])


if __name__ == "__main__":
    unittest.main()
