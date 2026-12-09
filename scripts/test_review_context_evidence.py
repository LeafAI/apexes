"""End-to-end selected F04.03 evidence replay with synthetic inputs and real signatures."""
import argparse
import copy
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

import attest_historical_rule_source as archive
import canary_audit as audit
import capture_live_context_pair as capture
import review_context_evidence as evidence
import review_context_qualification as review
from test_attest_historical_rule_source import Campaign, synthetic_inputs, write
from test_capture_live_context_pair import FakeCluster, fake_binary
from test_review_context_qualification import fixture


class EvidenceTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.history = self.root / "archives"
        self.history.mkdir()
        self.current = self.root / "capture"
        self.create_capture("capital", self.current)
        self.spec = {
            "schema_version": 1, "kind": "selected_f0403_context_evidence",
            "revision": "a"*40,
            "current": self.current_pins,
            "historical": {"from": "2026-01-01T00:00:00Z",
                           "until_exclusive": "2026-01-03T00:00:00Z",
                           "slices": []},
        }
        self.receipts = {}
        self.campaigns = []
        # One selected executable can handle multiple archive inputs; it
        # is a synthetic test double for native arithmetic, not source proof.
        self.verifier = self.root / "verifier"
        for i in range(2):
            self.create_slice(i, f"2026-01-0{i+1}T00:00:00Z",
                              f"2026-01-0{i+2}T00:00:00Z")
        self.sign_slices()
        self.args = argparse.Namespace(
            capture=self.current, archives=self.history, verifier=self.verifier,
            selection=self.root/"selected.json", output=None)
        self.pin()

    def create_capture(self, mode, output):
        pg = self.root/"pg"
        pg.mkdir(exist_ok=True)
        for tool in ("initdb", "pg_ctl"):
            path = pg/tool
            path.write_text("#!/bin/sh\nexit 1\n")
            path.chmod(0o700)
        native = self.root/"native"
        native.write_text(fake_binary(mode))
        native.chmod(0o700)
        args = argparse.Namespace(mainnet_read_only=True, revision="a"*40,
                                  pg_bindir=pg, output=output, binary=native,
                                  binary_sha256=review.digest(native.read_bytes()))
        for prefix, product in capture.PRODUCTS:
            selected, _ = fixture(product)
            raw = audit.canonical(selected)
            path = self.root/f"{prefix}.json"
            path.write_bytes(raw)
            setattr(args, prefix+"_selection", path)
            setattr(args, prefix+"_selection_sha256", review.digest(raw))
        with mock.patch.object(capture, "Cluster", FakeCluster):
            code, raw = capture.capture(args, lambda p: (p+"-fixture-key", p+"-fixture-secret"),
                                        allow_test_root=True)
        self.assertEqual(code, 2 if mode == "capital_partial" else 0)
        self.current_pins = {
            "capture_sha256": review.digest(raw), "binary_sha256": args.binary_sha256,
            "spot_selection_sha256": args.spot_selection_sha256,
            "usdm_selection_sha256": args.usdm_selection_sha256,
        }

    def create_slice(self, i, start, stop, symbol="BTCUSDT", base="BTC", quote="USDT"):
        directory = self.history/f"{i:03d}"
        directory.mkdir()
        staging = self.root/f"keys-{i}"
        staging.mkdir()
        selection, declaration, response, _, receipt = synthetic_inputs(directory)
        # Distinct commitments and original raw responses for each slice.
        pin = str(i+1)*64
        write(selection, {"expected_sha256": pin})
        write(response, {"symbols": [{"symbol": symbol}], "fixture_slice": i})
        record = json.loads(declaration.read_bytes())
        record.update(historical_rule_sha256=pin, response_sha256=archive.digest(response.read_bytes()),
                      captured_at=start, declared_published_at=start,
                      declared_effective_from=start, declared_effective_until_exclusive=stop)
        write(declaration, record)
        receipt.update(historical_rule_sha256=pin, response_sha256=record["response_sha256"],
                       archive_declaration_sha256=archive.digest(declaration.read_bytes()),
                       declared_capture_at=start, declared_published_at=start,
                       declared_effective_from=start, declared_effective_until_exclusive=stop,
                       selected_symbols=[{"symbol": symbol, "base_asset": base, "quote_asset": quote}])
        self.receipts[pin] = receipt
        self.campaigns.append((staging, directory, selection, declaration, response, pin))

    def sign_slices(self):
        # The trusted fixture verifier is selected before each campaign
        # signature; no private signing key lives in the evidence directory.
        self.verifier.write_text("#!/usr/bin/env python3\nimport sys, json\n"
                                 "receipts = "+repr(self.receipts)+"\n"
                                 "print(json.dumps(receipts[sys.argv[2]]))\n")
        self.verifier.chmod(0o700)
        self.spec["historical"]["verifier_sha256"] = archive.digest(self.verifier.read_bytes())
        for staging, directory, selection, declaration, response, pin in self.campaigns:
            campaign = Campaign(staging, selection, declaration, response, pin, self.verifier)
            campaign.collect()
            campaign.review()
            args = campaign.args
            for key in ("collector_public_key", "reviewer_public_key",
                        "collector_signature", "reviewer_signature"):
                (directory/evidence.ARCHIVE_FILES[key]).write_bytes(getattr(args, key).read_bytes())
            self.spec["historical"]["slices"].append(
                {key: getattr(args, key) for key in evidence.SLICE_FIELDS})

    def pin(self):
        raw = audit.canonical(self.spec)
        self.args.selection.write_bytes(raw)
        self.args.selection_sha256 = review.digest(raw)

    def verify(self):
        return evidence.verify(self.args)

    def test_complete_replay_and_declared_partition_do_not_establish_source_truth(self):
        result = self.verify()
        self.assertTrue(result["complete_selected_evidence_package_verified"])
        self.assertTrue(result["declared_interval_partition_verified"])
        self.assertTrue(result["selected_historical_dual_key_signatures_verified"])
        self.assertTrue(result["selected_historical_native_rule_comparisons_verified"])
        self.assertEqual(result["historical_spot_symbol"], "BTCUSDT")
        self.assertEqual(len(result["historical_slices"]), 2)
        self.assertEqual(result["historical_slices"][0]["declared_effective_until_exclusive"],
                         result["historical_slices"][1]["declared_effective_from"])
        for flag in evidence.NEGATIVE:
            self.assertIs(result[flag], False, flag)
        self.assertNotIn(b"fixture-secret", audit.canonical(result))
        self.assertNotIn(str(self.root).encode(), audit.canonical(result))
        self.assertEqual(result, self.verify())

    def test_exact_independent_selection_pin_and_schema(self):
        self.args.selection_sha256 = "f"*64
        with self.assertRaises(ValueError):
            self.verify()
        for key, value in (("kind", "other"), ("schema_version", True),
                           ("revision", "master"), ("feature_closure_authorized", True)):
            original = copy.deepcopy(self.spec)
            self.spec[key] = value
            self.pin()
            with self.assertRaises(ValueError, msg=key):
                self.verify()
            self.spec = original
        self.pin()

    def test_current_pair_must_be_complete_and_capital_qualified(self):
        for mode in ("complete", "capital_partial"):
            self.args.capture = self.root/mode
            self.create_capture(mode, self.args.capture)
            self.spec["current"] = self.current_pins
            self.pin()
            with self.assertRaises(ValueError, msg=mode):
                self.verify()

    def test_independently_selected_historical_interval_must_exactly_match_partition(self):
        for field, value in (("from", "2025-12-31T23:59:59Z"),
                             ("from", "2026-01-01T00:00:00.000000001Z"),
                             ("until_exclusive", "2026-01-04T00:00:00Z"),
                             ("until_exclusive", "2026-01-02T00:00:00Z"),
                             ("until_exclusive", "2099-01-01T00:00:00Z")):
            original = self.spec["historical"][field]
            self.spec["historical"][field] = value
            self.pin()
            with self.assertRaises(ValueError, msg=(field, value)):
                self.verify()
            self.spec["historical"][field] = original

    def test_duplicate_or_reordered_slices_refused(self):
        slices = self.spec["historical"]["slices"]
        self.spec["historical"]["slices"] = [slices[0], slices[0]]
        self.pin()
        with self.assertRaises(ValueError):
            self.verify()
        self.spec["historical"]["slices"] = list(reversed(slices))
        self.pin()
        with self.assertRaises(ValueError):
            self.verify()

    def test_current_bytes_cannot_be_declared_historical_even_with_new_pin(self):
        current = self.current/"spot-current-exchange-info.json"
        self.spec["historical"]["slices"][0]["response_sha256"] = review.digest(current.read_bytes())
        self.pin()
        with self.assertRaisesRegex(ValueError, "current exchange response"):
            self.verify()

    def test_historical_role_keys_and_exact_original_bytes_are_required(self):
        original = copy.deepcopy(self.spec)
        for field in evidence.SLICE_FIELDS - {"custody_reference"}:
            self.spec["historical"]["slices"][0][field] = "f"*64
            self.pin()
            with self.assertRaises((ValueError, OSError, subprocess.SubprocessError), msg=field):
                self.verify()
            self.spec = copy.deepcopy(original)
        self.spec["historical"]["slices"][0]["custody_reference"] = "different/source"
        self.pin()
        with self.assertRaises(ValueError):
            self.verify()

    def test_verifier_pin_mismatch_and_tampered_signature_refused(self):
        original = self.spec["historical"]["verifier_sha256"]
        self.spec["historical"]["verifier_sha256"] = "f"*64
        self.pin()
        with self.assertRaises(ValueError):
            self.verify()
        self.spec["historical"]["verifier_sha256"] = original
        self.pin()
        signature = self.history/"001"/"reviewer.sig"
        raw = signature.read_bytes()
        signature.write_bytes(bytes([raw[0]^1])+raw[1:])
        with self.assertRaises(ValueError):
            self.verify()

    def test_extra_missing_and_linked_archive_members_refused(self):
        extra = self.history/"unexpected"
        extra.mkdir()
        with self.assertRaises(ValueError):
            self.verify()
        extra.rmdir()
        response = self.history/"001"/"response.json"
        raw = response.read_bytes()
        response.unlink()
        with self.assertRaises(ValueError):
            self.verify()
        outside = self.root/"outside.json"
        outside.write_bytes(raw)
        response.symlink_to(outside)
        with self.assertRaises((ValueError, OSError)):
            self.verify()
        response.unlink()
        response.hardlink_to(outside)
        with self.assertRaises(ValueError):
            self.verify()

    def test_scope_and_declared_interval_require_exact_pair_and_order(self):
        # Exercise scope/interval cross-checks without altering signed
        # fixture bytes. Signature mismatch is tested separately above.
        original = archive.verify
        for field, replacement in (
            ("selected_symbols", [{"symbol": "BTCUSDT", "base_asset": "ETH", "quote_asset": "USDT"}]),
            ("selected_symbols", [{"symbol": "ETHUSDT", "base_asset": "ETH", "quote_asset": "USDT"}]),
            ("selected_symbols", [{"symbol": "BTCUSDT", "base_asset": "BTC", "quote_asset": "USDT"}]*2),
            ("declared_effective_from", "2026-01-01T23:59:59Z"),
            ("declared_effective_from", "2026-01-02T00:00:00.000000001Z"),
            ("declared_capture_at", "2026-01-02T00:00:01Z"),
        ):
            def changed(args):
                result = original(args)
                if args.selection.parent.name == "001":
                    result["native_receipt"][field] = replacement
                return result
            with mock.patch.object(archive, "verify", side_effect=changed):
                with self.assertRaises(ValueError, msg=field):
                    self.verify()

    def cli(self, *extra):
        return subprocess.run([sys.executable, "-B", str(Path(evidence.__file__)),
                               "--selection", str(self.args.selection),
                               "--selection-sha256", self.args.selection_sha256,
                               "--capture", str(self.args.capture),
                               "--archives", str(self.args.archives),
                               "--verifier", str(self.args.verifier), *extra],
                              capture_output=True, check=False)

    def test_cli_private_exclusive_output_no_stdout_on_refusal(self):
        output = self.root/"report.json"
        result = self.cli("--output", str(output))
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout, output.read_bytes())
        self.assertEqual(output.stat().st_mode & 0o777, 0o600)
        self.assertEqual(json.loads(result.stdout), self.verify())
        for path in (output, self.history/"000"/"report.json", self.current/"report.json"):
            result = self.cli("--output", str(path))
            self.assertEqual(result.returncode, 1)
            self.assertEqual(result.stdout, b"")


if __name__ == "__main__":
    unittest.main()
