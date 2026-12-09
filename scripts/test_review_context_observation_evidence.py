"""Selected export/custody composition, with signed synthetic archive inputs.

The fake coverage binary checks private input handoff and returns a fixture
receipt; native arithmetic and event hashing are tested by Rust separately.
"""
import argparse
import copy
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import unittest
from unittest import mock

import canary_audit as audit
import review_context_evidence as evidence
import review_context_observation_evidence as observations
import review_context_qualification as review
import test_review_context_evidence as fixtures


class ObservationEvidenceTests(unittest.TestCase):
    def setUp(self):
        self.campaign = fixtures.EvidenceTests(
            "test_complete_replay_and_declared_partition_do_not_establish_source_truth")
        self.addCleanup(self.campaign.doCleanups)
        self.campaign.setUp()
        self.root = self.campaign.root
        self.manifest = {
            "schema_version": 2,
            "replay_sha256": "e" * 64,
            "partitions": [{"event_count": 2}, {"event_count": 0}, {"event_count": 1}],
        }
        self.manifest_raw = audit.canonical(self.manifest)
        self.events_raw = b'[{"synthetic":1},{"synthetic":2},{"synthetic":3}]'
        self.args = argparse.Namespace(
            selection=self.root / "observation-selection.json",
            evidence_selection=self.campaign.args.selection,
            capture=self.campaign.current, archives=self.campaign.history,
            archive_verifier=self.campaign.verifier,
            coverage_verifier=self.root / "coverage-verifier",
            manifest=self.root / "manifest.json", events=self.root / "events.json",
            output=None,
        )
        self.args.manifest.write_bytes(self.manifest_raw)
        self.args.events.write_bytes(self.events_raw)
        self.spec = {
            "schema_version": 1, "kind": "selected_f0403_observation_evidence",
            "evidence_selection_sha256": self.campaign.args.selection_sha256,
            "manifest_sha256": hashlib.sha256(
                observations.MANIFEST_DOMAIN + self.manifest_raw).hexdigest(),
            "events_sha256": review.digest(self.events_raw),
            "coverage_verifier_sha256": "f" * 64,
        }
        self.chosen = observations.coverage_selection(
            self.spec, self.campaign.spec, ("BTCUSDT", "BTC", "USDT"))
        self.receipt = {
            **self.chosen, "kind": "selected_spot_rule_observation_coverage",
            "replay_sha256": self.manifest["replay_sha256"],
            "event_count": 3, "empty_dataset_partitions": 1,
            **dict.fromkeys(observations.POSITIVE, True),
            **dict.fromkeys(observations.NEGATIVE, False),
        }
        self.receipt["slices"] = []
        for i, (pin, signed) in enumerate(zip(self.chosen["slices"],
                                              self.campaign.spec["historical"]["slices"])):
            declaration = json.loads(
                (self.campaign.history / f"{i:03d}" / "declaration.json").read_bytes())
            start = declaration["declared_effective_from"]
            end = declaration["declared_effective_until_exclusive"]
            self.receipt["slices"].append({
                **pin, "from": start, "until_exclusive": end,
                "first_observation_at": start,
                "last_observation_at": (
                    "2026-01-01T23:59:59.999999999Z" if i == 0 else start),
                "event_count": 2 if i == 0 else 1,
            })
            self.assertEqual(pin["declaration_sha256"], signed["declaration_sha256"])
        self.install_binary(self.receipt)

    def pin(self):
        raw = audit.canonical(self.spec)
        self.args.selection.write_bytes(raw)
        self.args.selection_sha256 = review.digest(raw)

    def install_binary(self, receipt, extra=""):
        # Assert the invocation contains only private, pinned file copies.
        source = """#!/usr/bin/env python3
import hashlib, json, os, pathlib, sys
_, selected, selected_pin, manifest, events, archives = sys.argv
root = pathlib.Path.cwd()
paths = [pathlib.Path(p) for p in (selected, manifest, events, archives)]
assert all(p.parent == root for p in paths)
assert set(os.environ) <= {'PATH', 'LC_ALL', 'LC_CTYPE'}
sha = lambda b: hashlib.sha256(b).hexdigest()
raw = paths[0].read_bytes()
assert sha(raw) == selected_pin
chosen = json.loads(raw)
assert sha(b'apexes-selected-dataset-manifest-v1\\0' + paths[1].read_bytes()) == chosen['manifest_sha256']
assert sha(paths[2].read_bytes()) == chosen['events_sha256']
for i, pin in enumerate(chosen['slices']):
    folder = paths[3] / f'{i:03d}'
    assert {p.name for p in folder.iterdir()} == {'selection.json', 'declaration.json', 'response.json'}
    assert sha((folder / 'declaration.json').read_bytes()) == pin['declaration_sha256']
    assert sha((folder / 'response.json').read_bytes()) == pin['response_sha256']
    assert json.loads((folder / 'selection.json').read_bytes())['expected_sha256'] == pin['rule_sha256']
"""
        source += "\n" + extra + "\nprint(json.dumps(" + repr(receipt) + "))\n"
        self.args.coverage_verifier.write_text(source)
        self.args.coverage_verifier.chmod(0o700)
        self.spec["coverage_verifier_sha256"] = review.digest(source.encode())
        self.pin()

    def verify(self):
        return observations.verify(self.args)

    def validate(self, candidate, custody=None):
        return observations.validate_receipt(
            candidate, self.chosen, (self.manifest["replay_sha256"], 3, 1),
            custody if custody is not None else self.campaign.verify())

    def test_combined_report_replays_real_custody_signatures_and_pinned_native_handoff(self):
        report = self.verify()
        self.assertTrue(report["same_signed_archive_partition_verified"])
        self.assertTrue(report["selected_observation_rule_coverage_verified"])
        self.assertTrue(report["selected_manifest_counts_match"])
        self.assertEqual(report["coverage"], self.receipt)
        self.assertEqual(report["evidence_review_sha256"],
                         review.digest(audit.canonical(report["evidence"])))
        self.assertEqual(report["native_coverage_selection_sha256"],
                         review.digest(audit.canonical(self.chosen)))
        self.assertEqual(report["native_coverage_receipt_sha256"],
                         review.digest(audit.canonical(self.receipt)))
        for flag in (*evidence.NEGATIVE, *observations.NEGATIVE):
            self.assertIs(report[flag], False, flag)
        self.assertNotIn(str(self.root).encode(), audit.canonical(report))
        self.assertNotIn(b"fixture-secret", audit.canonical(report))
        self.assertEqual(report, self.verify())

    def test_exact_input_and_executable_pins_are_required(self):
        for key in ("evidence_selection_sha256", "manifest_sha256",
                    "events_sha256", "coverage_verifier_sha256"):
            original = self.spec[key]
            self.spec[key] = "0" * 64
            self.pin()
            with self.assertRaises((ValueError, OSError), msg=key):
                self.verify()
            self.spec[key] = original
        self.pin()
        self.args.selection_sha256 = "0" * 64
        with self.assertRaises(ValueError):
            self.verify()

    def test_manifest_schema_count_and_capacity_are_strict(self):
        for changed in (
            {"schema_version": 1}, {"schema_version": True},
            {"replay_sha256": "not-a-hash"},
            {"partitions": []}, {"partitions": [{"event_count": True}]},
            {"partitions": [{"event_count": -1}]},
            {"partitions": [{"event_count": 0}]},
            {"partitions": [{"event_count": 1_000_000}, {"event_count": 1}]},
        ):
            raw = audit.canonical({**self.manifest, **changed})
            pin = hashlib.sha256(observations.MANIFEST_DOMAIN + raw).hexdigest()
            with self.assertRaises(ValueError, msg=changed):
                observations.selected_manifest(raw, pin)

    def test_no_scope_count_or_provenance_substitution_in_receipt(self):
        custody = self.campaign.verify()
        changes = {
            "kind": "other", "schema_version": True, "symbol": "ETHUSDT",
            "base_currency": "ETH", "quote_currency": "USD",
            "manifest_sha256": "a" * 64, "events_sha256": "a" * 64,
            "replay_sha256": "a" * 64, "event_count": 4,
            "empty_dataset_partitions": 0, "from": "2025-12-31T00:00:00Z",
            "until_exclusive": "2026-01-03T00:00:00.000000001Z",
            **dict.fromkeys(observations.POSITIVE, False),
            **dict.fromkeys(observations.NEGATIVE, True),
        }
        for field, replacement in changes.items():
            candidate = {**self.receipt, field: replacement}
            with self.assertRaises(ValueError, msg=field):
                self.validate(candidate, custody)
        candidate = {**self.receipt, "unexpected": True}
        with self.assertRaises(ValueError):
            self.validate(candidate, custody)

    def test_slice_order_identity_counts_and_nanosecond_bounds_are_checked(self):
        custody = self.campaign.verify()
        for field, replacement in (
            ("rule_sha256", "a" * 64), ("declaration_sha256", "a" * 64),
            ("response_sha256", "a" * 64), ("event_count", True),
            ("event_count", 0), ("event_count", 3),
            ("from", "2026-01-01T00:00:00.000000001Z"),
            ("until_exclusive", "2026-01-02T00:00:00.000000001Z"),
            ("first_observation_at", "2025-12-31T23:59:59.999999999Z"),
            ("last_observation_at", "2026-01-02T00:00:00Z"),
        ):
            candidate = copy.deepcopy(self.receipt)
            candidate["slices"][0][field] = replacement
            with self.assertRaises(ValueError, msg=field):
                self.validate(candidate, custody)
        candidate = copy.deepcopy(self.receipt)
        candidate["slices"].reverse()
        with self.assertRaises(ValueError):
            self.validate(candidate, custody)
        candidate = copy.deepcopy(self.receipt)
        candidate["slices"].pop()
        with self.assertRaises(ValueError):
            self.validate(candidate, custody)
        candidate = copy.deepcopy(self.receipt)
        candidate["slices"][1]["last_observation_at"] = "2026-01-02T00:00:00.000000001Z"
        with self.assertRaises(ValueError):
            self.validate(candidate, custody)

    def test_custody_result_must_agree_with_native_scope_and_archive_partition(self):
        custody = self.campaign.verify()
        for flag in ("complete_selected_evidence_package_verified",
                     "selected_historical_dual_key_signatures_verified",
                     "selected_historical_native_rule_comparisons_verified",
                     "declared_interval_partition_verified"):
            candidate = {**custody, flag: False}
            with self.assertRaises(ValueError, msg=flag):
                self.validate(self.receipt, candidate)
        for field in ("historical_rule_sha256", "archive_declaration_sha256", "response_sha256"):
            candidate = copy.deepcopy(custody)
            candidate["historical_slices"][0][field] = "a" * 64
            with self.assertRaises(ValueError, msg=field):
                self.validate(self.receipt, candidate)
        candidate = copy.deepcopy(custody)
        candidate["historical_slices"][1]["selected_spot_scope_matches"] = False
        with self.assertRaises(ValueError):
            self.validate(self.receipt, candidate)

    def test_native_failure_malformed_and_overclaim_do_not_publish(self):
        for extra in ("raise SystemExit(2)", "print('not JSON'); raise SystemExit(0)",
                      "print('x' * 65537); raise SystemExit(0)"):
            self.install_binary(self.receipt, extra)
            with self.assertRaises(ValueError):
                self.verify()
        self.install_binary({**self.receipt, "feature_closure_authorized": True})
        with self.assertRaises(ValueError):
            self.verify()

    def test_changed_signed_archive_after_custody_replay_refuses_snapshot(self):
        original = evidence.verify
        response = self.campaign.history / "001" / "response.json"
        def changed(args):
            result = original(args)
            response.write_bytes(response.read_bytes() + b" ")
            return result
        with mock.patch.object(evidence, "verify", side_effect=changed):
            with self.assertRaises(ValueError):
                self.verify()

    def test_linked_dataset_and_invalid_outer_schema_are_refused(self):
        original = self.args.events.read_bytes()
        self.args.events.unlink()
        outside = self.root / "other-events.json"
        outside.write_bytes(original)
        self.args.events.symlink_to(outside)
        with self.assertRaises((ValueError, OSError)):
            self.verify()
        self.args.events.unlink()
        self.args.events.hardlink_to(outside)
        with self.assertRaises(ValueError):
            self.verify()
        self.args.events.unlink()
        self.args.events.write_bytes(original)
        self.spec["schema_version"] = True
        self.pin()
        with self.assertRaises(ValueError):
            self.verify()

    def cli(self, *extra):
        flags = []
        for key in ("selection", "evidence_selection", "capture", "archives",
                    "archive_verifier", "coverage_verifier", "manifest", "events",
                    "selection_sha256"):
            flags.extend(("--" + key.replace("_", "-"), str(getattr(self.args, key))))
        return subprocess.run([sys.executable, "-B", observations.__file__, *flags, *extra],
                              capture_output=True, check=False)

    def test_cli_output_is_exclusive_private_and_outside_evidence(self):
        target = self.root / "combined-report.json"
        result = self.cli("--output", str(target))
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout, target.read_bytes())
        self.assertEqual(target.stat().st_mode & 0o777, 0o600)
        for path in (target, self.campaign.history / "report.json",
                     self.campaign.current / "report.json"):
            refused = self.cli("--output", str(path))
            self.assertEqual(refused.returncode, 1)
            self.assertEqual(refused.stdout, b"")
        self.assertEqual(target.read_bytes(), result.stdout)


if __name__ == "__main__":
    unittest.main()
