"""Offline tests of bounded, separately selected collection campaigns."""
from copy import deepcopy
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import qualify_alpaca_collection as collection
import review_alpaca_collection_campaign as campaign
import test_review_alpaca_observation as fixtures
import test_review_alpaca_reconnect as reconnect

SCRIPT = Path(campaign.__file__).resolve()


def single(report=None, trace=None, status=0):
    report = deepcopy(report if report is not None else fixtures.fixture())
    trace = deepcopy(trace if trace is not None else reconnect.trace())
    report["subscription_elapsed_ns"] = trace["elapsed_ns"] + 100
    return ("single", report, trace, status)


def recovered():
    return ("reconnect", reconnect.recovered(), None, 0)


def refusal(failure="limit"):
    report = fixtures.empty_report("admission_failure")
    report["stop"]["failure"] = failure
    return single(report, reconnect.trace(failure), 1)


def write(path, value):
    raw = collection.encode(value)
    path.write_bytes(raw)
    return collection.digest(raw)


class CampaignTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.records = [single(), recovered()]
        self.markers = []
        self.entries = []

    def directory(self, ordinal):
        return self.root / f"collection-{ordinal:02d}"

    def write_campaign(self):
        return write(self.root / campaign.MANIFEST, {
            "schema_version": 1, "kind": "alpaca_iex_selected_collection_campaign",
            "collections": self.entries,
        })

    def write_selection(self):
        self.markers, self.entries = [], []
        for ordinal, (mode, value, trace, status) in enumerate(self.records, 1):
            path = self.directory(ordinal)
            path.mkdir(exist_ok=True)
            # Distinguish otherwise identical independent fixture selections.
            value = deepcopy(value)
            if mode == "single":
                value["ended_at"] = f"2026-12-04T14:31:{ordinal:02d}Z"
                trace = deepcopy(trace)
                trace["elapsed_ns"] += ordinal
                value["subscription_elapsed_ns"] += ordinal
            else:
                value["ended_at"] = f"2026-12-04T14:31:{ordinal:02d}Z"
            marker = {
                "schema_version": 1, "kind": "alpaca_iex_selected_collection",
                **collection.config(mode, 2, 4, value["max_epochs"] if mode == "reconnect" else None),
                "binary_sha256": "a"*64,
                "receipt_sha256": write(path / ("observation.json" if mode == "single"
                                                else "reconnect.json"), value),
                "startup_sha256": write(path / "startup.json", trace) if trace is not None else None,
                "exit_status": status,
            }
            self.markers.append(marker)
            self.entries.append({"ordinal": ordinal,
                                 "selection_sha256": write(path / "selection.json", marker)})
        return self.write_campaign()

    def change_marker(self, ordinal, **changes):
        marker = self.markers[ordinal-1]
        marker.update(changes)
        self.entries[ordinal-1]["selection_sha256"] = write(
            self.directory(ordinal) / "selection.json", marker)
        return self.write_campaign()

    def run_campaign(self):
        return campaign.selected(self.root, self.write_selection())

    def refuse(self, expected, pattern=None):
        errors = (ValueError, OSError, TypeError, KeyError)
        if pattern:
            with self.assertRaisesRegex(errors, pattern):
                campaign.selected(self.root, expected)
        else:
            with self.assertRaises(errors):
                campaign.selected(self.root, expected)

    def test_mixed_collection_contracts(self):
        result = self.run_campaign()
        self.assertEqual(result["selected_file_count"], 6)
        self.assertTrue(result["all_selected_bytes_verified"])
        self.assertTrue(result["all_selected_contracts_verified"])
        self.assertEqual(result["selected_mode_counts"], {"single": 1, "reconnect": 1})
        self.assertEqual(result["recorded_positive_collections"], 2)
        self.assertEqual(result["recorded_epoch_count"], 3)
        self.assertEqual(result["recorded_admitted_epochs"], 3)
        self.assertEqual(result["recorded_connection_attempts"], 5)
        self.assertEqual(result["recorded_rows_including_repeats"], 9)
        self.assertEqual(result["recorded_terminal_failure_counts"], {"disconnected": 1})
        self.assertEqual(result["recorded_startup_attempt_failure_counts"],
                         {"timeout": 1, "transport": 1})
        self.assertEqual(result["distinct_selected_binary_digests"], 1)
        self.assertEqual(result["selected_requested_seconds_upper_bound"], 8)
        self.assertEqual(result["selected_requested_trade_upper_bound"], 16)
        for claim in campaign.CLAIMS:
            self.assertIs(result[claim], False)

    def test_cross_collection_identity_accounting_not_deduplication(self):
        result = self.run_campaign()
        ids = result["cross_collection_id_accounting"]
        a, b = ids["AAPL"], ids["IBM"]
        self.assertEqual(a["recorded_rows"], 7)
        self.assertEqual(a["distinct_recorded_trade_ids"], 1)
        self.assertEqual(a["repeat_rows_in_first_occurrence_collection"], 2)
        self.assertEqual(a["rows_repeating_id_from_earlier_collection"], 4)
        self.assertEqual(a["cross_collection_repeat_rows"], {
            "matching_first_normalized_record": 3,
            "differing_from_first_normalized_record": 1,
        })
        self.assertEqual(a["first_seen_to_later_collection"], [
            {"first_seen_collection": 1, "later_collection": 2,
             "repeat_rows": 4, "distinct_ids": 1},
        ])
        self.assertEqual(b["recorded_rows"], 2)
        self.assertEqual(b["distinct_recorded_trade_ids"], 1)
        self.assertEqual(b["rows_repeating_id_from_earlier_collection"], 1)
        self.assertFalse(result["deduplication_performed"])
        self.assertNotIn("V:42", json.dumps(result))

    def test_rate_refusal_and_later_admission_not_verified_recovery(self):
        self.records = [refusal(), single()]
        result = self.run_campaign()
        self.assertEqual(result["recorded_rate_or_capacity_refusal_epochs"], 1)
        self.assertEqual(result["recorded_terminal_failure_counts"], {"limit": 1})
        self.assertEqual(result["recorded_startup_attempt_failure_counts"], {"limit": 1})
        self.assertEqual(result["recorded_positive_collections"], 1)
        boundary = result["adjacent_selected_collections"][0]
        self.assertTrue(boundary["prior_rate_or_capacity_refusal"])
        self.assertTrue(boundary["next_first_epoch_admitted"])
        self.assertLess(boundary["recorded_end_to_next_subscription_wall_delta_ns"], 0)
        self.assertEqual(boundary["recorded_wall_order"], "regressed")
        self.assertFalse(result["rate_limit_recovery_verified"])
        self.assertFalse(result["recorded_wall_deltas_are_reconnect_delays"])

    def test_slow_client_stream_refusal_distinct_from_startup(self):
        report = fixtures.empty_report("stream_failure")
        report["stop"]["failure"] = "slow_client"
        self.records = [single(report, status=1), recovered()]
        result = self.run_campaign()
        self.assertEqual(result["recorded_rate_or_capacity_refusal_epochs"], 1)
        self.assertEqual(result["recorded_terminal_failure_counts"],
                         {"disconnected": 1, "slow_client": 1})
        self.assertNotIn("slow_client", result["recorded_startup_attempt_failure_counts"])

    def test_maximum_selections_and_missing_coverage(self):
        self.records = [refusal("entitlement"), refusal("authentication"),
                        refusal("limit"), refusal("slow_client")]
        result = self.run_campaign()
        self.assertEqual(result["selected_file_count"], 13)
        self.assertEqual(result["recorded_positive_collections"], 0)
        self.assertEqual(result["recorded_epoch_count"], 4)
        self.assertEqual(result["recorded_admitted_epochs"], 0)
        self.assertEqual(result["recorded_rows_including_repeats"], 0)
        self.assertEqual(result["coverage_gaps"], {
            "single_mode_not_selected": False, "reconnect_mode_not_selected": True,
            "no_positive_collection": True, "no_recorded_rate_or_capacity_refusal": False,
            "symbols_without_recorded_rows": ["AAPL", "IBM"],
        })

    def test_no_rate_refusal_is_explicit_coverage_gap(self):
        self.records = [recovered(), recovered()]
        result = self.run_campaign()
        self.assertTrue(result["coverage_gaps"]["no_recorded_rate_or_capacity_refusal"])
        self.assertTrue(result["coverage_gaps"]["single_mode_not_selected"])

    def test_same_digest_binary_is_not_execution_identity(self):
        expected = self.write_selection()
        first = campaign.selected(self.root, expected)
        self.assertEqual(first["distinct_selected_binary_digests"], 1)
        second = campaign.selected(self.root, self.change_marker(2, binary_sha256="b"*64))
        self.assertEqual(second["distinct_selected_binary_digests"], 2)
        self.assertFalse(second["binary_digest_equality_is_execution_identity"])

    def test_malformed_manifest(self):
        self.write_selection()
        original = deepcopy(self.entries)
        for entries in ([], original[:1], original*3,
                        [original[1], original[0]],
                        [original[0], {"ordinal": 2,
                                       "selection_sha256": original[0]["selection_sha256"]}],
                        [original[0], {"ordinal": True, "selection_sha256": "b"*64}],
                        [original[0], {"ordinal": 2, "selection_sha256": "B"*64}]):
            with self.subTest(entries=entries):
                self.entries = entries
                self.refuse(self.write_campaign())

    def test_strict_decoder_and_bounds(self):
        for raw in (b'{"schema_version":1,"schema_version":1}\n',
                    b'{"schema_version":1.0}\n', b'{"schema_version":NaN}\n',
                    b'{}', b'\xff\n', b' '*(campaign.MAX_MANIFEST+1)):
            with self.subTest(raw=raw[:40]):
                (self.root/campaign.MANIFEST).write_bytes(raw)
                self.refuse(collection.digest(raw))

    def test_wrong_outer_digest(self):
        self.write_selection()
        self.refuse("a"*64, "digest mismatch")
        self.refuse("INVALID", "invalid selected campaign digest")

    def test_nested_manifest_or_receipt_mutation(self):
        for name in ("selection.json", "observation.json", "startup.json"):
            with self.subTest(name=name):
                expected = self.write_selection()
                (self.directory(1)/name).write_bytes(b"{}\n")
                self.refuse(expected, "digest mismatch")

    def test_duplicate_receipt_digest_across_modes_rejected_before_review(self):
        self.write_selection()
        expected = self.change_marker(2, receipt_sha256=self.markers[0]["receipt_sha256"])
        with patch.object(collection, "check_report", side_effect=AssertionError("early review")):
            self.refuse(expected, "reused selected evidence digest")

    def test_duplicate_trace_digest_rejected(self):
        self.records = [single(), single()]
        self.write_selection()
        expected = self.change_marker(2, startup_sha256=self.markers[0]["startup_sha256"])
        self.refuse(expected, "reused selected evidence digest")

    def test_selection_manifest_cannot_be_reused_as_receipt(self):
        self.write_selection()
        expected = self.change_marker(2, receipt_sha256=self.entries[0]["selection_sha256"])
        self.refuse(expected, "reused selected evidence digest")

    def test_nested_invalid_contract_despite_valid_digest(self):
        self.write_selection()
        raw = fixtures.fixture()
        raw["count"] = 3
        digest = write(self.directory(1)/"observation.json", raw)
        self.refuse(self.change_marker(1, receipt_sha256=digest))

    def test_nested_invocation_mismatch(self):
        self.write_selection()
        self.refuse(self.change_marker(1, requested_seconds=3), "invocation and receipt differ")

    def test_missing_later_receipt_refused_before_any_review(self):
        expected = self.write_selection()
        (self.directory(2)/"reconnect.json").unlink()
        with patch.object(collection, "check_report", side_effect=AssertionError("early review")):
            self.refuse(expected)

    def test_mutation_of_earlier_receipt_after_later_review(self):
        expected = self.write_selection()
        original = collection.check_report
        path = self.directory(1)/"startup.json"

        def mutate(marker, *args):
            result = original(marker, *args)
            if marker["mode"] == "reconnect":
                path.write_bytes(path.read_bytes()+b" ")
            return result

        with patch.object(collection, "check_report", side_effect=mutate):
            self.refuse(expected, "changed")

    def test_mutation_of_later_receipt_before_review(self):
        expected = self.write_selection()
        original = collection.check_report
        path = self.directory(2)/"reconnect.json"

        def mutate(marker, *args):
            result = original(marker, *args)
            if marker["mode"] == "single":
                path.write_bytes(path.read_bytes()+b" ")
            return result

        with patch.object(collection, "check_report", side_effect=mutate):
            self.refuse(expected, "changed")

    def test_symlink_hardlink_and_fifo_refused(self):
        for kind in ("symlink", "hardlink", "fifo"):
            with self.subTest(kind=kind):
                expected = self.write_selection()
                path = self.directory(1)/"observation.json"
                moved = self.root/"moved"
                path.rename(moved)
                if kind == "symlink":
                    path.symlink_to(moved)
                elif kind == "hardlink":
                    os.link(moved, path)
                else:
                    os.mkfifo(path)
                self.refuse(expected)
                path.unlink()
                moved.unlink()

    def test_unselected_files_not_discovered(self):
        (self.root/"unselected.json").symlink_to("/nonexistent")
        expected = self.write_selection()
        (self.directory(2)/"startup.json").symlink_to("/nonexistent")
        self.assertTrue(campaign.selected(self.root, expected)["all_selected_contracts_verified"])

    def test_cli_refusal_no_partial_json(self):
        expected = self.write_selection()
        args = [sys.executable, "-B", str(SCRIPT), "--root", str(self.root), "--sha256", expected]
        good = subprocess.run(args, capture_output=True, text=True, check=True, env={})
        self.assertEqual(json.loads(good.stdout), campaign.selected(self.root, expected))
        (self.directory(2)/"reconnect.json").write_bytes(b"private text")
        bad = subprocess.run(args, capture_output=True, text=True, env={})
        self.assertEqual(bad.returncode, 1)
        self.assertEqual(bad.stdout, "")
        self.assertEqual(bad.stderr, "Alpaca selected collection campaign review refused\n")


if __name__ == "__main__":
    unittest.main()
