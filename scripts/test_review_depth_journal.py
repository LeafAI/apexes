"""Deterministic journal accounting and paired pinned-review regressions."""
from copy import deepcopy
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import acquire_depth_evidence as acquisition
import qualify_paired_depth as paired
import review_depth_journal as audit
from test_qualify_paired_depth import instrument, RUN_ID, SECOND_RUN

SCRIPT = Path(__file__).with_name("review_depth_journal.py")
START = "2026-12-01T00:00:00Z"


def encode(value):
    return json.dumps(value, separators=(",", ":")).encode()


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def at(index):
    return f"2026-12-01T00:00:01.{index:09d}Z"


def event(index, sequence, *, first=None, previous=None):
    snapshot = first is None
    d = {"symbol": "BTCUSDT", "venue": "Binance", "bids": [], "asks": [],
         "sequence": sequence, "is_snapshot": snapshot, "timestamp": at(index)}
    if not snapshot:
        d["source_range"] = {"first": first, "last": sequence, "previous_final": previous}
    return {"Depth": d}


def events_for(market):
    def delta(i, prior):
        if market == "spot":
            return event(i, prior+2, first=prior+1)
        return event(i, prior+2, first=prior, previous=prior)
    return [event(0, None), event(1, 10), delta(2, 10), delta(3, 12),
            event(4, None), event(5, None), event(6, 20), delta(7, 20), event(8, None)]


def segmentation():
    return {"segments": [
        {"start_index": 1, "end_index_exclusive": 4, "first_observed_at": at(1),
         "last_observed_at": at(3), "snapshot_sequence": 10, "final_sequence": 14, "increments": 2},
        {"start_index": 6, "end_index_exclusive": 8, "first_observed_at": at(6),
         "last_observed_at": at(7), "snapshot_sequence": 20, "final_sequence": 22, "increments": 1},
    ], "gaps": [
        {"first_invalidation_index": 0, "end_index_exclusive": 1, "first_invalidation_at": at(0),
         "last_invalidation_at": at(0), "previous_valid_at": None, "next_snapshot_at": at(1)},
        {"first_invalidation_index": 4, "end_index_exclusive": 6, "first_invalidation_at": at(4),
         "last_invalidation_at": at(5), "previous_valid_at": at(3), "next_snapshot_at": at(6)},
        {"first_invalidation_index": 8, "end_index_exclusive": 9, "first_invalidation_at": at(8),
         "last_invalidation_at": at(8), "previous_valid_at": at(7), "next_snapshot_at": None},
    ]}


def fixture(market):
    run = RUN_ID if market == "spot" else SECOND_RUN
    events = events_for(market)
    selection = {"market": market, "run_id": run, "symbol": "BTCUSDT", "event_count": len(events),
                 "schema_version": 1, "source_id": f"binance-raw:{market}:{run}",
                 "upstream_completeness_verified": False, "independently_attested": False}
    records = [{"kind": "header", "schema_version": 1, "run_id": run, "symbol": "BTCUSDT",
                "market": market, "started_at": START}]
    for index, (count, invalidations) in enumerate(((3, 1), (3, 2), (3, 1))):
        records.extend([{"kind": "intent", "batch_index": index, "expected_count": count,
                         "payload_sha256": "a"*64, "invalidations": invalidations},
                        {"kind": "commit", "batch_index": index}])
    records.append({"kind": "terminal", "stopped": True, "reason": None, "committed_batches": 3})
    raw = serialize(records)
    report = {"source_id": selection["source_id"], "run_id": run, "symbol": "BTCUSDT",
              "market": market, "event_count": len(events), "journal_sha256": digest(raw),
              "started_at": START, "committed_batches": 3, "invalidations": 4,
              "segmentation": segmentation(), "independently_attested": False,
              "upstream_completeness_verified": False}
    dataset = {"event_count": len(events), "collector_receipts": report,
               "manifest": {"definition": {"dataset_id": f"binance-raw-{run}",
                                           "source_id": selection["source_id"]}},
               "upstream_completeness_verified": False}
    bundle = {"qualification_method": "direct_click_house_read", "journal": raw.decode(),
              "dataset": dataset, "events": events}
    return records, selection, bundle


def serialize(records):
    return b"".join(encode(row)+b"\n" for row in records)


class JournalTests(unittest.TestCase):
    def setUp(self):
        self.rows, self.selection, self.bundle = fixture("spot")

    def test_ordered_accounting_for_both_markets(self):
        for market in paired.MARKETS:
            rows, selection, bundle = fixture(market)
            result = audit.inspect(bundle, serialize(rows), selection)
            self.assertEqual(result, {"committed_batches": 3, "event_count": 9, "invalidations": 4,
                                      "segment_count": 2, "gap_count": 3,
                                      "first_observed_at": at(0), "last_observed_at": at(8)})

    def test_nanos_preserve_order_and_reject_non_utc(self):
        self.assertEqual(audit.timestamp(at(2))-audit.timestamp(at(1)), 1)
        self.assertEqual(audit.timestamp("2026-12-01T00:00:01.1Z"),
                         audit.timestamp("2026-12-01T00:00:01.100000000Z"))
        for value in (None, "2026-12-01T00:00:01", "2026-12-01T00:00:01+00:00",
                      "2026-12-01T00:00:01.1234567890Z", "2026-13-01T00:00:01Z"):
            with self.subTest(value=value), self.assertRaises(ValueError):
                audit.timestamp(value)

    def test_header_and_terminal_identity(self):
        for index, key, val in ((0, "schema_version", True), (0, "run_id", SECOND_RUN),
                                (0, "symbol", "ETHUSDT"), (0, "market", "usd_m_perpetual"),
                                (-1, "stopped", False), (-1, "stopped", 1),
                                (-1, "reason", "interrupted"), (-1, "committed_batches", 2),
                                (-1, "committed_batches", True)):
            rows = deepcopy(self.rows)
            rows[index][key] = val
            with self.subTest(key=key, value=val), self.assertRaises(ValueError):
                audit.journal(serialize(rows), self.selection)

    def test_intent_and_commit_contract(self):
        for index, key, val in ((1, "batch_index", 1), (1, "batch_index", False),
                                (1, "expected_count", 0), (1, "expected_count", 65),
                                (1, "expected_count", True), (1, "invalidations", 4),
                                (1, "invalidations", False), (1, "payload_sha256", "A"*64),
                                (2, "batch_index", 1), (2, "kind", "intent"),
                                (2, "unexpected", 0)):
            rows = deepcopy(self.rows)
            rows[index][key] = val
            with self.subTest(key=key, value=val), self.assertRaises(ValueError):
                audit.journal(serialize(rows), self.selection)

    def test_incomplete_and_extra_records(self):
        for rows in (self.rows[:-1], self.rows+[self.rows[-1]], self.rows[:2]+self.rows[3:],
                     self.rows[:1]+[dict(self.rows[-1], committed_batches=0)]):
            with self.assertRaises(ValueError):
                audit.journal(serialize(rows), self.selection)

    def test_bounds_and_json_rejection(self):
        raw = serialize(self.rows)
        for invalid in (b"", raw[:-1], raw+b"\n", b" "*4097+b"\n",
                        raw.replace(b'"schema_version":1', b'"schema_version":1,"schema_version":1'),
                        raw.replace(b'"expected_count":3', b'"expected_count":NaN')):
            with self.subTest(raw=invalid[:100]), self.assertRaises((ValueError, acquisition.AcquisitionError)):
                audit.journal(invalid, self.selection)
        with patch.object(audit, "MAX_BATCHES", 2), self.assertRaises(ValueError):
            audit.journal(raw, self.selection)

    def test_batch_counts_cannot_be_reallocated(self):
        # Total still nine, but the changed batch boundary and declared
        # invalidation counts no longer match the selected events.
        self.rows[1]["expected_count"] = 5
        self.rows[3]["expected_count"] = 1
        self.rows[3]["invalidations"] = 1
        with self.assertRaises(ValueError):
            audit.inspect(self.bundle, serialize(self.rows), self.selection)

    def test_declared_aggregates_are_recomputed_not_trusted(self):
        for key, val in (("started_at", at(1)), ("invalidations", 3), ("committed_batches", True),
                         ("segmentation", {"segments": [], "gaps": []})):
            bundle = deepcopy(self.bundle)
            bundle["dataset"]["collector_receipts"][key] = val
            with self.subTest(key=key), self.assertRaises(ValueError):
                audit.inspect(bundle, serialize(self.rows), self.selection)

    def test_segment_fields_are_strictly_typed_and_exact(self):
        for key, val in (("increments", True), ("final_sequence", 15),
                         ("end_index_exclusive", 5), ("last_observed_at", at(4))):
            bundle = deepcopy(self.bundle)
            bundle["dataset"]["collector_receipts"]["segmentation"]["segments"][0][key] = val
            with self.assertRaises(ValueError):
                audit.inspect(bundle, serialize(self.rows), self.selection)
        self.bundle["dataset"]["collector_receipts"]["segmentation"]["gaps"][1]["next_snapshot_at"] = None
        with self.assertRaises(ValueError):
            audit.inspect(self.bundle, serialize(self.rows), self.selection)

    def test_market_native_links_and_nanos(self):
        for market in paired.MARKETS:
            rows, selection, bundle = fixture(market)
            for index, key, val in ((2, "first", 13), (2, "last", 10), (3, "previous_final", 1)):
                wrong = deepcopy(bundle)
                wrong["events"][index]["Depth"]["source_range"][key] = val
                with self.subTest(market=market, key=key), self.assertRaises(ValueError):
                    audit.inspect(wrong, serialize(rows), selection)
            bundle["events"][3]["Depth"]["timestamp"] = at(1)
            with self.assertRaisesRegex(ValueError, "regressed"):
                audit.inspect(bundle, serialize(rows), selection)

    def test_no_segment_without_advancing_bridge(self):
        for index, wrong in ((2, event(2, 11)), (2, event(2, None)),
                             (1, event(1, 11, first=11)), (7, event(7, None))):
            bundle = deepcopy(self.bundle)
            bundle["events"][index] = wrong
            with self.assertRaises(ValueError):
                audit.inspect(bundle, serialize(self.rows), self.selection)

    def test_wrong_event_shape_and_identity(self):
        for key, val in (("symbol", "ETHUSDT"), ("venue", "Okx"), ("is_snapshot", 1),
                         ("sequence", True), ("bids", {}), ("timestamp", "bad")):
            wrong = deepcopy(self.bundle)
            wrong["events"][2]["Depth"][key] = val
            with self.subTest(key=key), self.assertRaises(ValueError):
                audit.inspect(wrong, serialize(self.rows), self.selection)


class PairedTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)/"pair"
        self.root.mkdir()
        self.build()

    def build(self, mutate=None):
        entries = []
        for market in paired.MARKETS:
            rows, selection, bundle = fixture(market)
            if mutate:
                mutate(market, rows, selection, bundle)
            raw = serialize(rows)
            bundle["journal"] = raw.decode()
            bundle["dataset"]["collector_receipts"]["journal_sha256"] = digest(raw)
            path = self.root/market
            path.mkdir(exist_ok=True)
            (path/"receipts").mkdir(exist_ok=True)
            journal_path = f"receipts/{selection['run_id']}.jsonl"
            artifacts = {
                journal_path: raw,
                "completion.json": encode({"run_id": selection["run_id"],
                    "receipt_path": f"/original/{journal_path}", "stop_reason": "duration_elapsed",
                    "upstream_completeness_verified": False}),
                "instrument.json": encode(instrument(market)),
                "qualified.json": encode(bundle),
                "replay.json": encode({"dataset": bundle["dataset"],
                    "declared_qualification_method": "direct_click_house_read",
                    "events_observed": selection["event_count"], "fills": 0,
                    "independently_attested": False, "simulated_depth": {"sequence": "verified_ranges"}}),
            }
            for name, data in artifacts.items():
                (path/name).write_bytes(data)
            selection["sha256"] = {name: digest(data) for name, data in artifacts.items()}
            raw_selection = encode(selection)
            (path/"selection.json").write_bytes(raw_selection)
            entries.append({"market": market, "run_id": selection["run_id"],
                            "event_count": selection["event_count"], "selection_sha256": digest(raw_selection)})
        raw = encode(paired.make_pair("BTCUSDT", 30, entries))
        (self.root/paired.PAIR_NAME).write_bytes(raw)
        self.selected = digest(raw)

    def test_exact_selected_pair_and_deterministic_report(self):
        with patch.object(acquisition.depth_capture_process.subprocess, "Popen") as run:
            result = audit.verify(self.root, self.selected)
            run.assert_not_called()
        self.assertEqual(result, audit.verify(self.root, self.selected))
        self.assertEqual([m["market"] for m in result["markets"]], list(paired.MARKETS))
        self.assertTrue(result["recorded_segmentation_verified"])
        self.assertFalse(result["batch_payload_hashes_recomputed"])
        self.assertFalse(result["replay_executed"])
        self.assertFalse(result["upstream_completeness_verified"])

    def test_consistent_rehash_not_enough_to_hide_wrong_segment(self):
        def mutate(market, rows, selection, bundle):
            if market == "usd_m_perpetual":
                bundle["dataset"]["collector_receipts"]["segmentation"]["segments"][0]["increments"] = 3
        self.build(mutate)
        self.assertTrue(paired.verify_pair(self.root, self.selected)["retained_contract_verified"])
        with self.assertRaises(ValueError):
            audit.verify(self.root, self.selected)

    def test_cross_market_late_replacement_refused(self):
        original = audit.inspect
        def mutate(bundle, raw, selection):
            result = original(bundle, raw, selection)
            if selection["market"] == "usd_m_perpetual":
                path = self.root/"spot"/"replay.json"
                replacement = self.root/"swap"
                replacement.write_bytes(path.read_bytes())
                os.replace(replacement, path)
            return result
        with patch.object(audit, "inspect", mutate), self.assertRaises(ValueError):
            audit.verify(self.root, self.selected)

    def test_cli_redacted_and_no_positive_report_on_failure(self):
        cmd = [sys.executable, "-B", str(SCRIPT), str(self.root), "--sha256", self.selected]
        success = subprocess.run(cmd, capture_output=True, text=True, timeout=5)
        self.assertEqual(success.returncode, 0, success.stderr)
        self.assertEqual(json.loads(success.stdout), audit.verify(self.root, self.selected))
        cmd[-1] = "0"*64
        refused = subprocess.run(cmd, capture_output=True, text=True, timeout=5)
        self.assertEqual(refused.returncode, 1)
        self.assertEqual(refused.stdout, "")
        self.assertNotIn(str(self.root), refused.stderr)


if __name__ == "__main__":
    unittest.main()
