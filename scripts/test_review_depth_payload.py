"""Cross-language wire fixture, exact hash binding, and selected closure regressions."""
from copy import deepcopy
from datetime import date, timedelta
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import unittest
from unittest.mock import patch

import acquire_depth_evidence as acquisition
import qualify_paired_depth as paired
import review_depth_journal as journal
import review_depth_payload as payload
import test_review_depth_journal as fixtures
from test_review_depth_book import populate
from test_review_depth_journal import encode, serialize

WIRE = Path(__file__).with_name("fixtures") / "depth-payload-v1.json"
SCRIPT = Path(__file__).with_name("review_depth_payload.py")


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def independent_wire(event):
    # Fixture writer uses the explicit field order, not the review implementation.
    d = event["Depth"]
    ordered = {key: d[key] for key in ("symbol", "venue", "bids", "asks", "sequence")}
    if "source_range" in d:
        ordered["source_range"] = d["source_range"]
    ordered.update(is_snapshot=d["is_snapshot"], timestamp=d["timestamp"])
    return encode({"Depth": ordered})


def framed(rows):
    return sha(b"".join(len(row).to_bytes(8, "big") + row for row in rows))


def seal(market, rows, selection, bundle, *, across_days=False):
    populate(market, rows, selection, bundle)
    # chrono emits no fractional part for a whole second.
    bundle["events"][0]["Depth"]["timestamp"] = "2026-12-01T00:00:01Z"
    if across_days:
        for event in bundle["events"][6:]:
            event["Depth"]["timestamp"] = event["Depth"]["timestamp"].replace(
                "2026-12-01", "2026-12-03")
    scan = journal.Segments(market)
    events = bundle["events"]
    for index, event in enumerate(events):
        scan.add(index, *journal.depth(event, selection["symbol"]))
    dataset = bundle["dataset"]
    dataset["collector_receipts"]["segmentation"] = scan.finish()
    wires = [independent_wire(event) for event in events]
    offset = 0
    for row in rows:
        if row["kind"] == "intent":
            count = row["expected_count"]
            row["payload_sha256"] = sha(b"[" + b",".join(wires[offset:offset+count]) + b"]")
            offset += count
    assert offset == len(events)
    stream = {"venue": "Binance", "symbol": selection["symbol"], "kind": "depth"}
    start = date.fromisoformat(events[0]["Depth"]["timestamp"][:10])
    end = date.fromisoformat(events[-1]["Depth"]["timestamp"][:10]) + timedelta(days=1)
    partitions = []
    for index in range((end-start).days):
        day = (start+timedelta(days=index)).isoformat()
        selected = [wire for event, wire in zip(events, wires)
                    if event["Depth"]["timestamp"][:10] == day]
        partitions.append({"stream": stream, "day": day, "event_count": len(selected),
                           "sha256": framed(selected)})
    dataset["manifest"] = {
        "schema_version": 1, "definition": {
            "dataset_id": "binance-raw-" + selection["run_id"], "version": "v1",
            "source_id": selection["source_id"], "start_day": start.isoformat(),
            "end_day_exclusive": end.isoformat(), "streams": [stream]},
        "partitions": partitions, "replay_sha256": framed(wires)}
    dataset["empty_partitions"] = sum(row["event_count"] == 0 for row in partitions)


class WireTests(unittest.TestCase):
    def test_golden_wire_bytes_match_rust_serde_contract(self):
        raw = WIRE.read_bytes().rstrip(b"\n")
        events = json.loads(raw)
        self.assertEqual(b"["+b",".join(payload.canonical_event(e, "BTCUSDT") for e in events)+b"]", raw)

    def test_member_order_does_not_change_canonical_wire(self):
        for event in json.loads(WIRE.read_bytes()):
            d = event["Depth"]
            reversed_event = {"Depth": dict(reversed(list(d.items())))}
            for side in ("bids", "asks"):
                reversed_event["Depth"][side] = [dict(reversed(list(row.items()))) for row in d[side]]
            if "source_range" in d:
                reversed_event["Depth"]["source_range"] = dict(reversed(list(d["source_range"].items())))
            self.assertEqual(payload.canonical_event(event, "BTCUSDT"),
                             payload.canonical_event(reversed_event, "BTCUSDT"))

    def test_decimal_scale_preserved_and_noncanonical_forms_refused(self):
        for good in ("0", "0.00", "1.2300", "79228162514264337593543950335",
                     "0.0000000000000000000000000001"):
            self.assertEqual(payload.decimal_text(good), good)
        for bad in (None, True, 1, 1.0, "", "00", "01.2", "+1", "-0", "-1",
                    "1e2", "1.", ".1", " 1", "1\n", "١", "1."+"0"*29,
                    "79228162514264337593543950336"):
            with self.subTest(value=bad), self.assertRaises(ValueError):
                payload.decimal_text(bad)

    def test_chrono_fractional_precision_is_canonical(self):
        for good in ("2026-12-01T00:00:01Z", "2026-12-01T00:00:01.100Z",
                     "2026-12-01T00:00:01.100001Z", "2026-12-01T00:00:01.100000001Z"):
            self.assertEqual(payload.canonical_timestamp(good), good)
        for bad in ("2026-12-01T00:00:01.000Z", "2026-12-01T00:00:01.1Z",
                    "2026-12-01T00:00:01.100000Z", "2026-12-01T00:00:01.100001000Z",
                    "2026-12-01T00:00:01+00:00", "2026-12-01T00:00:01.1234567890Z"):
            with self.subTest(value=bad), self.assertRaises(ValueError):
                payload.canonical_timestamp(bad)

    def test_explicit_null_range_and_invalid_identity_refused(self):
        event = json.loads(WIRE.read_bytes())[0]
        event["Depth"]["source_range"] = None
        with self.assertRaises(ValueError):
            payload.canonical_event(event, "BTCUSDT")
        del event["Depth"]["source_range"]
        for symbol in ("", "btc", "BTC USDT", "X"*129):
            event["Depth"]["symbol"] = symbol
            with self.assertRaises(ValueError):
                payload.canonical_event(event, symbol)


class IntegrityTests(unittest.TestCase):
    def setUp(self):
        self.rows, self.selection, self.bundle = fixtures.fixture("spot")
        seal("spot", self.rows, self.selection, self.bundle, across_days=True)

    def review(self):
        return payload.recompute(self.bundle, serialize(self.rows), self.selection)

    def test_all_batches_and_empty_day_partition_bound(self):
        result = self.review()
        self.assertEqual(result["recomputed_batches"], 3)
        self.assertEqual(result["recomputed_events"], 9)
        self.assertEqual(result["recomputed_partitions"], 3)
        self.assertEqual(result["empty_partitions"], 1)
        self.assertEqual(result["replay_sha256"], self.bundle["dataset"]["manifest"]["replay_sha256"])
        self.assertLessEqual(result["min_batch_bytes"], result["max_batch_bytes"])
        self.assertGreater(result["canonical_batch_bytes"], 0)

    def test_valid_but_wrong_batch_hash_refused(self):
        self.rows[1]["payload_sha256"] = "a"*64
        with self.assertRaisesRegex(ValueError, "batch payload"):
            self.review()

    def test_scale_change_is_not_equal_payload(self):
        self.bundle["events"][1]["Depth"]["bids"][0]["price"] = "100.0"
        with self.assertRaisesRegex(ValueError, "batch payload"):
            self.review()

    def test_ordered_replay_hash_is_independently_checked(self):
        self.bundle["dataset"]["manifest"]["replay_sha256"] = "0"*64
        with self.assertRaisesRegex(ValueError, "ordered replay"):
            self.review()

    def test_partition_tampering_including_empty_hash_refused(self):
        manifest = self.bundle["dataset"]["manifest"]
        for index, key, bad in ((0, "event_count", True), (1, "sha256", "a"*64),
                                (2, "day", "2026-12-02"), (2, "event_count", 4)):
            original = manifest["partitions"][index][key]
            manifest["partitions"][index][key] = bad
            with self.subTest(index=index, key=key), self.assertRaisesRegex(ValueError, "partition"):
                self.review()
            manifest["partitions"][index][key] = original

    def test_partition_order_and_identity_are_not_caller_labels(self):
        manifest = self.bundle["dataset"]["manifest"]
        manifest["partitions"].reverse()
        with self.assertRaisesRegex(ValueError, "partition"):
            self.review()
        manifest["partitions"].reverse()
        definition = manifest["definition"]
        for key, bad in (("version", "v2"), ("dataset_id", "other"),
                         ("source_id", "other"), ("start_day", "2026-11-30"),
                         ("end_day_exclusive", "2026-12-05"), ("streams", [])):
            original = definition[key]
            definition[key] = bad
            with self.subTest(key=key), self.assertRaises(ValueError):
                self.review()
            definition[key] = original

    def test_budgets_and_strict_counts(self):
        for name, value in (("MAX_PAYLOAD_BYTES", 10), ("MAX_PARTITIONS", 2)):
            with patch.object(payload, name, value), self.assertRaises(ValueError):
                self.review()
        with patch.object(payload.book, "MAX_EVENTS", 8), self.assertRaises(ValueError):
            self.review()
        self.bundle["dataset"]["empty_partitions"] = True
        with self.assertRaisesRegex(ValueError, "empty partition"):
            self.review()


class SelectedPairTests(unittest.TestCase):
    def setUp(self):
        self.builder = fixtures.PairedTests()
        self.builder.setUp()
        self.addCleanup(self.builder.doCleanups)

    def test_pair_checks_all_payloads_without_executing_replay(self):
        self.builder.build(seal)
        with patch.object(acquisition.depth_capture_process.subprocess, "Popen") as run:
            result = payload.verify(self.builder.root, self.builder.selected)
            run.assert_not_called()
        self.assertEqual(result, payload.verify(self.builder.root, self.builder.selected))
        self.assertTrue(result["batch_payload_hashes_recomputed"])
        self.assertTrue(result["partition_hashes_recomputed"])
        self.assertTrue(result["ordered_replay_hashes_recomputed"])
        for key in ("replay_executed", "upstream_completeness_verified", "independently_attested",
                    "original_exchange_frames_verified", "deployment_authorized"):
            self.assertFalse(result[key])
        self.assertEqual([m["payload_integrity"]["recomputed_events"] for m in result["markets"]], [9, 9])

    def test_rehashing_entire_selection_does_not_hide_wrong_batch(self):
        def mutate(market, rows, selection, bundle):
            seal(market, rows, selection, bundle)
            if market == "usd_m_perpetual":
                rows[1]["payload_sha256"] = "0"*64
        self.builder.build(mutate)
        with self.assertRaisesRegex(ValueError, "batch payload"):
            payload.verify(self.builder.root, self.builder.selected)

    def test_cross_market_replacement_refused(self):
        self.builder.build(seal)
        original = payload.inspect
        def replace(bundle, raw, selection, instrument):
            result = original(bundle, raw, selection, instrument)
            if selection["market"] == "usd_m_perpetual":
                path = self.builder.root/"spot"/"qualified.json"
                replacement = path.with_name("replacement")
                replacement.write_bytes(path.read_bytes())
                os.replace(replacement, path)
            return result
        with patch.object(payload, "inspect", replace), self.assertRaises(ValueError):
            payload.verify(self.builder.root, self.builder.selected)

    def test_cli_success_and_refusal_are_deterministic_and_redacted(self):
        self.builder.build(seal)
        command = [sys.executable, "-B", str(SCRIPT), str(self.builder.root), "--sha256"]
        good = subprocess.run(command+[self.builder.selected], capture_output=True, check=True)
        self.assertEqual(json.loads(good.stdout), payload.verify(self.builder.root, self.builder.selected))
        bad = subprocess.run(command+["0"*64], capture_output=True)
        self.assertEqual(bad.returncode, 1)
        self.assertEqual(bad.stdout, b"")
        self.assertNotIn(str(self.builder.root).encode(), bad.stderr)


if __name__ == "__main__":
    unittest.main()
