"""Selected-price diagnostics: exact units, boundaries, and refused evidence."""
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import eastmoney_observation_receipt as evidence
import probe_eastmoney_quotes as probe
import qualify_eastmoney_sustained as sustained
import review_eastmoney_prices as prices
from test_qualify_eastmoney_sustained import BASE, scenario, http
from test_review_eastmoney_campaign import shifted_window, sha, serialize


def item(stamp=BASE, sample=0, **fields):
    data = {"f43": 1001, "f44": 1010, "f45": 990, "f46": 1000,
            "f57": "600000", "f59": 2, "f60": 999, "f86": stamp}
    data.update(fields)
    return {"sample": sample, "received": stamp+1, "data": data,
            "units": prices.price_units(data), "date_bucket": prices.date_bucket(stamp),
            "body_sha256": "a"*64}


def changed_window(offset=0, sequence=None, changes=None):
    value = json.loads(shifted_window(offset, sequence=sequence))
    for row in value["records"]:
        if row["outcome"] != "success":
            continue
        data = probe.parse(evidence.decode_body(row), row["scope"],
                           row["received_unix_seconds"], candidate_fields=False)
        data.update((changes or {}).get((row["scope"], row["sample"]), {}))
        row.update(evidence.record(row["scope"], row["sample"],
                                   serialize({"rc": 0, "data": data}),
                                   row["received_unix_seconds"], row["started_monotonic_seconds"],
                                   row["ended_monotonic_seconds"]))
    sustained.validate(value)
    return sustained.canonical(value)


class UnitTests(unittest.TestCase):
    def test_exact_integer_normalization_across_full_scale(self):
        self.assertEqual(prices.decimal_text(prices.price_units(item()["data"])["last"]), "10.01")
        for scale, expected in [(0, "9223372036854775807"),
                                (28, "0.0000000009223372036854775807")]:
            data = item()["data"]
            data.update(f59=scale, f43=2**63-1)
            self.assertEqual(prices.decimal_text(prices.price_units(data)["last"]), expected)
        self.assertEqual(prices.decimal_text(-1), "-0."+"0"*27+"1")
        self.assertEqual(prices.decimal_text(0), "0")
        self.assertEqual(prices.decimal_text(prices.UNIT), "1")

    def test_scale_and_raw_bounds(self):
        for key, wrong in [("f59", True), ("f59", 29), ("f59", -1),
                           ("f43", True), ("f43", 0), ("f43", 2**63)]:
            data = item()["data"]
            data[key] = wrong
            with self.subTest(key=key, wrong=wrong), self.assertRaises(ValueError):
                prices.price_units(data)

    def test_utc_plus_8_boundary_without_calendar_inference(self):
        midnight = 20000*86400-8*3600
        self.assertEqual(prices.date_bucket(midnight-1), 19999)
        self.assertEqual(prices.date_bucket(midnight), 20000)
        row = prices.compare(item(midnight-1), item(midnight, f43=1002), failed_attempts=0)
        self.assertEqual(row["comparison_class"], "different_date_advanced")
        self.assertIsNone(row["normalized_price_deltas"])
        self.assertIsNone(row["flags"]["opening_price_changed"])

    def test_same_date_directions_and_extrema_flags(self):
        row = prices.compare(item(), item(BASE+6, 1, f43=1002, f44=1009,
                                         f45=991, f46=1003, f60=998), failed_attempts=0)
        self.assertEqual(row["last_price_direction"], "up")
        self.assertEqual(row["normalized_price_deltas"],
                         {"last": "0.01", "high": "-0.01", "low": "0.01",
                          "open": "0.03", "previous_close": "-0.01"})
        for flag in ("high_decreased", "low_increased", "opening_price_changed",
                     "previous_close_changed"):
            self.assertTrue(row["flags"][flag])
        self.assertFalse(row["flags"]["scale_changed"])

    def test_equivalent_rescaling_is_not_price_movement(self):
        before = item()
        fields = {key: before["data"][key]*10 for key in prices.FIELDS.values()}
        after = item(BASE+6, 1, f59=3, **fields)
        row = prices.compare(before, after, failed_attempts=0)
        self.assertTrue(row["flags"]["scale_changed"])
        self.assertFalse(row["flags"]["normalized_price_changed"])
        self.assertEqual(row["last_price_direction"], "unchanged")
        self.assertEqual(set(row["normalized_price_deltas"].values()), {"0"})

    def test_equal_timestamp_duplicate_conflict_and_regression(self):
        for after, relation in [(item(), "duplicate"), (item(f43=1002), "conflicting"),
                                (item(BASE-1), "regressed")]:
            row = prices.compare(item(), after, between_windows=True)
            self.assertEqual(row["relation"], relation)
            self.assertIsNone(row["normalized_price_deltas"])
            self.assertIsNone(row["last_price_direction"])
            self.assertIsNone(row["intervening_recorded_failed_attempts"])
            self.assertIsNone(row["flags"]["high_decreased"])

    def test_gap_bounds(self):
        for kw in ({}, {"failed_attempts": True}, {"failed_attempts": -1},
                   {"failed_attempts": 5}, {"between_windows": True, "failed_attempts": 0}):
            with self.subTest(kw=kw), self.assertRaises(ValueError):
                prices.compare(item(), item(BASE+1), **kw)

    def test_smallest_nonzero_delta_is_retained(self):
        previous = item(f59=28)
        current = item(BASE+1, f59=28, f43=1002)
        result = prices.compare(previous, current, failed_attempts=0)
        self.assertEqual(result["normalized_price_deltas"]["last"], "0."+"0"*27+"1")
        counts = prices.Counts()
        counts.add(result)
        self.assertEqual(counts.report()["sum_selected_same_date_last_price_deltas"],
                         "0."+"0"*27+"1")


class CampaignTests(unittest.TestCase):
    def selected(self, root, windows):
        entries = []
        for i, raw in enumerate(windows):
            path = root / f"w{i}.json"
            path.write_bytes(raw)
            entries.append({"file": path.name, "sha256": sha(raw)})
        manifest = root / "campaign.json"
        raw = serialize({"schema_version": 1, "windows": entries})
        manifest.write_bytes(raw)
        return manifest, sha(raw)

    def run_review(self, windows):
        with tempfile.TemporaryDirectory() as directory:
            manifest, selected = self.selected(Path(directory), windows)
            return prices.review(manifest, selected)

    def test_separate_within_and_between_totals(self):
        result = self.run_review([shifted_window(), shifted_window(80)])
        self.assertEqual(result["window_count"], 2)
        for scope in probe.SCOPES:
            totals = result["scopes"][scope]
            self.assertEqual(totals["within_window"]["transitions"], 10)
            self.assertEqual(totals["between_windows"]["transitions"], 1)
            self.assertEqual(totals["within_window"]["last_price_directions"]["unchanged"], 10)
            self.assertIsNone(result["windows"][0]["scopes"][scope]["boundary_from_previous_window"])
            edge = result["windows"][1]["scopes"][scope]["boundary_from_previous_window"]
            self.assertTrue(edge["between_windows"])
            self.assertIsNone(edge["intervening_recorded_failed_attempts"])
        for claim in ("exchange_session_verified", "corporate_action_verified",
                      "continuous_coverage_verified", "live_source_authenticated",
                      "executable_quote_qualified", "market_event_qualified",
                      "reconnect_qualified", "deployment_authorized"):
            self.assertIs(result[claim], False)

    def test_failure_gaps_and_duplicate_source_do_not_create_price_ticks(self):
        raw = shifted_window(sequence=[1, http(502), 13, 13, TimeoutError("fixture"), 31])
        result = self.run_review([raw, shifted_window(80)])
        for scope in probe.SCOPES:
            detail = result["windows"][0]["scopes"][scope]
            self.assertEqual(detail["successful_responses"], 4)
            self.assertEqual(detail["totals"]["transitions_with_recorded_failures"], 2)
            self.assertEqual(detail["totals"]["source_relations"]["duplicate"], 1)
            self.assertIsNone(detail["transitions"][1]["last_price_direction"])
            self.assertEqual([t["intervening_recorded_failed_attempts"] for t in detail["transitions"]],
                             [1, 0, 1])

    def test_selected_anomalies_reported_not_mislabeled_as_gate_failure(self):
        scope = probe.SCOPES[0]
        raw = changed_window(changes={(scope, 1): {"f43": 1002, "f44": 1009,
                                                   "f45": 991, "f46": 1003, "f60": 998}})
        report = self.run_review([raw, shifted_window(80)])
        detail = report["windows"][0]["scopes"][scope]
        self.assertTrue(detail["transitions"][0]["flags"]["high_decreased"])
        self.assertEqual(detail["totals"]["last_price_directions"]["up"], 1)
        self.assertEqual(detail["totals"]["last_price_directions"]["down"], 1)
        self.assertEqual(report["scopes"][probe.SCOPES[1]]["within_window"]["flag_counts"]
                         ["normalized_price_changed"], 0)

    def test_cross_window_conflict_and_regression_remain_visible(self):
        for kind in ("duplicate", "conflicting", "regressed"):
            with self.subTest(kind=kind):
                result = self.run_review([shifted_window(), shifted_window(69, edge=kind)])
                for scope in probe.SCOPES:
                    row = result["windows"][1]["scopes"][scope]["boundary_from_previous_window"]
                    self.assertEqual(row["relation"], kind)
                    self.assertIsNone(row["normalized_price_deltas"])
                    self.assertEqual(result["scopes"][scope]["between_windows"]["source_relations"]
                                     [kind], 1)

    def test_selected_receipt_digest_mismatch(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            manifest, selected = self.selected(root, [shifted_window(), shifted_window(80)])
            (root/"w1.json").write_bytes(shifted_window(90))
            with self.assertRaises(ValueError):
                prices.review(manifest, selected)

    def test_reversed_windows_refused(self):
        with self.assertRaises(ValueError):
            self.run_review([shifted_window(80), shifted_window()])

    def test_noncanonical_or_duplicate_json_refused(self):
        for raw in (shifted_window()+b" ", b'{"a":1,"a":2}'):
            with self.subTest(raw=raw[:16]), self.assertRaises(ValueError):
                self.run_review([raw, shifted_window(80)])

    def test_no_network_during_review(self):
        with patch.object(probe, "fetch", side_effect=AssertionError("network")):
            self.run_review([shifted_window(), shifted_window(80)])

    def test_manifest_symlink_refused(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            manifest, selected = self.selected(root, [shifted_window(), shifted_window(80)])
            path = root/"w1.json"
            path.rename(root/"other.json")
            path.symlink_to(root/"other.json")
            with self.assertRaises((ValueError, OSError)):
                prices.review(manifest, selected)


if __name__ == "__main__":
    unittest.main()
