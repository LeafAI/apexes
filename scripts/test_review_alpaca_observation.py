"""Exact offline reconstruction of bounded IEX observation reports."""
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import review_alpaca_observation as review

T1 = "2026-12-04T14:30:16.845580544Z"
T2 = "2026-12-04T14:30:16.845580545Z"
T3 = "2026-12-04T14:30:17Z"
WALL = "2026-12-04T14:31:00Z"


def scope(venue, timestamps):
    return {"listing_venue": venue, "count": len(timestamps),
            "first_source_time": timestamps[0] if timestamps else None,
            "last_source_time": timestamps[-1] if timestamps else None,
            "min_source_time": min(timestamps, key=review.timestamp) if timestamps else None,
            "max_source_time": max(timestamps, key=review.timestamp) if timestamps else None,
            "source_time_regressions": sum(review.timestamp(b)<review.timestamp(a)
                                           for a,b in zip(timestamps,timestamps[1:]))}


def trade(ordinal, symbol, stamp, ident=42, price="172.60000000000000000001", quantity="100"):
    return {"ordinal": ordinal, "observed_elapsed_ns": ordinal*100,
            "trade": {"symbol": symbol, "venue": "Nasdaq" if symbol=="AAPL" else "Nyse",
                      "price": price, "quantity": quantity, "side": None,
                      "trade_id": f"V:{ident}", "timestamp": stamp}}


def fixture():
    return {"schema_version": 1, "kind": "alpaca_iex_normalized_observation",
            "feed": "iex", "source_exchange": "V",
            "scope": {"AAPL": scope("Nasdaq", [T2,T2,T1]),
                      "IBM": scope("Nyse", [T3])},
            "requested_seconds": 2, "requested_max_trades": 4,
            "subscription_started_at": WALL, "subscription_elapsed_ns": 50,
            "observation_started_at": WALL, "observation_elapsed_ns": 500,
            "ended_at": WALL, "stop": {"reason": "count_limit"},
            "observed_all_symbols": True, "count": 4,
            "trades": [trade(1,"AAPL",T2), trade(2,"IBM",T3),
                       trade(3,"AAPL",T2), trade(4,"AAPL",T1)],
            **{claim: False for claim in review.CLAIMS}}


def empty_report(reason):
    value = fixture()
    value.update(count=0, trades=[], observed_all_symbols=False,
                 scope={"AAPL": scope("Nasdaq", []), "IBM": scope("Nyse", [])},
                 stop={"reason": reason})
    if reason == "admission_failure":
        value.update(observation_started_at=None, observation_elapsed_ns=0)
        value["stop"]["failure"] = "entitlement"
    elif reason == "stream_failure":
        value["stop"]["failure"] = "correction"
    elif reason == "duration_limit":
        value["observation_elapsed_ns"] = 2_000_000_000
    return value


class ScalarTests(unittest.TestCase):
    def test_nanosecond_timestamps_and_fraction_lengths(self):
        self.assertEqual(review.timestamp(T2)-review.timestamp(T1), 1)
        self.assertEqual(review.timestamp("1970-01-01T00:00:01.123456Z"), 1_123_456_000)
        self.assertEqual(review.timestamp("1970-01-01T00:00:01.123Z"), 1_123_000_000)
        for bad in ("2026-02-30T14:00:00Z", "2026-12-04T14:30:60Z",
                    "2026-12-04T14:30:00+00:00", "2026-12-04T14:30:00.1Z",
                    "2026-12-04T14:30:00.1234567890Z", 123, None):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                review.timestamp(bad)
        with self.assertRaises(ValueError):
            review.timestamp("1970-01-01T00:00:00Z", positive=True)

    def test_decimal_native_bounds_and_exact_smallest_units(self):
        for value in ("172.60000000000000000001", "0."+"0"*27+"1", str(2**96-1)):
            self.assertEqual(review.display_units(review.decimal_units(value)), value)
        for value in ("0", "-1", "1e2", "1.", ".1", "01", str(2**96), "0."+"0"*28+"1", 1, True):
            with self.subTest(value=value), self.assertRaises(ValueError):
                review.decimal_units(value)
        self.assertEqual(review.decimal_units(str(2**64-1), shares=True), 2**64-1)
        for value in ("1.0", "0.1", str(2**64)):
            with self.assertRaises(ValueError):
                review.decimal_units(value, shares=True)


class ReportTests(unittest.TestCase):
    def reject(self, path, value, status=0):
        report = fixture()
        target = report
        for key in path[:-1]:
            target = target[key]
        target[path[-1]] = value
        with self.assertRaises(ValueError):
            review.review(report, status)

    def test_reconstruction_preserves_repeats_and_symbol_identity(self):
        result = review.review(fixture(), 0)
        a = result["scopes"]["AAPL"]
        b = result["scopes"]["IBM"]
        self.assertEqual(a["count"], 3)
        self.assertEqual(a["source_time_regressions"], 1)
        self.assertEqual(a["equal_source_time_transitions"], 1)
        self.assertEqual(a["first_source_unix_ns"]-a["minimum_source_unix_ns"], 1)
        self.assertEqual(a["repeated_trade_ids"], 2)
        self.assertEqual(a["repeated_ids_matching_first_normalized_observation"], 1)
        self.assertEqual(a["repeated_ids_differing_from_first_normalized_observation"], 1)
        self.assertEqual(a["sum_recorded_shares_including_repeats"], 300)
        self.assertEqual(b["repeated_trade_ids"], 0)
        self.assertEqual(a["minimum_normalized_price"], "172.60000000000000000001")
        self.assertTrue(result["recorded_normal_limit_and_all_symbols"])
        for claim in review.CLAIMS:
            self.assertIs(result[claim], False)

    def test_normalized_decimal_equivalence_not_guessed_deduplication(self):
        value = fixture()
        value["trades"][0]["trade"]["price"] = "1.00"
        value["trades"][2]["trade"]["price"] = "1"
        result = review.review(value, 0)["scopes"]["AAPL"]
        self.assertEqual(result["repeated_ids_matching_first_normalized_observation"], 1)
        self.assertEqual(result["minimum_normalized_price"], "1")
        self.assertEqual(result["count"], 3)

    def test_report_role_and_all_claims(self):
        for path, value in [(("schema_version",), True), (("kind",), "other"),
                            (("feed",), "sip"), (("source_exchange",), "A"),
                            (("count",), True), (("requested_seconds",), 601),
                            (("requested_max_trades",), 10001), (("observed_all_symbols",), 1)]:
            with self.subTest(path=path):
                self.reject(path, value)
        for claim in review.CLAIMS:
            self.reject((claim,), True)

    def test_ordinal_and_elapsed_order(self):
        for path, value in [(("trades",1,"ordinal"), 3), (("trades",1,"observed_elapsed_ns"), 99),
                            (("trades",3,"observed_elapsed_ns"), 501),
                            (("trades",0,"observed_elapsed_ns"), True)]:
            self.reject(path, value)

    def test_trade_scope_and_exact_wire_normalized_fields(self):
        for key, value in [("symbol","OTHER"),("venue","Nyse"),("side","Buy"),
                           ("trade_id","A:1"),("trade_id","V:01"),
                           ("trade_id","V:18446744073709551616"),("price",1.5),
                           ("quantity","100.0"),("timestamp","1970-01-01T00:00:00Z")]:
            with self.subTest(key=key,value=value):
                self.reject(("trades",0,"trade",key),value)

    def test_scope_summary_recomputed(self):
        for key, value in [("count",2),("source_time_regressions",0),
                           ("first_source_time",T1),("last_source_time",T2),
                           ("min_source_time",T2),("max_source_time",T1)]:
            self.reject(("scope","AAPL",key),value)
        self.reject(("scope",), {})
        self.reject(("scope",), {"aapl": scope("Nasdaq", [])})

    def test_explicit_exit_status(self):
        with self.assertRaises(ValueError):
            review.review(fixture(), 1)
        with self.assertRaises(ValueError):
            review.review(fixture(), True)
        with self.assertRaises(ValueError):
            review.review(fixture(), 137)

    def test_negative_evidence_all_stop_kinds(self):
        for reason in ("admission_failure","stream_failure","unexpected_eof","duration_limit"):
            with self.subTest(reason=reason):
                value = empty_report(reason)
                result = review.review(value, 1)
                self.assertFalse(result["recorded_normal_limit_and_all_symbols"])
                self.assertEqual(result["count"], 0)
                with self.assertRaises(ValueError):
                    review.review(value, 0)

    def test_partial_scope_count_limit_is_negative(self):
        value = fixture()
        value["trades"].pop(1)
        for i, row in enumerate(value["trades"], 1):
            row["ordinal"] = i
        value.update(requested_max_trades=3, count=3, observed_all_symbols=False)
        value["scope"]["IBM"] = scope("Nyse", [])
        self.assertFalse(review.review(value, 1)["recorded_normal_limit_and_all_symbols"])
        with self.assertRaises(ValueError):
            review.review(value, 0)

    def test_normal_duration_limit_with_all_symbols(self):
        value = fixture()
        value.update(requested_max_trades=5, observation_elapsed_ns=2_000_000_000,
                     stop={"reason":"duration_limit"})
        self.assertTrue(review.review(value, 0)["recorded_normal_limit_and_all_symbols"])
        value["observation_elapsed_ns"] -= 1
        with self.assertRaises(ValueError):
            review.review(value, 0)

    def test_impossible_stop_combinations(self):
        self.reject(("stop",), {"reason":"stream_failure","failure":"arbitrary upstream text"})
        self.reject(("stop",), {"reason":"stream_failure","failure":"correction"})
        self.reject(("stop",), {"reason":"unexpected_eof"})
        self.reject(("stop",), {"reason":"admission_failure","failure":"entitlement"})
        self.reject(("observation_started_at",), None)
        self.reject(("requested_max_trades",), 5)
        value = empty_report("admission_failure")
        value["observation_elapsed_ns"] = 1
        with self.assertRaises(ValueError):
            review.review(value, 1)

    def test_wall_clock_regression_diagnostic_only(self):
        value = fixture()
        value["ended_at"] = "2026-12-04T14:30:59Z"
        self.assertEqual(review.review(value,0)["recorded_total_wall_delta_ns"], -1_000_000_000)

    def test_unknown_nested_fields_rejected(self):
        value = fixture()
        value["trades"][0]["trade"]["extra"] = "unexpected"
        with self.assertRaises(ValueError):
            review.review(value,0)


class SelectedTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        self.path = self.root/"observation.json"

    def write(self, data):
        self.path.write_bytes(data)
        return hashlib.sha256(data).hexdigest()

    def test_selected_exact_bytes_and_exit(self):
        data = json.dumps(fixture()).encode()+b"\n"
        digest = self.write(data)
        result = review.selected(self.root,digest,0)
        self.assertEqual(result["receipt_sha256"],digest)
        self.assertTrue(result["selected_receipt_bytes_verified"])
        self.assertFalse(result["exit_status_authenticated"])
        self.path.write_bytes(data+b"\n")
        with self.assertRaises(ValueError):
            review.selected(self.root,digest,0)

    def test_incomplete_duplicate_and_nonfinite_json_refused(self):
        for data in (b"{}", b'{"x":1,"x":2}\n', b'{"x":NaN}\n', b'{"x":1.0}\n', b"\xff\n"):
            with self.subTest(data=data), self.assertRaises(ValueError):
                review.selected(self.root,self.write(data),0)

    def test_hardlink_and_symlink_refused(self):
        data = json.dumps(fixture()).encode()+b"\n"
        digest = self.write(data)
        other = self.root/"other.json"
        self.path.rename(other)
        self.path.symlink_to(other)
        with self.assertRaises((OSError,ValueError)):
            review.selected(self.root,digest,0)
        self.path.unlink()
        self.path.hardlink_to(other)
        with self.assertRaises((OSError,ValueError)):
            review.selected(self.root,digest,0)

    def test_size_limit_before_json_decode(self):
        digest = self.write(b"x"*64+b"\n")
        with patch.object(review,"MAX_BYTES",64), self.assertRaises(ValueError):
            review.selected(self.root,digest,0)


if __name__ == "__main__":
    unittest.main()
