"""Offline temporal diagnostics, accounting and selected evidence regressions."""
from copy import deepcopy
from decimal import Decimal, localcontext
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import eastmoney_observation_receipt as evidence
import probe_eastmoney_quotes as probe
import qualify_eastmoney_sustained as sustained
import review_eastmoney_campaign as campaign
import review_eastmoney_timing as timing
from test_review_eastmoney_campaign import shifted_window, sha, serialize
from test_qualify_eastmoney_sustained import BASE, scenario, http

D = Decimal


def distribution(count, minimum, maximum, total):
    return {"count": count, "minimum": minimum, "maximum": maximum, "sum": total}


class DistributionTests(unittest.TestCase):
    def test_empty_and_exact_aggregation(self):
        value = timing.Distribution()
        self.assertEqual(value.report(), distribution(0, None, None, "0"))
        for item in ("-0.5", "0.125", "1.375"):
            value.add(D(item))
        self.assertEqual(value.report(), distribution(3, "-0.5", "1.375", "1"))
        other = timing.Distribution()
        other.add(D("-2"))
        value.merge(other)
        self.assertEqual(value.report(), distribution(4, "-2", "1.375", "-1"))
        value.merge(timing.Distribution())
        self.assertEqual(value.count, 4)

    def test_decimal_representation(self):
        for value, expected in (("0.000", "0"), ("-0.0", "0"), ("1.2300", "1.23"),
                                ("-1.000", "-1"), ("1000", "1000"), ("1E-9", "0.000000001")):
            self.assertEqual(timing.text(D(value)), expected)
        self.assertEqual(timing.decimal_clock(0.1), D("0.1"))
        for value in (True, -1, float("inf"), float("nan"), 10**13, "1"):
            with self.subTest(value=value), self.assertRaises(ValueError):
                timing.decimal_clock(value)

    def test_exact_clock_residual_threshold(self):
        previous = {"start": D(0), "end": D(1), "received": D(101)}
        measured = timing.Measurements()
        for gap in ("6", "7", "7.00001", "0"):
            current = {"start": D(6), "end": D(7), "received": D(101)+D(gap)}
            timing.clock_pair(measured, previous, current)
        result = measured.report()
        self.assertEqual(result["counts"]["clock_pairs"], 4)
        self.assertEqual(result["counts"]["clock_disagreement_over_one_second"], 2)
        self.assertEqual(result["counts"]["recorded_wall_ties"], 1)
        self.assertEqual(result["measurements"]["wall_minus_monotonic_end_delta_seconds"],
                         distribution(4, "-6", "1.00001", "-3.99999"))


class WindowTests(unittest.TestCase):
    def inspect(self, raw):
        with localcontext() as ctx:
            ctx.prec = 400
            return timing.window_diagnostics(raw)

    def test_healthy_window(self):
        scopes, _, transitions = self.inspect(scenario())
        for value in scopes.values():
            counts, metrics = value["counts"], value["measurements"]
            self.assertEqual(counts["attempts"], 6)
            self.assertEqual(counts["successful_responses"], 6)
            self.assertEqual(counts["advancing_observations"], 5)
            self.assertEqual(counts["recovered_failure_runs"], 0)
            self.assertEqual(metrics["request_duration_seconds"], distribution(6, "1", "1", "6"))
            self.assertEqual(metrics["request_idle_seconds"], distribution(5, "5", "5", "25"))
            self.assertEqual(metrics["source_age_seconds"], distribution(6, "0", "0", "0"))
            self.assertEqual(metrics["receipt_gap_seconds"], distribution(5, "6", "6", "30"))
            self.assertEqual(metrics["source_timestamp_delta_seconds"], distribution(5, "6", "6", "30"))
            self.assertEqual(metrics["wall_minus_monotonic_end_delta_seconds"],
                             distribution(5, "0", "0", "0"))
            self.assertEqual(value["failure_runs"], [])
        self.assertEqual(transitions.report()["counts"]["clock_pairs"], 1)

    def test_recovery_duplicate_then_advance(self):
        raw = scenario([1, http(502), 1, 19, 25, 31])
        scopes, _, _ = self.inspect(raw)
        for value in scopes.values():
            self.assertEqual(value["failure_classes"]["http_502"], 1)
            self.assertEqual(value["counts"]["runs_recovered_with_duplicate"], 1)
            self.assertEqual(value["counts"]["duplicates"], 1)
            self.assertEqual(value["failure_runs"], [{
                "first_failure_sample": 1, "last_failure_sample": 1,
                "failed_attempts": 1, "recovery_sample": 2,
                "first_later_source_advance_sample": 3, "preceding_success_sample": 0,
                "request_span_seconds": "7", "receipt_span_seconds": "6",
                "advance_after_failure_receipt_span_seconds": "12",
            }])

    def test_two_failure_runs_can_share_later_advancement(self):
        scopes, _, _ = self.inspect(scenario([1, http(502), 1, http(504), 25, 31]))
        for value in scopes.values():
            self.assertEqual(value["counts"]["recovered_failure_runs"], 2)
            self.assertEqual(value["counts"]["runs_with_later_source_advance"], 2)
            self.assertEqual([r["first_later_source_advance_sample"] for r in value["failure_runs"]], [4, 4])
            self.assertEqual(value["failure_classes"]["http_504"], 1)
            self.assertEqual(value["counts"]["advancing_observations"], 2)

    def test_leading_failure_not_credited_source_recovery(self):
        scopes, _, _ = self.inspect(scenario([TimeoutError("private"), http(503), 13, 19, 25, 31]))
        for value in scopes.values():
            counts = value["counts"]
            self.assertEqual(counts["leading_failure_runs"], 1)
            self.assertEqual(counts["runs_with_later_source_advance"], 0)
            self.assertEqual(value["failure_classes"]["transport"], 1)
            self.assertEqual(value["failure_classes"]["http_503"], 1)
            run = value["failure_runs"][0]
            self.assertEqual(run["failed_attempts"], 2)
            self.assertIsNone(run["preceding_success_sample"])
            self.assertIsNone(run["first_later_source_advance_sample"])
            self.assertEqual(run["request_span_seconds"], "13")
            self.assertEqual(run["receipt_span_seconds"], "12")

    def test_future_source_timestamp_retained_not_corrected(self):
        scopes, _, _ = self.inspect(scenario([2, 8, 14, 20, 26, 32]))
        for value in scopes.values():
            self.assertEqual(value["counts"]["source_timestamps_ahead_of_receipt"], 6)
            self.assertEqual(value["measurements"]["source_age_seconds"],
                             distribution(6, "-1", "-1", "-6"))

    def test_wall_clock_disagreement_is_diagnostic_only(self):
        value = json.loads(scenario())
        for index, row in enumerate(value["records"]):
            if index >= 2:
                row["received_unix_seconds"] += 2
        scopes, _, transitions = self.inspect(sustained.canonical(value))
        self.assertEqual(scopes[probe.SCOPES[0]]["counts"]["clock_disagreement_over_one_second"], 1)
        self.assertEqual(scopes[probe.SCOPES[1]]["counts"]["clock_disagreement_over_one_second"], 0)
        self.assertEqual(transitions.report()["counts"]["clock_disagreement_over_one_second"], 0)

    def test_scope_transition_is_not_per_scope_gap(self):
        value = json.loads(scenario())
        for row in value["records"][sustained.ATTEMPTS:]:
            row["received_unix_seconds"] += 4
        scopes, _, transitions = self.inspect(sustained.canonical(value))
        self.assertEqual(transitions.report()["counts"]["clock_disagreement_over_one_second"], 1)
        for scope in scopes.values():
            self.assertEqual(scope["counts"]["clock_disagreement_over_one_second"], 0)
            self.assertEqual(scope["measurements"]["receipt_gap_seconds"]["count"], 5)

    def test_original_contract_and_canonical_bytes_preserved(self):
        raw = scenario()
        with self.assertRaises(ValueError):
            self.inspect(raw+b" ")
        value = json.loads(raw)
        value["records"][1]["started_monotonic_seconds"] = 1
        with self.assertRaises(ValueError):
            self.inspect(sustained.canonical(value))
        value = json.loads(raw)
        value["records"][0]["body_sha256"] = "0"*64
        with self.assertRaises(ValueError):
            self.inspect(sustained.canonical(value))


class SelectionTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.manifest = self.root/"campaign.json"

    def publish(self, *raws):
        entries = []
        for index, raw in enumerate(raws):
            name = f"window-{index}.json"
            (self.root/name).write_bytes(raw)
            entries.append({"file": name, "sha256": sha(raw)})
        self.manifest.write_bytes(serialize({"schema_version": 1, "windows": entries}))
        self.selected = sha(self.manifest.read_bytes())

    def review(self):
        return timing.review(self.manifest, self.selected)

    def test_multiple_windows_no_cross_window_clock_pairs(self):
        self.publish(shifted_window(), shifted_window(3600), shifted_window(7200))
        result = self.review()
        self.assertEqual(result, self.review())
        self.assertEqual(result["window_count"], 3)
        self.assertEqual(result["manifest_sha256"], self.selected)
        for value in result["scopes"].values():
            self.assertEqual(value["counts"]["clock_pairs"], 15)
            self.assertEqual(value["measurements"]["receipt_gap_seconds"],
                             distribution(15, "6", "6", "90"))
        self.assertEqual(result["within_window_scope_transitions"]["counts"]["clock_pairs"], 3)
        self.assertIsNone(result["recorded_campaign_boundaries"][0]["recorded_gap_from_previous_window_seconds"])
        self.assertEqual(result["recorded_campaign_boundaries"][1]["recorded_gap_from_previous_window_seconds"], 3534)
        for key in ("clock_synchronization_verified", "continuous_coverage_verified",
                    "live_source_authenticated", "market_event_qualified",
                    "reconnect_qualified", "deployment_authorized"):
            self.assertIs(result[key], False)
        self.assertNotIn("window-0.json", json.dumps(result))

    def test_boundary_conflict_not_reclassified_as_within_window(self):
        self.publish(shifted_window(), shifted_window(67, edge="conflicting"))
        result = self.review()
        for scope in probe.SCOPES:
            self.assertEqual(result["recorded_campaign_boundaries"][1]["scopes"][scope]["kind"], "conflicting")
            self.assertEqual(result["scopes"][scope]["counts"]["duplicates"], 0)

    def test_selected_bytes_and_order_enforced(self):
        self.publish(shifted_window(), shifted_window(3600))
        with self.assertRaises(ValueError):
            timing.review(self.manifest, "0"*64)
        target = self.root/"window-0.json"
        target.write_bytes(target.read_bytes()+b" ")
        with self.assertRaises(ValueError):
            self.review()
        self.publish(shifted_window(3600), shifted_window())
        with self.assertRaises(ValueError):
            self.review()

    def test_replacement_after_measurements_refused(self):
        self.publish(shifted_window(), shifted_window(3600))
        actual = timing.window_diagnostics
        target = self.root/"window-0.json"
        def replace(raw):
            result = actual(raw)
            other = self.root/"replacement"
            other.write_bytes(target.read_bytes())
            other.replace(target)
            return result
        with patch.object(timing, "window_diagnostics", side_effect=replace), self.assertRaises(ValueError):
            self.review()

    def test_cli_fail_closed(self):
        self.publish(shifted_window(), shifted_window(3600))
        args = [str(self.manifest), "--sha256", self.selected]
        with patch("sys.stdout", new_callable=io.StringIO) as output:
            self.assertEqual(timing.main(args), 0)
            self.assertEqual(json.loads(output.getvalue()), self.review())
        (self.root/"window-0.json").write_bytes(b"{}")
        with patch("sys.stdout", new_callable=io.StringIO) as output, patch("sys.stderr", new_callable=io.StringIO) as errors:
            self.assertEqual(timing.main(args), 1)
            self.assertEqual(output.getvalue(), "")
            self.assertNotIn(str(self.root), errors.getvalue())


if __name__ == "__main__":
    unittest.main()
