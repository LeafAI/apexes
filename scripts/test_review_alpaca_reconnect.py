"""Selected reconnect campaign and startup trace contract regression tests."""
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

import review_alpaca_reconnect as review
import test_review_alpaca_observation as fixtures

NS = review.NS
SCRIPT = Path(__file__).with_name("review_alpaca_reconnect.py")


def trace(failure=None, retries=(), zero=False):
    attempts = []
    offset = 7
    if not zero:
        for i, cause in enumerate([*retries, failure], 1):
            duration = 8*NS if cause == "timeout" else 13
            delay = review.RETRY_DELAYS[i-1] if i <= len(retries) else None
            attempts.append({"ordinal": i, "phase": "subscription" if cause is None else "greeting",
                             "started_elapsed_ns": offset, "ended_elapsed_ns": offset+duration,
                             "failure": cause, "retry_delay_seconds": delay})
            offset += duration + (delay or 0)*NS
    return {"schema_version": 1, "kind": "alpaca_iex_startup_trace",
            "handshake_timeout_seconds": 8, "configured_retry_delays_seconds": [2, 4],
            "elapsed_ns": offset+11, "attempts": attempts, "terminal_failure": failure,
            "admitted": failure is None, **{k: False for k in review.TRACE_CLAIMS}}


def epoch(observed=None, *, reason=None, failure=None, retries=(), zero=False):
    if observed is None:
        observed = fixtures.empty_report(reason or "stream_failure")
        if failure is not None:
            observed["stop"]["failure"] = failure
    else:
        observed = deepcopy(observed)
    admission = observed["stop"]["reason"] == "admission_failure"
    startup = trace(observed["stop"]["failure"] if admission else None, retries, zero)
    observed["subscription_elapsed_ns"] = startup["elapsed_ns"]+10
    return {"ordinal": 0, "started_elapsed_ns": 0, "ended_elapsed_ns": 0,
            "next_delay_seconds": None, "startup": startup, "observation": observed}


def campaign(rows, stop, maximum=3):
    offset = 9
    for i, row in enumerate(rows, 1):
        row["ordinal"] = i
        row["started_elapsed_ns"] = offset
        obs = row["observation"]
        row["ended_elapsed_ns"] = offset+obs["subscription_elapsed_ns"]+obs["observation_elapsed_ns"]+17
        row["next_delay_seconds"] = 2 if i < len(rows) else None
        offset = row["ended_elapsed_ns"]+(2*NS+3 if i < len(rows) else 0)
    return {"schema_version": 1, "kind": "alpaca_iex_reconnect_observation",
            "max_epochs": maximum, "max_connections_per_admission": 3,
            "reconnect_delay_seconds": 2, "started_at": fixtures.WALL, "ended_at": fixtures.WALL,
            "elapsed_ns": offset+5, "stop": stop,
            "observed_readmissions": sum(r["startup"]["admitted"] for r in rows[1:]),
            "epochs": rows, **{k: False for k in review.CLAIMS}}


def partial():
    value = fixtures.fixture()
    value["trades"] = value["trades"][:1]
    value["count"] = 1
    value["scope"] = {"AAPL": fixtures.scope("Nasdaq", [fixtures.T2]),
                      "IBM": fixtures.scope("Nyse", [])}
    value["observed_all_symbols"] = False
    value["stop"] = {"reason": "stream_failure", "failure": "disconnected"}
    return value


def recovered():
    return campaign([epoch(partial()), epoch(fixtures.fixture(), retries=("transport", "timeout"))],
                    "window_ended")


class StartupTests(unittest.TestCase):
    def test_attempts_and_retry_timing(self):
        value = trace(retries=("disconnected", "timeout"))
        result = review.startup(value, value["elapsed_ns"]+1)
        self.assertTrue(result["admitted"])
        self.assertEqual(result["attempt_count"], 3)
        self.assertEqual(result["failure_counts"], {"disconnected": 1, "timeout": 1})
        self.assertEqual(result["attempts"][1]["preceding_attempt_end_to_start_ns"], 2*NS)
        self.assertEqual(result["attempts"][2]["preceding_attempt_end_to_start_ns"], 4*NS)
        self.assertEqual(result["attempts"][1]["duration_ns"], 8*NS)

    def test_refusals_and_exhausted_transient_budget(self):
        for failure in ("scope", "busy"):
            value = trace(failure, zero=True)
            self.assertFalse(review.startup(value, value["elapsed_ns"])["admitted"])
        for failure in ("authentication", "entitlement", "limit", "protocol", "slow_client"):
            value = trace(failure, retries=("transport",))
            self.assertEqual(review.startup(value, value["elapsed_ns"])["terminal_failure"], failure)
        value = trace("timeout", retries=("disconnected", "transport"))
        self.assertEqual(review.startup(value, value["elapsed_ns"])["attempt_count"], 3)

    def test_nonretryable_and_early_transient_refused(self):
        for value in (trace("transport"), trace(retries=("limit",)),
                      trace(retries=("authentication",)), trace(retries=("protocol",)),
                      trace(retries=("correction",)), trace("entitlement", zero=True),
                      trace(zero=True), trace("busy")):
            with self.subTest(value=value), self.assertRaises(ValueError):
                review.startup(value, value["elapsed_ns"])

    def test_startup_exact_fields_and_fixed_limits(self):
        mutations = (("schema_version", True), ("handshake_timeout_seconds", 9),
                     ("configured_retry_delays_seconds", [2, 5]),
                     ("configured_retry_delays_seconds", [True, 4]),
                     ("admitted", 1), ("terminal_failure", "private"),
                     ("independent_execution_verified", True))
        for key, value in mutations:
            selected = trace()
            selected[key] = value
            with self.subTest(key=key), self.assertRaises(ValueError):
                review.startup(selected, selected["elapsed_ns"])
        selected = trace()
        selected["credential"] = "private"
        with self.assertRaises(ValueError):
            review.startup(selected, selected["elapsed_ns"])

    def test_attempt_mutations_refused(self):
        cases = [(0, "ordinal", 2), (0, "retry_delay_seconds", 4),
                 (1, "retry_delay_seconds", True), (2, "retry_delay_seconds", 2),
                 (2, "phase", "authentication"), (0, "phase", "unknown"),
                 (0, "failure", None), (0, "failure", "busy"),
                 (1, "started_elapsed_ns", 1), (1, "ended_elapsed_ns", 1)]
        for index, key, value in cases:
            selected = trace(retries=("transport", "timeout"))
            selected["attempts"][index][key] = value
            with self.subTest(index=index, key=key), self.assertRaises(ValueError):
                review.startup(selected, selected["elapsed_ns"])
        selected = trace(retries=("timeout",))
        selected["attempts"][0]["ended_elapsed_ns"] -= 1
        with self.assertRaisesRegex(ValueError, "timeout"):
            review.startup(selected, selected["elapsed_ns"])


class CampaignTests(unittest.TestCase):
    def test_success_reconstructs_nested_traces_and_cross_epoch_ids(self):
        value = recovered()
        result = review.review(value, 0)
        self.assertTrue(result["recorded_reconnect_completion"])
        self.assertEqual(result["recorded_connections_attempted"], 4)
        self.assertEqual(result["recorded_readmissions"], 1)
        self.assertEqual(result["recorded_rows_including_repeats"], 5)
        self.assertEqual(result["epochs"][1]["preceding_epoch_end_to_start_ns"], 2*NS+3)
        self.assertEqual(result["cross_epoch_id_accounting"]["AAPL"]["rows_repeating_id_from_earlier_epoch"], 3)
        self.assertEqual(result["cross_epoch_id_accounting"]["AAPL"]["cross_epoch_repeat_rows"],
                         {"matching_first_normalized_record": 2, "differing_from_first_normalized_record": 1})
        self.assertEqual(result["adjacent_epochs"][0]["scopes"]["AAPL"]["last_to_first_source_delta_ns"], 0)
        for key in (*review.CLAIMS, "actual_reconnect_verified", "independent_execution_verified",
                    "rate_limit_recovery_verified", "deduplication_performed", "exit_status_authenticated"):
            self.assertIs(result[key], False)

    def test_normal_first_epoch_is_not_reconnect_success(self):
        value = campaign([epoch(fixtures.fixture())], "window_ended")
        result = review.review(value, 1)
        self.assertFalse(result["recorded_reconnect_completion"])
        self.assertEqual(result["adjacent_epochs"], [])
        with self.assertRaisesRegex(ValueError, "exit status"):
            review.review(value, 0)

    def test_negative_final_window_missing_symbol(self):
        incomplete = partial()
        incomplete["stop"] = {"reason": "duration_limit"}
        incomplete["observation_elapsed_ns"] = 2*NS
        value = campaign([epoch(partial()), epoch(incomplete)], "window_ended")
        self.assertFalse(review.review(value, 1)["recorded_reconnect_completion"])

    def test_terminal_refusal_and_exhaustion(self):
        for failure in ("limit", "entitlement", "authentication"):
            value = campaign([epoch(partial()), epoch(reason="admission_failure", failure=failure)],
                             "admission_refused")
            result = review.review(value, 1)
            self.assertEqual(result["recorded_readmissions"], 0)
        value = campaign([epoch(reason="stream_failure", failure="timeout"),
                          epoch(reason="stream_failure", failure="transport")], "epoch_limit", 2)
        self.assertEqual(review.review(value, 1)["recorded_readmissions"], 1)
        value = campaign([epoch(reason="admission_failure", failure="busy", zero=True)], "admission_refused")
        self.assertEqual(review.review(value, 1)["recorded_connections_attempted"], 0)

    def test_refuses_any_continuation_after_terminal_epoch(self):
        for first in (epoch(fixtures.fixture()), epoch(reason="admission_failure", failure="limit"),
                      epoch(reason="stream_failure", failure="correction"),
                      epoch(reason="stream_failure", failure="slow_client"),
                      epoch(reason="unexpected_eof")):
            value = campaign([first, epoch(fixtures.fixture())], "window_ended")
            with self.subTest(first=first), self.assertRaisesRegex(ValueError, "continued"):
                review.review(value, 0)

    def test_early_end_with_transient_and_remaining_epochs_refused(self):
        value = campaign([epoch(partial())], "epoch_limit")
        with self.assertRaisesRegex(ValueError, "pending reconnect"):
            review.review(value, 1)

    def test_cross_epoch_scope_and_bounds_must_match(self):
        value = recovered()
        for key, bad in (("requested_seconds", 3), ("requested_max_trades", 5)):
            modified = deepcopy(value)
            modified["epochs"][0]["observation"][key] = bad
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, "scope or bounds"):
                review.review(modified, 0)
        value["epochs"][0]["observation"]["scope"]["IBM"]["listing_venue"] = "Nasdaq"
        with self.assertRaisesRegex(ValueError, "scope or bounds"):
            review.review(value, 0)

    def test_aggregate_limits_are_checked_even_if_not_used(self):
        for key, bad in (("requested_seconds", 301), ("requested_max_trades", 5001)):
            observed = fixtures.empty_report("unexpected_eof")
            observed[key] = bad
            value = campaign([epoch(observed)], "nonretryable_stream_failure", 2)
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, "aggregate"):
                review.review(value, 1)

    def test_campaign_timing_flags_and_stop_mutations_refused(self):
        for key, bad in (("observed_readmissions", 2), ("stop", "epoch_limit"),
                         ("max_epochs", 1), ("max_connections_per_admission", 4),
                         ("elapsed_ns", 0), ("reconnect_delay_seconds", 0),
                         ("continuity_verified", True)):
            value = recovered()
            value[key] = bad
            with self.subTest(key=key), self.assertRaises(ValueError):
                review.review(value, 0)
        for index, key, bad in ((0, "ordinal", 2), (0, "next_delay_seconds", None),
                                (1, "next_delay_seconds", 2),
                                (1, "started_elapsed_ns", 1), (0, "ended_elapsed_ns", 9)):
            value = recovered()
            value["epochs"][index][key] = bad
            with self.subTest(key=key), self.assertRaises(ValueError):
                review.review(value, 0)

    def test_nested_trace_and_observation_must_agree(self):
        value = recovered()
        second = value["epochs"][1]
        second["startup"] = trace("busy", zero=True)
        with self.assertRaisesRegex(ValueError, "admission mismatch"):
            review.review(value, 0)
        value = recovered()
        value["epochs"][0]["observation"]["count"] = 2
        with self.assertRaisesRegex(ValueError, "trade count"):
            review.review(value, 0)
        value = recovered()
        value["epochs"][0]["startup"]["elapsed_ns"] = 2**64-1
        with self.assertRaises(ValueError):
            review.review(value, 0)

    def test_wall_clock_regression_is_diagnostic_not_reconnect_duration(self):
        value = recovered()
        value["ended_at"] = "2026-12-04T14:30:00Z"
        value["epochs"][1]["observation"]["subscription_started_at"] = "2026-12-04T14:30:00Z"
        result = review.review(value, 0)
        self.assertEqual(result["recorded_wall_delta_ns"], -60*NS)
        self.assertEqual(result["adjacent_epochs"][0]["recorded_wall_order"], "regressed")
        self.assertEqual(result["epochs"][1]["preceding_epoch_end_to_start_ns"], 2*NS+3)


class RustWireTests(unittest.TestCase):
    def test_actual_loopback_collector_wire_fixture(self):
        path = Path(__file__).with_name("fixtures") / "alpaca-reconnect-loopback-v1.json"
        raw = path.read_bytes()
        self.assertTrue(raw.endswith(b"\n"))
        for marker in (b"fixture-key", b"fixture-secret", b"127.0.0.1", b"ws://"):
            self.assertNotIn(marker, raw)
        value = review.epochs.decode(raw)
        result = review.review(value, 0)
        self.assertTrue(result["recorded_reconnect_completion"])
        self.assertEqual(result["recorded_connections_attempted"], 2)
        self.assertEqual(result["recorded_readmissions"], 1)
        self.assertEqual(result["recorded_rows_including_repeats"], 3)
        self.assertEqual(result["cross_epoch_id_accounting"]["AAPL"]["rows_repeating_id_from_earlier_epoch"], 1)
        self.assertGreaterEqual(result["epochs"][1]["preceding_epoch_end_to_start_ns"], 2*NS)


class SelectedTests(unittest.TestCase):
    def setUp(self):
        root = tempfile.TemporaryDirectory()
        self.addCleanup(root.cleanup)
        self.root = Path(root.name)
        self.path = self.root/"reconnect.json"
        self.raw = json.dumps(recovered(), separators=(",", ":")).encode()+b"\n"
        self.path.write_bytes(self.raw)
        self.digest = hashlib.sha256(self.raw).hexdigest()

    def test_selected_report_exact_digest_and_exit(self):
        result = review.selected(self.root, self.digest, 0)
        self.assertTrue(result["selected_receipt_bytes_verified"])
        self.assertEqual(result["receipt_sha256"], self.digest)
        for digest, status in (("0"*64, 0), (self.digest, 1), ("X"*64, 0)):
            with self.assertRaises(ValueError):
                review.selected(self.root, digest, status)

    def test_invalid_json_boundary_and_duplicate_members(self):
        for raw in (self.raw.rstrip(b"\n"), self.raw.replace(b'"schema_version":1',
                    b'"schema_version":1,"schema_version":1', 1),
                    self.raw.replace(b'"schema_version":1', b'"schema_version":1.0', 1)):
            self.path.write_bytes(raw)
            with self.assertRaises(ValueError):
                review.selected(self.root, hashlib.sha256(raw).hexdigest(), 0)

    def test_same_bytes_replacement_while_reviewing_refused(self):
        original = review.review
        def replace(value, status):
            result = original(value, status)
            replacement = self.root/"replacement"
            replacement.write_bytes(self.raw)
            os.replace(replacement, self.path)
            return result
        with patch.object(review, "review", replace), self.assertRaises(ValueError):
            review.selected(self.root, self.digest, 0)

    def test_symlink_refused_and_cli_error_redacted(self):
        command = [sys.executable, "-B", str(SCRIPT), "--root", str(self.root),
                   "--sha256", self.digest, "--exit-status", "0"]
        result = subprocess.run(command, capture_output=True, check=True)
        self.assertEqual(json.loads(result.stdout), review.selected(self.root, self.digest, 0))
        target = self.root/"actual"
        self.path.rename(target)
        self.path.symlink_to(target)
        result = subprocess.run(command, capture_output=True)
        self.assertEqual(result.returncode, 1)
        self.assertEqual(result.stdout, b"")
        self.assertNotIn(str(self.root).encode(), result.stderr)


if __name__ == "__main__":
    unittest.main()
