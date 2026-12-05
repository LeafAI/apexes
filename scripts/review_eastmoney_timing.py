#!/usr/bin/env python3
"""Timing and failure diagnostics over selected sustained Eastmoney windows.

No market access. Recorded clocks and source times are unauthenticated;
wall/monotonic disagreement is an observation, not a clock correction.
"""
import argparse
from collections import Counter
from decimal import Decimal, localcontext
import json
from pathlib import Path
import sys

import eastmoney_observation_receipt as evidence
import probe_eastmoney_quotes as probe
import qualify_eastmoney_sustained as sustained
import review_eastmoney_campaign as campaign

require = sustained.require
ZERO = Decimal(0)
# A reporting threshold, not an acceptance gate or a source freshness policy.
CLOCK_DISAGREEMENT_SECONDS = Decimal("1")
METRICS = (
    "request_duration_seconds", "request_idle_seconds", "receipt_gap_seconds",
    "wall_minus_monotonic_end_delta_seconds", "source_age_seconds",
    "success_receipt_gap_seconds", "source_timestamp_delta_seconds",
    "success_gap_minus_source_delta_seconds", "recovery_request_span_seconds",
    "recovery_receipt_span_seconds", "advance_after_failure_receipt_span_seconds",
)
COUNT_KEYS = (
    "attempts", "clock_pairs", "clock_disagreement_over_one_second", "recorded_wall_ties",
    "successful_responses", "transient_failures", "source_timestamps_ahead_of_receipt",
    "advancing_observations", "duplicates", "recovered_failure_runs", "leading_failure_runs",
    "runs_with_later_source_advance", "runs_recovered_with_duplicate",
)
FAILURE_CLASSES = ("transport",) + tuple("http_" + str(code)
                                         for code in sorted(sustained.TRANSIENT_STATUS))


def decimal_clock(value):
    # Preserve the decimal spelling of the validated JSON number rather
    # than introduce additional binary floating-point arithmetic.
    evidence.clock(value)
    return Decimal(str(value))


def text(value):
    if value == ZERO:
        return "0"
    result = format(value, "f")
    return result.rstrip("0").rstrip(".") if "." in result else result


class Distribution:
    """Exact decimal count/min/max/sum; no inferred percentiles or sampling rate."""
    def __init__(self):
        self.count = 0
        self.minimum = self.maximum = None
        self.total = ZERO

    def add(self, value):
        require(isinstance(value, Decimal) and value.is_finite(), "invalid diagnostic value")
        self.count += 1
        self.minimum = value if self.minimum is None else min(self.minimum, value)
        self.maximum = value if self.maximum is None else max(self.maximum, value)
        self.total += value

    def merge(self, other):
        if other.count:
            self.minimum = other.minimum if self.minimum is None else min(self.minimum, other.minimum)
            self.maximum = other.maximum if self.maximum is None else max(self.maximum, other.maximum)
            self.count += other.count
            self.total += other.total

    def report(self):
        return {"count": self.count,
                "minimum": text(self.minimum) if self.count else None,
                "maximum": text(self.maximum) if self.count else None,
                "sum": text(self.total)}


class Measurements:
    def __init__(self):
        self.values = {key: Distribution() for key in METRICS}
        self.counts = Counter()
        self.failures = Counter()

    def add(self, key, value):
        self.values[key].add(value)

    def merge(self, other):
        for key, distribution in other.values.items():
            self.values[key].merge(distribution)
        self.counts.update(other.counts)
        self.failures.update(other.failures)

    def report(self):
        return {
            "measurements": {key: value.report() for key, value in self.values.items()},
            "counts": {key: self.counts[key] for key in COUNT_KEYS},
            "failure_classes": {key: self.failures[key] for key in FAILURE_CLASSES},
        }


def observation(row, scope, sample):
    start, end, received, data = sustained.validate_attempt(row, scope, sample)
    return {
        "sample": sample, "start": decimal_clock(start), "end": decimal_clock(end),
        "received": decimal_clock(received), "source": Decimal(data["f86"]) if data else None,
        "failure": None if data else (
            "transport" if row["failure_kind"] == "transport" else "http_" + str(row["http_status"])),
    }


def clock_pair(measured, previous, current):
    idle = current["start"] - previous["end"]
    gap = current["received"] - previous["received"]
    residual = gap - (current["end"] - previous["end"])
    measured.add("request_idle_seconds", idle)
    measured.add("receipt_gap_seconds", gap)
    measured.add("wall_minus_monotonic_end_delta_seconds", residual)
    measured.counts["clock_pairs"] += 1
    measured.counts["clock_disagreement_over_one_second"] += int(abs(residual) > CLOCK_DISAGREEMENT_SECONDS)
    measured.counts["recorded_wall_ties"] += int(gap == ZERO)


def failure_run(rows, begin, recovery, preceding, measured):
    first, recovered = rows[begin], rows[recovery]
    request_span = recovered["end"] - first["start"]
    receipt_span = recovered["received"] - first["received"]
    measured.add("recovery_request_span_seconds", request_span)
    measured.add("recovery_receipt_span_seconds", receipt_span)
    measured.counts["recovered_failure_runs"] += 1
    measured.counts["leading_failure_runs"] += int(preceding is None)
    previous_source = rows[preceding]["source"] if preceding is not None else None
    advanced = None
    if previous_source is not None:
        advanced = next((item for item in rows[recovery:]
                         if item["source"] is not None and item["source"] > previous_source), None)
        require(advanced is not None, "missing source advancement after failure")
        measured.add("advance_after_failure_receipt_span_seconds",
                     advanced["received"] - first["received"])
        measured.counts["runs_with_later_source_advance"] += 1
        measured.counts["runs_recovered_with_duplicate"] += int(recovered["source"] == previous_source)
    return {
        "first_failure_sample": first["sample"], "last_failure_sample": rows[recovery-1]["sample"],
        "failed_attempts": recovery-begin, "recovery_sample": recovered["sample"],
        "first_later_source_advance_sample": advanced["sample"] if advanced else None,
        "preceding_success_sample": rows[preceding]["sample"] if preceding is not None else None,
        "request_span_seconds": text(request_span), "receipt_span_seconds": text(receipt_span),
        "advance_after_failure_receipt_span_seconds":
            text(advanced["received"]-first["received"]) if advanced else None,
    }


def scope_diagnostics(rows):
    result = Measurements()
    last_attempt = last_success = begin = None
    runs = []
    for index, row in enumerate(rows):
        result.counts["attempts"] += 1
        result.add("request_duration_seconds", row["end"]-row["start"])
        if last_attempt is not None:
            clock_pair(result, last_attempt, row)
        last_attempt = row
        if row["source"] is None:
            result.counts["transient_failures"] += 1
            result.failures[row["failure"]] += 1
            if begin is None:
                begin = index
            continue
        result.counts["successful_responses"] += 1
        age = row["received"] - row["source"]
        result.add("source_age_seconds", age)
        result.counts["source_timestamps_ahead_of_receipt"] += int(age < ZERO)
        if last_success is not None:
            previous = rows[last_success]
            receipt_gap = row["received"]-previous["received"]
            source_delta = row["source"]-previous["source"]
            result.add("success_receipt_gap_seconds", receipt_gap)
            result.add("source_timestamp_delta_seconds", source_delta)
            result.add("success_gap_minus_source_delta_seconds", receipt_gap-source_delta)
            result.counts["advancing_observations"] += int(source_delta > ZERO)
            result.counts["duplicates"] += int(source_delta == ZERO)
        if begin is not None:
            runs.append(failure_run(rows, begin, index, last_success, result))
            begin = None
        last_success = index
    require(begin is None, "unrecovered failure run")
    require(result.counts["attempts"] == result.counts["successful_responses"] +
            result.counts["transient_failures"], "attempt diagnostics mismatch")
    require(sum(run["failed_attempts"] for run in runs) == result.counts["transient_failures"],
            "failure diagnostics mismatch")
    return result, runs


def window_diagnostics(raw):
    receipt = campaign.decode(raw)
    summaries = sustained.validate(receipt)
    require(sustained.canonical(receipt) == raw, "noncanonical selected window")
    records = receipt["records"]
    scopes = {}
    measured = {}
    previous = None
    transitions = Measurements()
    for index, scope in enumerate(probe.SCOPES):
        rows = [observation(row, scope, sample)
                for sample, row in enumerate(records[index*sustained.ATTEMPTS:
                                                     (index+1)*sustained.ATTEMPTS])]
        if previous is not None:
            clock_pair(transitions, previous, rows[0])
        previous = rows[-1]
        metrics, runs = scope_diagnostics(rows)
        expected = summaries[index]
        for key in ("attempts", "successful_responses", "advancing_observations",
                    "duplicates", "transient_failures"):
            require(metrics.counts[key] == expected[key], "scope count mismatch")
        require(metrics.counts["recovered_failure_runs"] == expected["recovered_failure_sequences"],
                "failure run count mismatch")
        scopes[scope] = {**metrics.report(), "failure_runs": runs}
        measured[scope] = metrics
    return scopes, measured, transitions


class TimingCampaign(campaign.Campaign):
    def __init__(self):
        super().__init__()
        self.timing = []
        self.totals = {scope: Measurements() for scope in probe.SCOPES}
        self.transitions = Measurements()

    def add(self, selected, raw):
        super().add(selected, raw)
        with localcontext() as ctx:
            # Inputs are validated finite JSON numbers <= 1e12. Python float
            # spellings may contain subnormal exponents; retain enough precision
            # for exact decimal differences and sums of all bounded records.
            ctx.prec = 400
            scopes, metrics, transitions = window_diagnostics(raw)
            for scope in probe.SCOPES:
                self.totals[scope].merge(metrics[scope])
            self.transitions.merge(transitions)
            self.timing.append({"receipt_sha256": selected, "scopes": scopes,
                                "within_window_scope_transition": transitions.report()})

    def report(self, selected):
        original = super().report(selected)
        require(len(self.timing) == original["window_count"], "timing window accounting mismatch")
        return {
            "schema_version": 1, "kind": "offline_eastmoney_campaign_timing_review",
            "manifest_sha256": selected, "window_count": len(self.timing),
            "windows": self.timing, "scopes": {scope: metrics.report()
                                                for scope, metrics in self.totals.items()},
            "within_window_scope_transitions": self.transitions.report(),
            "clock_disagreement_threshold_seconds": text(CLOCK_DISAGREEMENT_SECONDS),
            "recorded_campaign_boundaries": [
                {"receipt_sha256": window["receipt_sha256"],
                 "recorded_gap_from_previous_window_seconds": window["recorded_gap_from_previous_window_seconds"],
                 "scopes": {scope: window["scopes"][scope]["boundary_from_previous_window"]
                            for scope in probe.SCOPES}}
                for window in original["windows"]],
            "selected_bytes_verified": True,
            "recorded_window_contracts_verified": True,
            "recorded_timing_diagnostics_performed": True,
            "clock_synchronization_verified": False,
            "continuous_coverage_verified": False,
            "live_source_authenticated": False,
            "market_event_qualified": False,
            "reconnect_qualified": False,
            "deployment_authorized": False,
        }


def review(manifest, selected):
    return campaign.review(manifest, selected, campaign_factory=TimingCampaign)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("manifest", type=Path)
    parser.add_argument("--sha256", required=True)
    args = parser.parse_args(argv)
    try:
        result = review(args.manifest, args.sha256)
    except (OSError, ValueError, TypeError, KeyError, AttributeError, ArithmeticError,
            RecursionError):
        print("Eastmoney campaign timing review refused", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, indent=2, allow_nan=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
