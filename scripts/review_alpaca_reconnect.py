#!/usr/bin/env python3
"""Offline contract review of a selected bounded Alpaca reconnect campaign.

One digest binds the entire report, including startup traces and separate
observations. This checks the reported local state machine, not its origin.
"""
import argparse
from collections import Counter
import json
from pathlib import Path
import sys

from depth_evidence_pinning import pinned_directory
import review_alpaca_epochs as epochs
import review_alpaca_observation as observation

require = observation.require
integer = observation.integer
exact = observation.exact
NS = observation.NS
U64 = observation.MAX_U64
TRANSIENT = ("transport", "timeout", "disconnected")
PHASES = ("connect", "greeting", "authentication", "subscription")
RETRY_DELAYS = (2, 4)
MAX_EPOCHS = 4
DELAY = 2
CLAIMS = ("continuity_verified", "source_completeness_verified",
          "independent_provenance_verified", "deployment_authorized")
TRACE_CLAIMS = ("source_completeness_verified", "continuity_verified",
                "independent_execution_verified", "deployment_authorized")


def startup(value, subscription_elapsed):
    """Check actual retry configuration, attempts and terminal admission."""
    exact(value, ("schema_version", "kind", "handshake_timeout_seconds",
                  "configured_retry_delays_seconds", "elapsed_ns", "attempts",
                  "terminal_failure", "admitted", *TRACE_CLAIMS))
    integer(value["schema_version"], 1, 1)
    require(value["kind"] == "alpaca_iex_startup_trace", "wrong startup trace kind")
    integer(value["handshake_timeout_seconds"], 8, 8)
    delays = value["configured_retry_delays_seconds"]
    require(type(delays) is list and len(delays) == len(RETRY_DELAYS),
            "wrong retry configuration")
    for delay, expected in zip(delays, RETRY_DELAYS):
        integer(delay, expected, expected)
    for key in TRACE_CLAIMS:
        require(value[key] is False, "unsupported startup claim")
    elapsed = integer(value["elapsed_ns"], 0, subscription_elapsed)
    attempts = value["attempts"]
    require(type(attempts) is list and len(attempts) <= 3,
            "startup attempt budget exceeded")
    failure = value["terminal_failure"]
    require(failure is None or failure in observation.FAILURES,
            "unknown startup terminal failure")
    require(value["admitted"] is (failure is None), "startup admission mismatch")
    if not attempts:
        require(failure in ("scope", "busy"), "unexplained zero-attempt admission")
    else:
        require(failure not in ("scope", "busy", "credential"),
                "local refusal has connection attempts")
    phases = Counter()
    failures = Counter()
    timing = []
    previous_end = previous_delay = 0
    for index, attempt in enumerate(attempts, 1):
        exact(attempt, ("ordinal", "phase", "started_elapsed_ns", "ended_elapsed_ns",
                        "failure", "retry_delay_seconds"))
        integer(attempt["ordinal"], index, index)
        phase = attempt["phase"]
        require(phase in PHASES, "unknown startup phase")
        start = integer(attempt["started_elapsed_ns"],
                        previous_end + previous_delay*NS, elapsed)
        end = integer(attempt["ended_elapsed_ns"], start, elapsed)
        cause = attempt["failure"]
        require(cause is None or cause in observation.FAILURES,
                "unknown startup attempt failure")
        require(cause not in ("scope", "credential", "busy"),
                "local refusal within connection attempt")
        if cause is None:
            require(phase == "subscription", "admission before subscription phase")
        if cause == "timeout":
            require(end-start >= 8*NS, "startup timeout ended early")
        # A retryable final failure may only exhaust the existing budget.
        retry = index < len(attempts)
        delay = attempt["retry_delay_seconds"]
        if retry:
            require(cause in TRANSIENT, "retried terminal startup failure")
            integer(delay, RETRY_DELAYS[index-1], RETRY_DELAYS[index-1])
        else:
            require(delay is None, "terminal startup attempt scheduled retry")
            require(cause == failure, "startup terminal failure mismatch")
            require(cause not in TRANSIENT or index == 3,
                    "startup transient budget ended early")
        phases[phase] += 1
        if cause is not None:
            failures[cause] += 1
        timing.append({"ordinal": index, "phase": phase, "failure": cause,
                       "duration_ns": end-start,
                       "preceding_attempt_end_to_start_ns":
                           start-previous_end if index > 1 else None,
                       "configured_next_delay_seconds": delay})
        previous_end = end
        previous_delay = delay or 0
    return {"admitted": value["admitted"], "terminal_failure": failure,
            "elapsed_ns": elapsed, "attempt_count": len(attempts),
            "phase_counts": dict(sorted(phases.items())),
            "failure_counts": dict(sorted(failures.items())), "attempts": timing}


def review(value, exit_status):
    integer(exit_status, 0, 1)
    exact(value, ("schema_version", "kind", "max_epochs", "max_connections_per_admission",
                  "reconnect_delay_seconds", "started_at", "ended_at", "elapsed_ns",
                  "stop", "observed_readmissions", "epochs", *CLAIMS))
    integer(value["schema_version"], 1, 1)
    require(value["kind"] == "alpaca_iex_reconnect_observation", "wrong campaign kind")
    maximum = integer(value["max_epochs"], 2, MAX_EPOCHS)
    integer(value["max_connections_per_admission"], 3, 3)
    integer(value["reconnect_delay_seconds"], DELAY, DELAY)
    for key in CLAIMS:
        require(value[key] is False, "unsupported campaign claim")
    wall_start = observation.timestamp(value["started_at"])
    wall_end = observation.timestamp(value["ended_at"])
    elapsed = integer(value["elapsed_ns"], 0, U64)
    rows = value["epochs"]
    require(type(rows) is list and 1 <= len(rows) <= maximum, "invalid campaign epochs")
    public = []
    summaries = []
    selected_scope = bounds = None
    previous_end = previous_delay = readmissions = count = connections = 0
    ids = {}
    expected_stop = None
    for index, epoch in enumerate(rows, 1):
        exact(epoch, ("ordinal", "started_elapsed_ns", "ended_elapsed_ns",
                      "next_delay_seconds", "startup", "observation"))
        integer(epoch["ordinal"], index, index)
        start = integer(epoch["started_elapsed_ns"], previous_end+previous_delay*NS, elapsed)
        end = integer(epoch["ended_elapsed_ns"], start, elapsed)
        report = epoch["observation"]
        reason = report["stop"]["reason"]
        failure = report["stop"].get("failure")
        normal = reason in ("duration_limit", "count_limit")
        # Individual epochs have no independently selected process exits.
        # Derive the synthetic single-window status from its own contract.
        status = 0 if normal and report["observed_all_symbols"] is True else 1
        summary = observation.review(report, status)
        trace = startup(epoch["startup"], summary["subscription_elapsed_ns"])
        admitted = report["observation_started_at"] is not None
        require(trace["admitted"] is admitted, "epoch and startup admission mismatch")
        require(trace["terminal_failure"] == (None if admitted else failure),
                "epoch and startup failure mismatch")
        require(summary["subscription_elapsed_ns"]+summary["observation_elapsed_ns"] <= end-start,
                "nested elapsed times exceed epoch lifetime")
        scope = epochs.scope_identity(report)
        selected_bounds = (summary["requested_seconds"], summary["requested_max_trades"])
        if index == 1:
            selected_scope, bounds = scope, selected_bounds
            require(bounds[0]*maximum <= observation.MAX_SECONDS
                    and bounds[1]*maximum <= observation.MAX_TRADES,
                    "aggregate selected bounds exceeded")
            ids = {symbol: epochs.CrossEpochIDs() for symbol in scope}
        require(scope == selected_scope and bounds == selected_bounds,
                "campaign scope or bounds changed")
        for row in report["trades"]:
            trade = row["trade"]
            ids[trade["symbol"]].add(index, trade)
        count += summary["count"]
        connections += trace["attempt_count"]
        readmissions += int(index > 1 and admitted)
        if normal:
            expected_stop = "window_ended"
        elif reason == "admission_failure":
            expected_stop = "admission_refused"
        elif reason == "stream_failure" and failure in TRANSIENT:
            expected_stop = "epoch_limit" if index == maximum else None
        else:
            expected_stop = "nonretryable_stream_failure"
        delay = epoch["next_delay_seconds"]
        if index < len(rows):
            require(expected_stop is None, "campaign continued after terminal epoch")
            integer(delay, DELAY, DELAY)
        else:
            require(expected_stop is not None and delay is None,
                    "campaign ended with pending reconnect")
        public.append({"epoch": index, "started_elapsed_ns": start, "ended_elapsed_ns": end,
                       "preceding_epoch_end_to_start_ns": start-previous_end if index > 1 else None,
                       "next_delay_seconds": delay, "startup": trace,
                       "admitted": admitted, "stop": summary["stop"], "count": summary["count"],
                       "observation_elapsed_ns": summary["observation_elapsed_ns"],
                       "normal_limit_and_all_symbols": summary["recorded_normal_limit_and_all_symbols"],
                       "scopes": summary["scopes"]})
        summaries.append({"epoch": index, "value": report, "review": summary})
        previous_end, previous_delay = end, delay or 0
    require(value["stop"] == expected_stop, "campaign stop mismatch")
    integer(value["observed_readmissions"], readmissions, readmissions)
    completed = expected_stop == "window_ended" and readmissions > 0 and public[-1]["normal_limit_and_all_symbols"]
    require(exit_status == (0 if completed else 1), "campaign exit status mismatch")
    require(count <= observation.MAX_TRADES and connections <= maximum*3, "aggregate budget exceeded")
    by_symbol = {symbol: state.report() for symbol, state in ids.items()}
    require(sum(item["recorded_rows"] for item in by_symbol.values()) == count,
            "campaign row accounting mismatch")
    return {"schema_version": 1, "kind": "offline_alpaca_iex_reconnect_review",
            "recorded_campaign_contract_verified": True, "selected_exit_status": exit_status,
            "recorded_exit_status_consistent": True, "recorded_reconnect_completion": completed,
            "recorded_stop": expected_stop, "selected_scope": selected_scope,
            "max_epochs": maximum, "epoch_count": len(rows),
            "requested_seconds_per_epoch": bounds[0], "requested_max_trades_per_epoch": bounds[1],
            "recorded_connections_attempted": connections, "recorded_readmissions": readmissions,
            "recorded_rows_including_repeats": count, "recorded_elapsed_ns": elapsed,
            "recorded_wall_delta_ns": wall_end-wall_start, "epochs": public,
            "adjacent_epochs": [epochs.transition(a, b) for a, b in zip(summaries, summaries[1:])],
            "cross_epoch_id_accounting": by_symbol,
            "independent_execution_verified": False, "exit_status_authenticated": False,
            "actual_reconnect_verified": False, "rate_limit_recovery_verified": False,
            "deduplication_performed": False, **{key: False for key in CLAIMS}}


def selected(root, digest, exit_status):
    require(type(digest) is str and observation.DIGEST.fullmatch(digest), "invalid selected digest")
    with pinned_directory(root) as directory:
        raw = directory.read("reconnect.json", observation.MAX_BYTES, digest)
        result = review(epochs.decode(raw), exit_status)
    return {**result, "receipt_sha256": digest, "selected_receipt_bytes_verified": True}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--sha256", required=True)
    parser.add_argument("--exit-status", type=int, choices=(0, 1), required=True)
    args = parser.parse_args(argv)
    try:
        result = selected(args.root, args.sha256, args.exit_status)
    except (ValueError, OSError, TypeError, KeyError, AttributeError, RecursionError, OverflowError):
        print("Alpaca reconnect review refused", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, indent=2, allow_nan=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
