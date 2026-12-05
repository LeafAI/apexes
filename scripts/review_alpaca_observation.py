#!/usr/bin/env python3
"""Offline review of a selected bounded normalized Alpaca IEX observation.

The digest and process exit status are separately supplied operator inputs.
No credential, network, raw frame or exchange completeness claim.
"""
import argparse
import datetime
import json
from pathlib import Path
import re
import sys

from depth_evidence_pinning import pinned_directory
from production_release_gate import unique_pairs, refuse_noninteger

MAX_BYTES = 8 * 1024 * 1024
MAX_TRADES = 10_000
MAX_SECONDS = 600
MAX_U64 = 2**64-1
MAX_DECIMAL = 2**96-1
NS = 1_000_000_000
DECIMAL_UNIT = 10**28
SYMBOL = re.compile(r"[A-Z][A-Z0-9]{0,11}")
TRADE_ID = re.compile(r"V:(0|[1-9][0-9]{0,19})")
DECIMAL = re.compile(r"(0|[1-9][0-9]{0,28})(?:\.([0-9]{1,28}))?")
UTC = re.compile(r"([0-9]{4})-([0-9]{2})-([0-9]{2})T([0-9]{2}):([0-9]{2}):([0-9]{2})(?:\.([0-9]{3}|[0-9]{6}|[0-9]{9}))?Z")
DIGEST = re.compile(r"[0-9a-f]{64}")
VENUES = ("Nasdaq", "Nyse")
FAILURES = ("scope", "credential", "busy", "transport", "timeout", "protocol",
            "authentication", "entitlement", "limit", "slow_client", "correction", "disconnected")
CLAIMS = ("raw_wire_retained", "source_completeness_verified", "continuity_verified",
          "independent_provenance_verified", "deployment_authorized")
SCOPE_FIELDS = ("listing_venue", "count", "first_source_time", "last_source_time",
                "min_source_time", "max_source_time", "source_time_regressions")


def require(condition, message):
    if not condition:
        raise ValueError(message)


def exact(value, fields):
    require(type(value) is dict and set(value) == set(fields), "unexpected fields")


def integer(value, minimum, maximum):
    require(type(value) is int and minimum <= value <= maximum, "integer outside bounds")
    return value


def timestamp(value, *, positive=False):
    # Chrono emits UTC Z with no fraction or 3/6/9 fractional digits.
    require(type(value) is str, "timestamp is not a string")
    match = UTC.fullmatch(value)
    require(match is not None, "invalid UTC timestamp")
    year, month, day, hour, minute, second = map(int, match.groups()[:6])
    # Leap seconds are not admitted by the adapter for source timestamps.
    # The supported review range is explicit four-digit Gregorian years.
    dt = datetime.datetime(year, month, day, hour, minute, second, tzinfo=datetime.timezone.utc)
    epoch = datetime.datetime(1970, 1, 1, tzinfo=datetime.timezone.utc)
    delta = dt-epoch
    secs = delta.days*86400 + delta.seconds
    fraction = match[7] or ""
    require(not positive or secs > 0, "nonpositive source timestamp")
    return secs*NS + int(fraction.ljust(9, "0") or "0")


def decimal_units(value, *, shares=False):
    require(type(value) is str and len(value) <= 58, "invalid decimal string")
    match = DECIMAL.fullmatch(value)
    require(match is not None, "invalid fixed decimal")
    whole, fraction = match[1], match[2] or ""
    coefficient = int(whole+fraction)
    require(0 < coefficient <= MAX_DECIMAL, "decimal outside native bounds")
    if shares:
        require(not fraction and coefficient <= MAX_U64, "nonintegral or oversized shares")
        return coefficient
    return coefficient*10**(28-len(fraction))


def display_units(value):
    whole, fraction = divmod(value, DECIMAL_UNIT)
    tail = f"{fraction:028d}".rstrip("0")
    return str(whole)+("."+tail if tail else "")


def validate_scope(value):
    require(type(value) is dict and 1 <= len(value) <= 30, "invalid selected scope size")
    result = {}
    for symbol, summary in value.items():
        require(type(symbol) is str and SYMBOL.fullmatch(symbol), "invalid selected symbol")
        exact(summary, SCOPE_FIELDS)
        require(summary["listing_venue"] in VENUES, "invalid selected listing venue")
        integer(summary["count"], 0, MAX_TRADES)
        integer(summary["source_time_regressions"], 0, MAX_TRADES)
        for key in SCOPE_FIELDS[2:6]:
            if summary[key] is not None:
                timestamp(summary[key], positive=True)
        result[symbol] = Symbol(summary["listing_venue"])
    return result


class Symbol:
    def __init__(self, venue):
        self.venue = venue
        self.count = 0
        self.first = self.last = self.minimum = self.maximum = None
        self.regressions = 0
        self.equal_times = 0
        self.first_elapsed = self.last_elapsed = None
        self.shares = 0
        self.min_price = self.max_price = None
        self.identities = {}
        self.repeated_ids = 0
        self.repeated_matching = 0
        self.repeated_conflicting = 0

    def record(self, trade, source, elapsed, price, shares, identity):
        if self.count:
            self.regressions += int(source < self.last)
            self.equal_times += int(source == self.last)
        else:
            self.first = source
            self.first_elapsed = elapsed
        self.last = source
        self.last_elapsed = elapsed
        self.minimum = source if self.minimum is None else min(self.minimum, source)
        self.maximum = source if self.maximum is None else max(self.maximum, source)
        self.min_price = price if self.min_price is None else min(self.min_price, price)
        self.max_price = price if self.max_price is None else max(self.max_price, price)
        self.shares += shares
        self.count += 1
        # IDs are not assumed globally unique. Compare only within each
        # selected symbol, and against the first occurrence, never dedup.
        fingerprint = (source, price, shares)
        if identity in self.identities:
            self.repeated_ids += 1
            if fingerprint == self.identities[identity]:
                self.repeated_matching += 1
            else:
                self.repeated_conflicting += 1
        else:
            self.identities[identity] = fingerprint

    def verify(self, selected):
        require(selected["count"] == self.count
                and selected["source_time_regressions"] == self.regressions,
                "recorded symbol counts mismatch")
        for key, expected in zip(SCOPE_FIELDS[2:6],
                                 (self.first, self.last, self.minimum, self.maximum)):
            value = selected[key]
            require((None if value is None else timestamp(value, positive=True)) == expected,
                    "recorded symbol source time mismatch")

    def report(self):
        require(self.repeated_ids == self.repeated_matching+self.repeated_conflicting,
                "identity accounting mismatch")
        return {"listing_venue": self.venue, "count": self.count,
                "source_time_regressions": self.regressions, "equal_source_time_transitions": self.equal_times,
                "first_observed_elapsed_ns": self.first_elapsed,
                "last_observed_elapsed_ns": self.last_elapsed,
                "first_source_unix_ns": self.first, "last_source_unix_ns": self.last,
                "minimum_source_unix_ns": self.minimum, "maximum_source_unix_ns": self.maximum,
                "minimum_normalized_price": display_units(self.min_price) if self.count else None,
                "maximum_normalized_price": display_units(self.max_price) if self.count else None,
                "sum_recorded_shares_including_repeats": self.shares,
                "distinct_recorded_trade_ids": len(self.identities),
                "repeated_trade_ids": self.repeated_ids,
                "repeated_ids_matching_first_normalized_observation": self.repeated_matching,
                "repeated_ids_differing_from_first_normalized_observation": self.repeated_conflicting}


def trade_row(row, ordinal, symbols, elapsed_limit, previous_elapsed):
    exact(row, ("ordinal", "observed_elapsed_ns", "trade"))
    integer(row["ordinal"], ordinal, ordinal)
    elapsed = integer(row["observed_elapsed_ns"], previous_elapsed, elapsed_limit)
    trade = row["trade"]
    exact(trade, ("symbol", "venue", "price", "quantity", "side", "trade_id", "timestamp"))
    symbol = trade["symbol"]
    require(type(symbol) is str and symbol in symbols, "trade outside selected scope")
    selected = symbols[symbol]
    require(trade["venue"] == selected.venue and trade["side"] is None,
            "trade listing identity or inferred side mismatch")
    identity = trade["trade_id"]
    require(type(identity) is str and TRADE_ID.fullmatch(identity)
            and int(identity[2:]) <= MAX_U64, "invalid source trade ID")
    source = timestamp(trade["timestamp"], positive=True)
    price = decimal_units(trade["price"])
    shares = decimal_units(trade["quantity"], shares=True)
    selected.record(trade, source, elapsed, price, shares, identity)
    return elapsed


def termination(value, count, limit, elapsed, duration, admitted, all_symbols, exit_status):
    stop = value["stop"]
    require(type(stop) is dict, "invalid stop record")
    reason = stop.get("reason")
    if reason in ("admission_failure", "stream_failure"):
        exact(stop, ("reason", "failure"))
        require(stop["failure"] in FAILURES, "unknown failure class")
    else:
        exact(stop, ("reason",))
        require(reason in ("duration_limit", "count_limit", "unexpected_eof"), "unknown stop reason")
    if reason == "admission_failure":
        require(not admitted and elapsed == 0 and count == 0, "admission failure has observations")
    else:
        require(admitted, "missing observation admission time")
        if reason == "count_limit":
            require(count == limit, "count limit mismatch")
        else:
            require(count < limit, "non-count stop reached count limit")
        if reason == "duration_limit":
            require(elapsed >= duration*NS, "duration limit ended early")
    completed = all_symbols and reason in ("duration_limit", "count_limit")
    require(exit_status == (0 if completed else 1), "selected exit status inconsistent with report")
    return completed


def review(value, exit_status):
    integer(exit_status, 0, 1)
    exact(value, ("schema_version", "kind", "feed", "source_exchange", "scope",
                  "requested_seconds", "requested_max_trades", "subscription_started_at",
                  "subscription_elapsed_ns", "observation_started_at", "observation_elapsed_ns",
                  "ended_at", "stop", "observed_all_symbols", "count", "trades", *CLAIMS))
    integer(value["schema_version"], 1, 1)
    require(value["kind"] == "alpaca_iex_normalized_observation" and value["feed"] == "iex"
            and value["source_exchange"] == "V", "wrong observation role")
    for claim in CLAIMS:
        require(value[claim] is False, "unsupported evidence claim")
    duration = integer(value["requested_seconds"], 1, MAX_SECONDS)
    limit = integer(value["requested_max_trades"], 1, MAX_TRADES)
    count = integer(value["count"], 0, limit)
    subscription = integer(value["subscription_elapsed_ns"], 0, MAX_U64)
    elapsed = integer(value["observation_elapsed_ns"], 0, MAX_U64)
    started = timestamp(value["subscription_started_at"])
    ended = timestamp(value["ended_at"])
    admitted = value["observation_started_at"] is not None
    observation_start = timestamp(value["observation_started_at"]) if admitted else None
    symbols = validate_scope(value["scope"])
    require(type(value["trades"]) is list and len(value["trades"]) == count, "trade count mismatch")
    previous_elapsed = 0
    for ordinal, row in enumerate(value["trades"], 1):
        previous_elapsed = trade_row(row, ordinal, symbols, elapsed, previous_elapsed)
    for symbol, selected in symbols.items():
        selected.verify(value["scope"][symbol])
    require(sum(symbol.count for symbol in symbols.values()) == count, "scope total mismatch")
    all_symbols = all(symbol.count > 0 for symbol in symbols.values())
    require(value["observed_all_symbols"] is all_symbols, "observed symbol flag mismatch")
    completed = termination(value, count, limit, elapsed, duration, admitted, all_symbols, exit_status)
    return {"schema_version": 1, "kind": "offline_alpaca_iex_observation_review",
            "recorded_report_contract_verified": True, "selected_exit_status": exit_status,
            "recorded_exit_status_consistent": True, "recorded_normal_limit_and_all_symbols": completed,
            "requested_seconds": duration, "requested_max_trades": limit,
            "count": count, "observed_all_symbols": all_symbols, "stop": value["stop"],
            "subscription_elapsed_ns": subscription, "observation_elapsed_ns": elapsed,
            # Clock movements are diagnostic only. Utc::now can move
            # backward; do not silently repair or compare it to monotonic time.
            "recorded_subscription_wall_delta_ns": observation_start-started if admitted else None,
            "recorded_observation_wall_delta_ns": ended-observation_start if admitted else None,
            "recorded_total_wall_delta_ns": ended-started,
            "scopes": {symbol: selected.report() for symbol, selected in symbols.items()},
            "independent_execution_verified": False, "exit_status_authenticated": False,
            **{claim: False for claim in CLAIMS}}


def selected(root, digest, exit_status):
    require(type(digest) is str and DIGEST.fullmatch(digest), "invalid selected digest")
    with pinned_directory(root) as directory:
        raw = directory.read("observation.json", MAX_BYTES, digest)
        require(raw.endswith(b"\n"), "incomplete report boundary")
        value = json.loads(raw.decode("utf-8"), object_pairs_hook=unique_pairs,
                           parse_float=refuse_noninteger, parse_constant=refuse_noninteger)
        result = review(value, exit_status)
    return {**result, "receipt_sha256": digest, "selected_receipt_bytes_verified": True}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--sha256", required=True)
    parser.add_argument("--exit-status", type=int, choices=(0, 1), required=True)
    args = parser.parse_args(argv)
    try:
        result = selected(args.root, args.sha256, args.exit_status)
    except (ValueError, OSError, TypeError, KeyError, RecursionError, OverflowError):
        print("Alpaca observation review refused", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, indent=2, allow_nan=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
