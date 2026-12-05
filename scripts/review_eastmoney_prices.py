#!/usr/bin/env python3
"""Exact price-field diagnostics over digest-selected Eastmoney baseline windows.

A recorded UTC+8 date bucket is not an exchange session or trading calendar.
These observations are not executable quotes, trade ticks, or returns.
"""
import argparse
from collections import Counter
import json
from pathlib import Path
import sys

import probe_eastmoney_quotes as probe
import qualify_eastmoney_sustained as sustained
import review_eastmoney_campaign as campaign

require = sustained.require
FIELDS = {"last": "f43", "high": "f44", "low": "f45",
          "open": "f46", "previous_close": "f60"}
SCALE = 28
UNIT = 10**SCALE
DAY_SECONDS = 86400
DATE_OFFSET_SECONDS = 8*3600
RELATIONS = ("advanced", "duplicate", "conflicting", "regressed")
DIRECTIONS = ("up", "down", "unchanged")
COMPARISON_CLASSES = ("same_date_advanced", "different_date_advanced",
                      "same_timestamp_duplicate", "same_timestamp_conflicting",
                      "regressed")
FLAGS = ("scale_changed", "normalized_price_changed", "opening_price_changed",
         "previous_close_changed", "high_decreased", "low_increased")


def decimal_text(value):
    require(type(value) is int, "noninteger normalized price")
    sign = "-" if value < 0 else ""
    whole, fraction = divmod(abs(value), UNIT)
    tail = f"{fraction:0{SCALE}d}".rstrip("0")
    return sign + str(whole) + ("."+tail if tail else "")


def price_units(data):
    scale = data["f59"]
    require(type(scale) is int and 0 <= scale <= SCALE, "invalid price scale")
    result = {}
    for field, raw_field in FIELDS.items():
        raw = data[raw_field]
        require(type(raw) is int and 0 < raw < 2**63, "invalid raw price")
        result[field] = raw * 10**(SCALE-scale)
    return result


def date_bucket(stamp):
    # Numeric day index avoids platform datetime limits; UTC+8 is a
    # fixed offset convention for these mainland-listed instruments.
    require(type(stamp) is int and stamp > 0, "invalid source timestamp")
    return (stamp + DATE_OFFSET_SECONDS) // DAY_SECONDS


def direction(delta):
    return "up" if delta > 0 else "down" if delta < 0 else "unchanged"


def observation(row, scope, sample):
    _, _, received, data = sustained.validate_attempt(row, scope, sample)
    if data is None:
        return None
    return {"sample": sample, "received": received, "data": data,
            "units": price_units(data), "date_bucket": date_bucket(data["f86"]),
            "body_sha256": row["body_sha256"]}


def describe(item):
    return {"sample": item["sample"], "body_sha256": item["body_sha256"],
            "recorded_received_unix_seconds": item["received"],
            "source_timestamp": item["data"]["f86"],
            "source_utc_plus_8_day_index": item["date_bucket"],
            "scale": item["data"]["f59"],
            "raw_prices": {field: item["data"][key] for field, key in FIELDS.items()},
            "normalized_prices": {field: decimal_text(value)
                                  for field, value in item["units"].items()}}


def compare(previous, current, *, between_windows=False, failed_attempts=None):
    a, b = previous["data"], current["data"]
    stamp_delta = b["f86"]-a["f86"]
    if stamp_delta > 0:
        relation = "advanced"
        category = ("same_date_advanced" if current["date_bucket"] == previous["date_bucket"]
                    else "different_date_advanced")
    elif stamp_delta == 0:
        relation = "duplicate" if a == b else "conflicting"
        category = "same_timestamp_" + relation
    else:
        relation = category = "regressed"
    require((between_windows and failed_attempts is None) or
            (not between_windows and type(failed_attempts) is int and
             0 <= failed_attempts <= sustained.ATTEMPTS-2),
            "invalid comparison gap")
    deltas = {field: current["units"][field]-previous["units"][field] for field in FIELDS}
    # Only advancing observations in the same recorded date bucket are
    # eligible for directional extrema/open/previous-close diagnostics.
    eligible = category == "same_date_advanced"
    flags = {
        "scale_changed": a["f59"] != b["f59"],
        "normalized_price_changed": any(deltas.values()),
        "opening_price_changed": deltas["open"] != 0 if eligible else None,
        "previous_close_changed": deltas["previous_close"] != 0 if eligible else None,
        "high_decreased": deltas["high"] < 0 if eligible else None,
        "low_increased": deltas["low"] > 0 if eligible else None,
    }
    # Do not output a directional movement for conflicting/regressed
    # source timestamps. Raw/normalized endpoints remain inspectable.
    return {"from": describe(previous), "to": describe(current),
            "source_timestamp_delta_seconds": stamp_delta,
            "relation": relation, "comparison_class": category,
            "between_windows": between_windows,
            "intervening_recorded_failed_attempts": failed_attempts,
            "same_recorded_date_directional_diagnostics": eligible,
            "normalized_price_deltas": ({field: decimal_text(value) for field, value in deltas.items()}
                                        if eligible else None),
            "last_price_direction": direction(deltas["last"]) if eligible else None,
            "flags": flags}


class Counts:
    def __init__(self):
        self.categories = Counter()
        self.relations = Counter()
        self.directions = Counter()
        self.flags = Counter()
        self.transitions = 0
        self.comparable = 0
        self.with_failed_attempts = 0
        self.last_delta = 0

    def add(self, row):
        self.transitions += 1
        self.categories[row["comparison_class"]] += 1
        self.relations[row["relation"]] += 1
        if row["intervening_recorded_failed_attempts"]:
            self.with_failed_attempts += 1
        if row["same_recorded_date_directional_diagnostics"]:
            self.comparable += 1
            self.directions[row["last_price_direction"]] += 1
            # Endpoints remain exact integers; don't reparse display decimals.
            self.last_delta += (row["to"]["raw_prices"]["last"] *
                                10**(SCALE-row["to"]["scale"]) -
                                row["from"]["raw_prices"]["last"] *
                                10**(SCALE-row["from"]["scale"]))
        for flag, value in row["flags"].items():
            self.flags[flag] += int(value is True)

    def merge(self, other):
        for key in ("categories", "relations", "directions", "flags"):
            getattr(self, key).update(getattr(other, key))
        for key in ("transitions", "comparable", "with_failed_attempts", "last_delta"):
            setattr(self, key, getattr(self, key)+getattr(other, key))

    def report(self):
        require(sum(self.categories.values()) == sum(self.relations.values()) == self.transitions
                and sum(self.directions.values()) == self.comparable
                and self.categories["same_date_advanced"] == self.comparable,
                "price transition accounting mismatch")
        return {"transitions": self.transitions,
                "same_recorded_date_advancing_transitions": self.comparable,
                "transitions_with_recorded_failures": self.with_failed_attempts,
                "comparison_classes": {key: self.categories[key] for key in COMPARISON_CLASSES},
                "source_relations": {key: self.relations[key] for key in RELATIONS},
                "last_price_directions": {key: self.directions[key] for key in DIRECTIONS},
                "flag_counts": {key: self.flags[key] for key in FLAGS},
                # Sum is a descriptive sum of selected differences, not a
                # return, continuous movement, or investment performance.
                "sum_selected_same_date_last_price_deltas":
                    decimal_text(self.last_delta) if self.comparable else None}


def analyze_scope(records, scope, summary):
    successful = []
    transitions = []
    counts = Counts()
    for sample, row in enumerate(records):
        current = observation(row, scope, sample)
        if current is None:
            continue
        if successful:
            previous = successful[-1]
            change = compare(previous, current,
                             failed_attempts=current["sample"]-previous["sample"]-1)
            require(change["relation"] in ("advanced", "duplicate"),
                    "unqualified within-window source transition")
            counts.add(change)
            transitions.append(change)
        successful.append(current)
    require(len(successful) == summary["successful_responses"]
            and counts.transitions == len(successful)-1
            and counts.relations["advanced"] == summary["advancing_observations"]
            and counts.relations["duplicate"] == summary["duplicates"],
            "within-window price accounting mismatch")
    return {"successful_responses": len(successful), "first": describe(successful[0]),
            "last": describe(successful[-1]), "transitions": transitions,
            "totals": counts.report()}, counts, (successful[0], successful[-1])


class PriceCampaign(campaign.Campaign):
    def __init__(self):
        super().__init__()
        self.price_windows = []
        self.within = {scope: Counts() for scope in probe.SCOPES}
        self.between = {scope: Counts() for scope in probe.SCOPES}
        self.edges = {}

    def add(self, selected, raw):
        # The base implementation validates the entire canonical window,
        # exact source scope and timestamp/order contract first.
        super().add(selected, raw)
        receipt = campaign.decode(raw)
        summaries = sustained.validate(receipt)
        result = {}
        for i, scope in enumerate(probe.SCOPES):
            rows = receipt["records"][i*sustained.ATTEMPTS:(i+1)*sustained.ATTEMPTS]
            detail, counts, (first, last) = analyze_scope(rows, scope, summaries[i])
            self.within[scope].merge(counts)
            boundary = None
            if scope in self.edges:
                boundary = compare(self.edges[scope], first, between_windows=True)
                original = self.windows[-1]["scopes"][scope]["boundary_from_previous_window"]
                require(boundary["relation"] == original["kind"] and
                        boundary["source_timestamp_delta_seconds"] ==
                        original["source_timestamp_delta_seconds"], "boundary mismatch")
                self.between[scope].add(boundary)
            self.edges[scope] = last
            result[scope] = {**detail, "boundary_from_previous_window": boundary}
        self.price_windows.append({"receipt_sha256": selected, "scopes": result})

    def report(self, selected):
        original = super().report(selected)
        require(len(self.price_windows) == original["window_count"], "price window mismatch")
        totals = {}
        for scope in probe.SCOPES:
            within, between = self.within[scope], self.between[scope]
            expected = original["scopes"][scope]
            require(within.transitions == expected["within_window_totals"]["successful_responses"]
                    - original["window_count"]
                    and between.transitions == original["window_count"]-1
                    and all(between.relations[key] == expected["between_window_boundary_counts"][key]
                            for key in RELATIONS), "campaign price accounting mismatch")
            totals[scope] = {"within_window": within.report(), "between_windows": between.report()}
        return {"schema_version": 1, "kind": "offline_eastmoney_campaign_price_review",
                "manifest_sha256": selected, "window_count": len(self.price_windows),
                "windows": self.price_windows, "scopes": totals,
                "price_normalization": {"basis": "raw_integer_times_10_to_negative_f59",
                                        "max_decimal_places": SCALE},
                "source_date_bucket": {"offset_seconds": DATE_OFFSET_SECONDS,
                                       "day_seconds": DAY_SECONDS, "epoch": "unix"},
                "selected_bytes_verified": True, "recorded_window_contracts_verified": True,
                "recorded_price_diagnostics_performed": True,
                "exchange_session_verified": False, "corporate_action_verified": False,
                "continuous_coverage_verified": False, "live_source_authenticated": False,
                "executable_quote_qualified": False, "market_event_qualified": False,
                "reconnect_qualified": False, "deployment_authorized": False}


def review(manifest, selected):
    return campaign.review(manifest, selected, campaign_factory=PriceCampaign)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("manifest", type=Path)
    parser.add_argument("--sha256", required=True)
    args = parser.parse_args(argv)
    try:
        result = review(args.manifest, args.sha256)
    except (OSError, ValueError, TypeError, KeyError, AttributeError, ArithmeticError,
            RecursionError):
        print("Eastmoney campaign price review refused", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, indent=2, allow_nan=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
