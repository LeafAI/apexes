#!/usr/bin/env python3
"""Review a bounded selection of separate Alpaca IEX subscription observations.

The operator orders the reports; no live subscription or retry is performed.
Neither chronological receipt order nor continuity is independently attested.
"""
import argparse
from collections import Counter
import json
from pathlib import Path
import sys

from depth_evidence_pinning import pinned_directory
from production_release_gate import unique_pairs, refuse_noninteger
import review_alpaca_observation as observation

require = observation.require
MAX_EPOCHS = 4
MAX_MANIFEST = 4096
MANIFEST = "epochs.json"
ID_CLASSES = ("matching_first_normalized_record", "differing_from_first_normalized_record")


def decode(raw):
    require(raw.endswith(b"\n"), "incomplete selected JSON")
    return json.loads(raw.decode("utf-8"), object_pairs_hook=unique_pairs,
                      parse_float=refuse_noninteger, parse_constant=refuse_noninteger)


def manifest(raw):
    value = decode(raw)
    observation.exact(value, ("schema_version", "kind", "epochs"))
    observation.integer(value["schema_version"], 1, 1)
    require(value["kind"] == "alpaca_iex_selected_epochs", "wrong selected manifest kind")
    epochs = value["epochs"]
    require(type(epochs) is list and 2 <= len(epochs) <= MAX_EPOCHS,
            "invalid epoch count")
    digests = set()
    for index, entry in enumerate(epochs, 1):
        observation.exact(entry, ("epoch", "sha256", "exit_status"))
        observation.integer(entry["epoch"], index, index)
        digest = entry["sha256"]
        require(type(digest) is str and observation.DIGEST.fullmatch(digest)
                and digest not in digests, "invalid or repeated epoch digest")
        digests.add(digest)
        observation.integer(entry["exit_status"], 0, 1)
    return epochs


def scope_identity(value):
    return {symbol: entry["listing_venue"] for symbol, entry in value["scope"].items()}


def time_class(before, after):
    if before is None or after is None:
        return "missing"
    return "advanced" if after > before else "equal" if after == before else "regressed"


def difference(before, after):
    return None if before is None or after is None else after-before


def transition(previous, current):
    """Wall-clock comparisons are signed and not inferred reconnect delays."""
    old, new = previous["review"], current["review"]
    before = observation.timestamp(previous["value"]["ended_at"])
    after = observation.timestamp(current["value"]["subscription_started_at"])
    by_symbol = {}
    for symbol, old_scope in old["scopes"].items():
        new_scope = new["scopes"][symbol]
        old_last, new_first = (old_scope["last_source_unix_ns"],
                               new_scope["first_source_unix_ns"])
        old_max, new_min = (old_scope["maximum_source_unix_ns"],
                           new_scope["minimum_source_unix_ns"])
        by_symbol[symbol] = {
            "last_to_first_source_time_class": time_class(old_last, new_first),
            "last_to_first_source_delta_ns": difference(old_last, new_first),
            "previous_max_to_next_min_delta_ns": difference(old_max, new_min),
            "source_ranges_overlap_or_touch": (
                None if either_scope_empty(old_scope, new_scope) else
                old_scope["minimum_source_unix_ns"] <= new_scope["maximum_source_unix_ns"]
                and new_min <= old_max),
            "previous_count": old_scope["count"],
            "next_count": new_scope["count"],
        }
    reason = old["stop"]["reason"]
    failure = old["stop"].get("failure")
    return {
        "from_epoch": previous["epoch"],
        "to_epoch": current["epoch"],
        "previous_stop": old["stop"],
        "previous_exit_status": old["selected_exit_status"],
        "next_exit_status": new["selected_exit_status"],
        "recorded_end_to_next_subscription_wall_delta_ns": after-before,
        "recorded_wall_order": time_class(before, after),
        "next_admitted": current["value"]["observation_started_at"] is not None,
        "next_observed_all_symbols": new["observed_all_symbols"],
        "next_normal_limit_and_all_symbols": new["recorded_normal_limit_and_all_symbols"],
        # A later selected report is not an instruction or proof of automatic retry.
        "prior_access_or_rate_refusal": reason in ("admission_failure", "stream_failure")
        and failure in ("credential", "authentication", "entitlement", "limit", "slow_client"),
        "scopes": by_symbol,
    }


def either_scope_empty(old_scope, new_scope):
    return old_scope["count"] == 0 or new_scope["count"] == 0


class CrossEpochIDs:
    """Compare identities only within one selected symbol across report epochs."""
    def __init__(self):
        self.first = {}
        self.epochs = Counter()
        self.count = 0
        self.within = 0
        self.cross = 0
        self.cross_distinct = set()
        self.matches = Counter()
        self.first_epoch_counts = Counter()
        self.origin_to_later = Counter()
        self.origin_to_later_ids = {}

    def add(self, epoch, trade):
        identity = trade["trade_id"]
        fingerprint = (observation.timestamp(trade["timestamp"], positive=True),
                       observation.decimal_units(trade["price"]),
                       observation.decimal_units(trade["quantity"], shares=True))
        self.count += 1
        self.epochs[epoch] += 1
        prior = self.first.get(identity)
        if prior is None:
            self.first[identity] = (epoch, fingerprint)
            self.first_epoch_counts[epoch] += 1
        elif prior[0] == epoch:
            self.within += 1
        else:
            self.cross += 1
            self.cross_distinct.add(identity)
            key = ID_CLASSES[0] if fingerprint == prior[1] else ID_CLASSES[1]
            self.matches[key] += 1
            pair = prior[0], epoch
            self.origin_to_later[pair] += 1
            self.origin_to_later_ids.setdefault(pair, set()).add(identity)

    def report(self):
        require(self.count == len(self.first)+self.within+self.cross,
                "cross-epoch identity accounting mismatch")
        require(sum(self.matches.values()) == self.cross,
                "cross-epoch match accounting mismatch")
        require(sum(self.first_epoch_counts.values()) == len(self.first)
                and sum(self.origin_to_later.values()) == self.cross,
                "epoch origin accounting mismatch")
        return {
            "recorded_rows": self.count,
            "distinct_recorded_trade_ids": len(self.first),
            "repeat_rows_in_first_occurrence_epoch": self.within,
            "rows_repeating_id_from_earlier_epoch": self.cross,
            "distinct_ids_repeated_across_epochs": len(self.cross_distinct),
            "cross_epoch_repeat_rows": {key:self.matches[key] for key in ID_CLASSES},
            "rows_by_epoch": {str(epoch): count for epoch, count in sorted(self.epochs.items())},
            "first_seen_ids_by_epoch": {str(epoch):count for epoch,count in
                                        sorted(self.first_epoch_counts.items())},
            "first_seen_to_later_epoch": [
                {"first_seen_epoch":a, "later_epoch":b, "repeat_rows":count,
                 "distinct_ids":len(self.origin_to_later_ids[a,b])}
                for (a,b),count in sorted(self.origin_to_later.items())
            ],
        }


def review_epochs(epochs):
    require(2 <= len(epochs) <= MAX_EPOCHS, "invalid selected epochs")
    expected_scope = scope_identity(epochs[0]["value"])
    ids = {symbol: CrossEpochIDs() for symbol in expected_scope}
    stops = Counter()
    failures = Counter()
    public_epochs = []
    previous = None
    boundaries = []
    total = completed = admitted = 0
    for index, epoch in enumerate(epochs, 1):
        require(epoch["epoch"] == index, "epoch order mismatch")
        value, review = epoch["value"], epoch["review"]
        require(scope_identity(value) == expected_scope,
                "selected epoch scope or listing venue changed")
        total += review["count"]
        require(total <= MAX_EPOCHS*observation.MAX_TRADES, "selected trade budget exceeded")
        completed += int(review["recorded_normal_limit_and_all_symbols"])
        admitted += int(value["observation_started_at"] is not None)
        stops[review["stop"]["reason"]] += 1
        if "failure" in review["stop"]:
            failures[review["stop"]["failure"]] += 1
        for row in value["trades"]:
            trade = row["trade"]
            ids[trade["symbol"]].add(index, trade)
        public_epochs.append({
            "epoch": index,
            "receipt_sha256": epoch["sha256"],
            "recorded_exit_status": review["selected_exit_status"],
            "admitted": value["observation_started_at"] is not None,
            "stop": review["stop"],
            "count": review["count"],
            "observed_all_symbols": review["observed_all_symbols"],
            "normal_limit_and_all_symbols": review["recorded_normal_limit_and_all_symbols"],
            "requested_seconds": review["requested_seconds"],
            "requested_max_trades": review["requested_max_trades"],
            "subscription_elapsed_ns": review["subscription_elapsed_ns"],
            "observation_elapsed_ns": review["observation_elapsed_ns"],
            "scopes": review["scopes"],
        })
        if previous is not None:
            boundaries.append(transition(previous,epoch))
        previous = epoch
    by_symbol = {symbol: state.report() for symbol,state in ids.items()}
    require(sum(x["recorded_rows"] for x in by_symbol.values()) == total,
            "campaign row count mismatch")
    require(sum(stops.values()) == len(epochs), "epoch stop count mismatch")
    require(len(boundaries) == len(epochs)-1, "epoch transition count mismatch")
    for item in public_epochs:
        require(sum(state.epochs[item["epoch"]] for state in ids.values()) == item["count"],
                "epoch row count mismatch")
    return {
        "schema_version": 1,
        "kind": "offline_alpaca_iex_selected_epochs_review",
        "selected_scope": expected_scope,
        "epoch_count": len(epochs),
        "admitted_epochs": admitted,
        "normal_limit_and_all_symbols_epochs": completed,
        "other_epochs": len(epochs)-completed,
        "recorded_rows_including_repeats": total,
        "stop_counts": dict(sorted(stops.items())),
        "failure_class_counts": dict(sorted(failures.items())),
        "epochs": public_epochs,
        "adjacent_selected_epochs": boundaries,
        "cross_epoch_id_accounting": by_symbol,
        "selected_manifest_order_preserved": True,
        "all_selected_report_contracts_verified": True,
        "independent_execution_verified": False,
        "exit_status_authenticated": False,
        "actual_reconnect_verified": False,
        "automatic_retry_performed": False,
        "rate_limit_recovery_verified": False,
        "source_completeness_verified": False,
        "continuity_verified": False,
        "deduplication_performed": False,
        "independent_provenance_verified": False,
        "deployment_authorized": False,
    }


def selected(root, digest):
    require(type(digest) is str and observation.DIGEST.fullmatch(digest),
            "invalid selected manifest digest")
    with pinned_directory(root) as directory:
        entries = manifest(directory.read(MANIFEST, MAX_MANIFEST, digest))
        # Pin every selected leaf before parsing any observation. A later
        # report may not be replaced even before its first content read.
        children = [directory.child(f"epoch-{entry['epoch']:02d}") for entry in entries]
        leaves = [child.pin("observation.json") for child in children]
        epochs = []
        for entry, leaf in zip(entries, leaves):
            raw = leaf.read(observation.MAX_BYTES, entry["sha256"])
            value = decode(raw)
            result = observation.review(value, entry["exit_status"])
            epochs.append({**entry, "value":value, "review":result})
        result = review_epochs(epochs)
    return {**result, "manifest_sha256":digest, "selected_receipt_bytes_verified":True}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--sha256", required=True)
    args = parser.parse_args(argv)
    try:
        result = selected(args.root,args.sha256)
    except (ValueError,OSError,TypeError,KeyError,RecursionError,OverflowError):
        print("Alpaca selected epoch review refused",file=sys.stderr)
        return 1
    print(json.dumps(result,sort_keys=True,indent=2,allow_nan=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
