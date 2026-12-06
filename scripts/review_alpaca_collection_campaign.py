#!/usr/bin/env python3
"""Review separately selected bounded Alpaca IEX collections without network access."""
import argparse
from collections import Counter
import json
from pathlib import Path
import sys

from depth_evidence_pinning import pinned_directory
import qualify_alpaca_collection as collection
import alpaca_campaign_admission as admission
import alpaca_campaign_cadence as cadence
import alpaca_campaign_budget as budget
import alpaca_symbol_window_support as symbol_windows
import review_alpaca_epochs as epochs
import review_alpaca_observation as obs

MANIFEST = "campaign.json"
MAX_MANIFEST = 4096
MAX_COLLECTIONS = 4
CLAIMS = (
    "binary_execution_authenticated", "exit_status_authenticated",
    "independent_execution_verified", "independent_provenance_verified",
    "source_completeness_verified", "continuity_verified",
    "actual_reconnect_verified", "rate_limit_recovery_verified",
    "deduplication_performed", "deployment_authorized",
)


def manifest(raw):
    obs.require(type(raw) is bytes and 0 < len(raw) <= MAX_MANIFEST,
                "invalid campaign manifest size")
    value = epochs.decode(raw)
    obs.exact(value, ("schema_version", "kind", "collections"))
    obs.integer(value["schema_version"], 1, 1)
    obs.require(value["kind"] == "alpaca_iex_selected_collection_campaign",
                "wrong campaign manifest kind")
    entries = value["collections"]
    obs.require(type(entries) is list and 2 <= len(entries) <= MAX_COLLECTIONS,
                "invalid selected collection count")
    seen = set()
    for ordinal, entry in enumerate(entries, 1):
        obs.exact(entry, ("ordinal", "selection_sha256"))
        obs.integer(entry["ordinal"], ordinal, ordinal)
        selected = entry["selection_sha256"]
        obs.require(type(selected) is str and obs.DIGEST.fullmatch(selected)
                    and selected not in seen, "invalid or repeated selection digest")
        seen.add(selected)
    return entries


def unique_inventory(digests, leaves):
    obs.require(len(digests) == len(leaves), "selected inventory count mismatch")
    obs.require(len(set(digests)) == len(digests), "reused selected evidence digest")
    identities = [leaf.before[:2] for leaf in leaves]
    obs.require(len(set(identities)) == len(identities), "reused selected file identity")


def normalized_rows(marker, raw, result):
    """Expose only already-validated source records for cross-collection accounting."""
    value = epochs.decode(raw)
    if marker["mode"] == "single":
        return [(value, result["observation_review"], result["startup_review"])]
    public = result["observation_review"]["epochs"]
    obs.require(len(value["epochs"]) == len(public), "nested epoch count mismatch")
    return [(record["observation"], {
                **summary,
                "requested_seconds": result["observation_review"]["requested_seconds_per_epoch"],
                "requested_max_trades": result["observation_review"]["requested_max_trades_per_epoch"],
            }, summary["startup"])
            for record, summary in zip(value["epochs"], public)]


class Accounting:
    def __init__(self):
        self.admission = admission.Coverage()
        self.cadence = cadence.Coverage()
        self.budget = budget.Coverage()
        self.symbol_windows = symbol_windows.Coverage()
        self.ids = {symbol: epochs.CrossEpochIDs() for symbol in collection.SCOPE}
        self.stops = Counter()
        self.failures = Counter()
        self.startup_failures = Counter()
        self.mode_counts = Counter()
        self.binary_digests = set()
        self.rows = []
        self.boundaries = []
        self.previous = None
        self.epoch_count = self.trade_count = self.connection_count = 0
        self.admitted = self.positive = self.rate_refusals = 0
        self.requested_seconds = self.requested_rows = 0

    def add(self, ordinal, marker, result, reports):
        self.admission.add_collection(ordinal, marker["mode"], reports)
        self.cadence.add_collection(ordinal, marker["mode"], reports)
        self.budget.add_collection(ordinal, marker, reports)
        self.symbol_windows.add_collection(ordinal, marker["mode"], reports)
        self.mode_counts[marker["mode"]] += 1
        self.binary_digests.add(marker["binary_sha256"])
        maximum = marker["max_epochs"] or 1
        self.requested_seconds += maximum * marker["requested_seconds"]
        self.requested_rows += maximum * marker["requested_max_trades"]
        obs.require(self.requested_seconds <= MAX_COLLECTIONS * obs.MAX_SECONDS
                    and self.requested_rows <= MAX_COLLECTIONS * obs.MAX_TRADES,
                    "selected aggregate budget exceeded")
        self.positive += int(result["recorded_positive_collection"])
        row_count = connection_count = admitted_count = rate_refusals = 0
        symbol_counts = Counter()
        start = reports[0][0]["subscription_started_at"]
        end = reports[-1][0]["ended_at"]
        if self.previous is not None:
            prior = self.previous
            delta = obs.timestamp(start) - obs.timestamp(prior["ended_at"])
            self.boundaries.append({
                "from_collection": ordinal - 1, "to_collection": ordinal,
                "recorded_end_to_next_subscription_wall_delta_ns": delta,
                "recorded_wall_order": epochs.time_class(obs.timestamp(prior["ended_at"]),
                                                          obs.timestamp(start)),
                "previous_final_stop": prior["final_stop"],
                "next_first_epoch_admitted": reports[0][0]["observation_started_at"] is not None,
                "prior_rate_or_capacity_refusal":
                    prior["final_stop"].get("failure") in ("limit", "slow_client"),
            })
        for report, summary, startup in reports:
            self.epoch_count += 1
            admitted = report["observation_started_at"] is not None
            admitted_count += int(admitted)
            stop = summary["stop"]
            self.stops[stop["reason"]] += 1
            failure = stop.get("failure")
            if failure is not None:
                self.failures[failure] += 1
            rate_refusals += int(failure in ("limit", "slow_client"))
            for cause, count in startup["failure_counts"].items():
                self.startup_failures[cause] += count
            connection_count += startup["attempt_count"]
            row_count += summary["count"]
            for record in report["trades"]:
                trade = record["trade"]
                self.ids[trade["symbol"]].add(ordinal, trade)
                symbol_counts[trade["symbol"]] += 1
        obs.require(row_count == sum(symbol_counts.values()), "collection row accounting mismatch")
        self.trade_count += row_count
        self.connection_count += connection_count
        self.admitted += admitted_count
        self.rate_refusals += rate_refusals
        self.previous = {"ended_at": end, "final_stop": reports[-1][1]["stop"]}
        self.rows.append({
            "ordinal": ordinal, "mode": marker["mode"],
            "binary_sha256": marker["binary_sha256"],
            "recorded_exit_status": marker["exit_status"],
            "recorded_positive_collection": result["recorded_positive_collection"],
            "recorded_epoch_count": len(reports),
            "recorded_admitted_epochs": admitted_count,
            "recorded_connection_attempts": connection_count,
            "recorded_rate_or_capacity_refusals": rate_refusals,
            "recorded_rows_including_repeats": row_count,
            "recorded_symbol_counts": {symbol: symbol_counts[symbol] for symbol in collection.SCOPE},
            "recorded_final_stop": self.previous["final_stop"],
        })

    def summary(self):
        ids = {}
        for symbol, state in self.ids.items():
            report = state.report()
            report["repeat_rows_in_first_occurrence_collection"] = report.pop(
                "repeat_rows_in_first_occurrence_epoch")
            report["rows_repeating_id_from_earlier_collection"] = report.pop(
                "rows_repeating_id_from_earlier_epoch")
            report["distinct_ids_repeated_across_collections"] = report.pop(
                "distinct_ids_repeated_across_epochs")
            report["cross_collection_repeat_rows"] = report.pop("cross_epoch_repeat_rows")
            report["rows_by_collection"] = report.pop("rows_by_epoch")
            report["first_seen_ids_by_collection"] = report.pop("first_seen_ids_by_epoch")
            report["first_seen_to_later_collection"] = [
                {"first_seen_collection": row["first_seen_epoch"],
                 "later_collection": row["later_epoch"],
                 "repeat_rows": row["repeat_rows"], "distinct_ids": row["distinct_ids"]}
                for row in report.pop("first_seen_to_later_epoch")]
            ids[symbol] = report
        obs.require(sum(state["recorded_rows"] for state in ids.values()) == self.trade_count,
                    "campaign row accounting mismatch")
        obs.require(sum(self.stops.values()) == self.epoch_count
                    and len(self.boundaries) == len(self.rows)-1,
                    "campaign epoch accounting mismatch")
        obs.require(self.trade_count <= self.requested_rows
                    and self.connection_count <= self.epoch_count*3,
                    "campaign observation budget exceeded")
        admission_coverage = self.admission.summarize()
        obs.require(admission_coverage["selected_epoch_count"] == self.epoch_count
                    and admission_coverage["recorded_connection_attempts"] == self.connection_count
                    and admission_coverage["recorded_admitted_epochs"] == self.admitted
                    and admission_coverage["recorded_attempt_failure_counts"] == dict(self.startup_failures)
                    and admission_coverage["recorded_rows_by_symbol"] ==
                    {symbol: state["recorded_rows"] for symbol, state in ids.items()}
                    and sum(sum(row.values()) for row in
                            admission_coverage["rate_or_capacity_refusals_by_stage"].values()) == self.rate_refusals,
                    "campaign admission coverage mismatch")
        cadence_coverage = self.cadence.summarize()
        obs.require(cadence_coverage["all_rows"]["epochs"] == self.epoch_count
                    and cadence_coverage["all_rows"]["recorded_rows_including_repeats"] == self.trade_count
                    and cadence_coverage["all_rows"]["epoch_support_counts"]["not_admitted"]
                        == self.epoch_count-self.admitted
                    and {symbol: state["recorded_rows_including_repeats"]
                         for symbol, state in cadence_coverage["per_symbol"].items()}
                        == {symbol: state["recorded_rows"] for symbol, state in ids.items()},
                    "campaign cadence coverage mismatch")
        budget_coverage = self.budget.report(admission_coverage, cadence_coverage, self.rows,
                                             self.requested_seconds, self.requested_rows, dict(self.stops))
        return {
            "symbol_window_support": self.symbol_windows.report(cadence_coverage, budget_coverage),
            "admission_coverage": admission_coverage,
            "observation_cadence": cadence_coverage,
            "observation_budget_support": budget_coverage,
            "selected_scope": collection.SCOPE.copy(),
            "selected_collection_count": len(self.rows),
            "selected_mode_counts": dict(sorted(self.mode_counts.items())),
            "distinct_selected_binary_digests": len(self.binary_digests),
            "selected_requested_seconds_upper_bound": self.requested_seconds,
            "selected_requested_trade_upper_bound": self.requested_rows,
            "recorded_positive_collections": self.positive,
            "recorded_epoch_count": self.epoch_count,
            "recorded_admitted_epochs": self.admitted,
            "recorded_connection_attempts": self.connection_count,
            "recorded_rows_including_repeats": self.trade_count,
            "recorded_stop_counts": dict(sorted(self.stops.items())),
            "recorded_terminal_failure_counts": dict(sorted(self.failures.items())),
            "recorded_startup_attempt_failure_counts": dict(sorted(self.startup_failures.items())),
            "recorded_rate_or_capacity_refusal_epochs": self.rate_refusals,
            "collections": self.rows,
            "adjacent_selected_collections": self.boundaries,
            "cross_collection_id_accounting": ids,
            "identity_accounting_ordinal_is_collection_not_epoch": True,
            "selection_order_is_verified_execution_order": False,
            "recorded_wall_deltas_are_reconnect_delays": False,
            "binary_digest_equality_is_execution_identity": False,
            "coverage_gaps": {
                "single_mode_not_selected": not self.mode_counts["single"],
                "reconnect_mode_not_selected": not self.mode_counts["reconnect"],
                "no_positive_collection": self.positive == 0,
                "no_recorded_rate_or_capacity_refusal": self.rate_refusals == 0,
                "symbols_without_recorded_rows":
                    [symbol for symbol, state in ids.items() if not state["recorded_rows"]],
            },
        }


def selected(root, expected):
    obs.require(type(expected) is str and obs.DIGEST.fullmatch(expected),
                "invalid selected campaign digest")
    with pinned_directory(root) as directory:
        manifest_leaf = directory.pin(MANIFEST)
        entries = manifest(manifest_leaf.read(MAX_MANIFEST, expected))
        digests, leaves = [expected], [manifest_leaf]
        selections = []
        for entry in entries:
            child = directory.child(f"collection-{entry['ordinal']:02d}")
            digest = entry["selection_sha256"]
            marker, receipt, trace = collection.pin_selection(child, digest)
            digests.extend((digest, marker["receipt_sha256"]))
            leaves.extend((child.pin("selection.json"), receipt))
            if trace is not None:
                digests.append(marker["startup_sha256"])
                leaves.append(trace)
            selections.append((marker, receipt, trace))
        unique_inventory(digests, leaves)
        accounting = Accounting()
        for entry, (marker, receipt, trace) in zip(entries, selections):
            raw, trace_raw = collection.read_selection(marker, receipt, trace)
            result = collection.check_report(marker, raw, trace_raw)
            accounting.add(entry["ordinal"], marker, result, normalized_rows(marker, raw, result))
        result = {
            "schema_version": 1, "kind": "offline_alpaca_iex_collection_campaign_review",
            "campaign_sha256": expected, "selected_collections": entries,
            "selected_file_count": len(leaves), "all_selected_bytes_verified": True,
            "all_selected_contracts_verified": True,
            **accounting.summary(), **dict.fromkeys(CLAIMS, False),
        }
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--sha256", required=True)
    args = parser.parse_args(argv)
    try:
        result = selected(args.root, args.sha256)
    except (OSError, ValueError, TypeError, KeyError, AttributeError, RecursionError, ArithmeticError):
        print("Alpaca selected collection campaign review refused", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, indent=2, allow_nan=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
