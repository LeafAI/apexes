"""Decompose adjacent fixed-horizon timing support without imputing crossings.

Earlier support is partitioned by whether the sample remains eligible.
A later matched pair either was already matched (same actual error) or
has newly completed from exactly one of three earlier paired outcomes.
The earlier retained subset and later matched subset are reconciled
against independently accumulated fixed-landmark statistics.
"""
import queue_landmark_error_support as errors

require = errors.require
OUTCOMES = ("both", "observed_only", "predicted_only", "neither")
NEW_MATCHED = OUTCOMES[1:]


def only_matched(count):
    return {key: count if key == "both" else 0 for key in OUTCOMES}


class TimingTransition:
    def __init__(self, earlier, later):
        require(type(earlier) is int and type(later) is int and 0 < earlier < later,
                "invalid timing transition horizons")
        self.earlier, self.later = earlier, later
        self.retained = errors.Support(earlier)
        self.excluded = errors.Support(earlier)
        self.newly = {key: errors.Support(later) for key in NEW_MATCHED}

    def add(self, observed, predicted, retained, before, after=None):
        require(type(retained) is bool and before in OUTCOMES,
                "invalid timing transition classification")
        if retained:
            require(after in OUTCOMES, "missing later timing classification")
        else:
            require(after is None, "excluded timing has later classification")
        for value in (observed, predicted):
            require(value is None or (type(value) is int and value > 0),
                    "invalid timing transition crossing")
        def outcome(h):
            a = observed is not None and observed <= h
            b = predicted is not None and predicted <= h
            return ("both" if b else "observed_only") if a else ("predicted_only" if b else "neither")
        require(before == outcome(self.earlier) and
                (not retained or after == outcome(self.later)),
                "timing transition classification mismatch")
        target = self.retained if retained else self.excluded
        target.add(observed, predicted)
        if retained and after == "both" and before != "both":
            self.newly[before].add(observed, predicted)

    def report(self, matrix, prior, current, lost, earlier, later):
        retained = self.retained.report(prior)
        excluded = self.excluded.report(lost)
        errors.reconcile(earlier, [retained, excluded])
        require(matrix["both"]["both"] == retained["matched_crossings"],
                "already matched timing count mismatch")
        newly = {}
        for before, support in self.newly.items():
            n = matrix[before]["both"]
            full = support.report(only_matched(n))
            # For one-sided earlier outcomes, the sign cannot flip or tie.
            # The already observed crossing was no later than earlier;
            # the newly reached crossing is strictly later.
            if before != "neither":
                direction = ("observed_earlier" if before == "observed_only"
                             else "predicted_earlier")
                require(full["matched_error_magnitude_by_direction"][direction]["count"] == n,
                        "newly matched timing direction mismatch")
                old = (full["matched_observed_crossing_sum_ns"] if before == "observed_only"
                       else full["matched_predicted_crossing_sum_ns"])
                new = (full["matched_predicted_crossing_sum_ns"] if before == "observed_only"
                       else full["matched_observed_crossing_sum_ns"])
                require(n <= old <= n*self.earlier and
                        n*(self.earlier+1) <= new <= n*self.later,
                        "newly matched one-sided crossing boundary mismatch")
            else:
                for key in ("matched_observed_crossing_sum_ns", "matched_predicted_crossing_sum_ns"):
                    require(n*(self.earlier+1) <= full[key] <= n*self.later,
                            "newly matched neither crossing boundary mismatch")
            newly[before] = errors.matched_projection(full)
        require(retained["matched_crossings"]+sum(p["matched_crossings"] for p in newly.values())
                == current["both"], "later matched timing count mismatch")
        errors.reconcile_matched(later, [retained, *newly.values()])
        return {
            "earlier_retained_timing_support": retained,
            "earlier_excluded_timing_support": excluded,
            "later_newly_matched_by_earlier_outcome": newly,
            "already_matched_error_is_unchanged": True,
        }


def reconcile(total, parts):
    for field in ("earlier_retained_timing_support", "earlier_excluded_timing_support"):
        errors.reconcile(total[field], [p[field] for p in parts])
    for before in NEW_MATCHED:
        field = "later_newly_matched_by_earlier_outcome"
        errors.reconcile_matched(total[field][before], [p[field][before] for p in parts])
    require(total["already_matched_error_is_unchanged"] is True and
            all(p["already_matched_error_is_unchanged"] is True for p in parts),
            "invalid retained matched timing assertion")
