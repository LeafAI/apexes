"""Exact one-sided crossing support across two fully observed landmarks.

A censored lower bound is not an error. Persisting bounds grow by the fixed
horizon difference; resolved bounds become an exact error only when both
crossings have actually been observed. Never extrapolate an excluded window.
"""
import queue_landmark_error_support as errors

require = errors.require
SIDES = ("observed_only", "predicted_only")
PERSIST = "persisting_one_sided"
RESOLVE = "resolved_to_matched"
NEW = "newly_one_sided"


def direction(side):
    return "observed_earlier" if side == "observed_only" else "predicted_earlier"


def single_count(value, expected):
    require(type(expected) is int and expected >= 0, "invalid censored transition count")
    require(type(value) is int and value == expected, "censored transition count mismatch")


def translated(early, late, shift):
    """The exact same cohort, with an integer constant added to every bound."""
    n = early["count"]
    single_count(late["count"], n)
    require(late["sum_ns"] == early["sum_ns"] + n*shift
            and late["sum_squared_ns2"] == early["sum_squared_ns2"]
            + 2*shift*early["sum_ns"] + n*shift**2,
            "persistent censored bound moment mismatch")
    for key in ("minimum_ns", "maximum_ns"):
        expected = early[key] + shift if n else None
        require(late[key] == expected, "persistent censored bound extrema mismatch")


class Side:
    def __init__(self, earlier, later):
        self.earlier, self.later = earlier, later
        self.persistent_early = errors.Magnitudes()
        self.persistent_late = errors.Magnitudes()
        self.resolved_early = errors.Magnitudes()
        self.resolved_extension = errors.Magnitudes()
        self.resolved_error = errors.Magnitudes()
        self.newly_late = errors.Magnitudes()
        self.product_sum = 0

    def persist(self, first):
        self.persistent_early.add(self.earlier - first)
        self.persistent_late.add(self.later - first)

    def resolve(self, first, second):
        bound = self.earlier - first
        extension = second - self.earlier
        require(bound >= 0 and 0 < extension <= self.later - self.earlier,
                "invalid resolved censored crossing")
        self.resolved_early.add(bound)
        self.resolved_extension.add(extension)
        self.resolved_error.add(second-first)
        self.product_sum += bound*extension

    def new(self, first):
        require(self.earlier < first <= self.later, "invalid newly censored crossing")
        self.newly_late.add(self.later-first)

    def report(self, persisted, resolved, new):
        delta = self.later-self.earlier
        early = self.persistent_early.report(persisted, self.earlier-1)
        late = self.persistent_late.report(persisted, self.later-1)
        translated(early, late, delta)
        prior = self.resolved_early.report(resolved, self.earlier-1)
        extension = self.resolved_extension.report(resolved, delta)
        actual = self.resolved_error.report(resolved, self.later-1)
        require(not resolved or extension["minimum_ns"] >= 1,
                "resolved crossing must follow earlier landmark")
        require(type(self.product_sum) is int and self.product_sum >= 0
                and self.product_sum <= min(prior["sum_ns"]*delta,
                                            extension["sum_ns"]*(self.earlier-1))
                and self.product_sum**2 <= prior["sum_squared_ns2"]*extension["sum_squared_ns2"],
                "resolved censored product mismatch")
        require(actual["sum_ns"] == prior["sum_ns"]+extension["sum_ns"]
                and actual["sum_squared_ns2"] == prior["sum_squared_ns2"]
                + extension["sum_squared_ns2"]+2*self.product_sum,
                "resolved censored error moment mismatch")
        if resolved:
            require(prior["minimum_ns"]+extension["minimum_ns"] <= actual["minimum_ns"]
                    <= min(prior["minimum_ns"]+extension["maximum_ns"],
                           prior["maximum_ns"]+extension["minimum_ns"])
                    and max(prior["maximum_ns"]+extension["minimum_ns"],
                            prior["minimum_ns"]+extension["maximum_ns"])
                    <= actual["maximum_ns"] <= prior["maximum_ns"]+extension["maximum_ns"],
                    "resolved censored error extrema mismatch")
        else:
            require(self.product_sum == 0, "invented empty resolved product")
        return {
            PERSIST: {"earlier_lower_bound": early, "later_lower_bound": late},
            RESOLVE: {
                "earlier_lower_bound": prior,
                "later_crossing_offset_from_earlier_horizon": extension,
                "actual_error_magnitude": actual,
                "bound_times_offset_sum_ns2": self.product_sum,
            },
            NEW: {"later_lower_bound": self.newly_late.report(new, delta-1)},
        }


class CensoredTransition:
    def __init__(self, earlier, later):
        require(type(earlier) is int and type(later) is int and 0 < earlier < later,
                "invalid censored transition horizons")
        self.earlier, self.later = earlier, later
        self.sides = {side: Side(earlier, later) for side in SIDES}

    def add(self, observed, predicted, before, after):
        # Only fully observed retained samples reach this accumulator.
        for at in (observed, predicted):
            require(at is None or (type(at) is int and at > 0),
                    "invalid censored transition crossing")
        def outcome(h):
            a = observed is not None and observed <= h
            b = predicted is not None and predicted <= h
            return ("both" if b else "observed_only") if a else ("predicted_only" if b else "neither")
        require(before == outcome(self.earlier) and after == outcome(self.later),
                "censored transition classification mismatch")
        if before in SIDES:
            first, second = ((observed, predicted) if before == "observed_only"
                             else (predicted, observed))
            if after == before:
                self.sides[before].persist(first)
            elif after == "both":
                self.sides[before].resolve(first, second)
        elif before == "neither" and after in SIDES:
            self.sides[after].new(observed if after == "observed_only" else predicted)

    def report(self, matrix, retained, later, newly_matched):
        result = {}
        for side, support in self.sides.items():
            row = support.report(matrix[side][side], matrix[side]["both"], matrix["neither"][side])
            p, r, n = row[PERSIST], row[RESOLVE], row[NEW]
            errors.reconcile_distribution(
                retained["one_sided_censored_lower_bound_magnitude"][side],
                [p["earlier_lower_bound"], r["earlier_lower_bound"]])
            errors.reconcile_distribution(
                later["one_sided_censored_lower_bound_magnitude"][side],
                [p["later_lower_bound"], n["later_lower_bound"]])
            expected = newly_matched[side]["matched_error_magnitude_by_direction"][direction(side)]
            require(r["actual_error_magnitude"] == expected,
                    "resolved censored matched magnitude mismatch")
            result[side] = row
        return result


def reconcile(total, parts):
    """Reconcile every moment, extremum and cross-product across side cohorts."""
    require(set(total) == set(SIDES) and all(set(p) == set(SIDES) for p in parts),
            "censored transition partition inventory mismatch")
    for side in SIDES:
        for key, fields in (
            (PERSIST, ("earlier_lower_bound", "later_lower_bound")),
            (RESOLVE, ("earlier_lower_bound", "later_crossing_offset_from_earlier_horizon",
                       "actual_error_magnitude")),
            (NEW, ("later_lower_bound",)),
        ):
            for field in fields:
                errors.reconcile_distribution(total[side][key][field],
                                              [p[side][key][field] for p in parts])
        name = "bound_times_offset_sum_ns2"
        require(total[side][RESOLVE][name] == sum(p[side][RESOLVE][name] for p in parts),
                "censored transition partition product mismatch")
