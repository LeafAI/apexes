"""Receipt-local cadence of selected normalized observations.

Elapsed values share a monotonic origin only within an admitted epoch.
Source timestamps are compared within the same symbol, not between
symbols or across observation boundaries. No latency or loss inference.
"""
from collections import Counter
import review_alpaca_observation as obs
import review_alpaca_epochs as epochs

require = obs.require
SCOPE = ("AAPL", "IBM")
MAX_COLLECTIONS = 4
DIRECTIONS = ("regressed", "equal", "advanced")
ELAPSED_CLASSES = ("equal", "advanced")
SUPPORT = ("not_admitted", "no_rows", "one_row", "multiple_rows")
# Inclusive lower bounds; fixed independently of the selected evidence.
GAP_BOUNDS = (0, 1, 1_000_000, 10_000_000, 100_000_000,
              1_000_000_000, 10_000_000_000)
CLAIMS = (
    "receive_gap_proves_source_loss",
    "source_to_observer_latency_verified",
    "quiet_window_proves_exchange_inactivity",
    "cross_epoch_monotonic_clock_comparable",
    "representative_arrival_rate_estimated",
)


def dense(counts, keys):
    return {key: counts[key] for key in keys}


def gap_bucket(value):
    obs.integer(value, 0, obs.MAX_U64)
    return max(bound for bound in GAP_BOUNDS if value >= bound)


class Gaps:
    """Exact bounded count, extrema, sum and fixed integer buckets."""
    def __init__(self):
        self.count = self.total = 0
        self.minimum = self.maximum = None
        self.buckets = Counter()

    def add(self, value):
        bucket = gap_bucket(value)
        self.count += 1
        self.total += value
        self.minimum = value if self.minimum is None else min(self.minimum, value)
        self.maximum = value if self.maximum is None else max(self.maximum, value)
        self.buckets[bucket] += 1

    def merge(self, other):
        self.count += other.count
        self.total += other.total
        self.buckets.update(other.buckets)
        if other.count:
            self.minimum = other.minimum if self.minimum is None else min(self.minimum, other.minimum)
            self.maximum = other.maximum if self.maximum is None else max(self.maximum, other.maximum)

    def report(self):
        require(self.count == sum(self.buckets.values())
                and set(self.buckets) <= set(GAP_BOUNDS)
                and all(type(n) is int and n >= 0 for n in self.buckets.values()),
                "cadence gap inventory mismatch")
        if self.count:
            require(0 <= self.minimum <= self.maximum <= obs.MAX_U64
                    and self.count*self.minimum <= self.total <= self.count*self.maximum
                    and self.buckets[gap_bucket(self.minimum)] > 0
                    and self.buckets[gap_bucket(self.maximum)] > 0,
                    "invalid cadence extrema")
        else:
            require(self.minimum is None and self.maximum is None and self.total == 0,
                    "invented empty gap extrema")
        return {"count": self.count, "minimum_ns": self.minimum,
                "maximum_ns": self.maximum, "sum_ns": self.total,
                "counts_by_inclusive_lower_bound_ns": {
                    str(bound): self.buckets[bound] for bound in GAP_BOUNDS}}


class Window:
    """One ordered series of retained rows within one admitted epoch."""
    def __init__(self, admitted, duration, *, source_order=False):
        require(type(admitted) is bool, "invalid cadence admission")
        obs.integer(duration, 0, obs.MAX_U64)
        require(admitted or duration == 0, "refused observation has duration")
        self.admitted, self.duration = admitted, duration
        self.source_order = source_order
        self.count = 0
        self.first = self.last = self.previous_source = None
        self.gaps = Gaps()
        self.joint = Counter()

    def add(self, elapsed, source=None):
        require(self.admitted, "refused observation contains rows")
        obs.integer(elapsed, self.last if self.last is not None else 0, self.duration)
        if self.source_order:
            require(type(source) is int and source > 0, "invalid cadence source time")
        else:
            require(source is None, "cross-symbol source order not comparable")
        if self.count:
            gap = elapsed-self.last
            self.gaps.add(gap)
            if self.source_order:
                direction = epochs.time_class(self.previous_source, source)
                self.joint[("equal" if gap == 0 else "advanced", direction)] += 1
        else:
            self.first = elapsed
        self.last = elapsed
        self.previous_source = source
        self.count += 1

    def support(self):
        return SUPPORT[0] if not self.admitted else SUPPORT[min(self.count+1, 3)]

    def report(self):
        gaps = self.gaps.report()
        require(gaps["count"] == max(0, self.count-1), "cadence adjacency mismatch")
        if self.count:
            require(self.admitted and self.first <= self.last <= self.duration
                    and gaps["sum_ns"] == self.last-self.first, "cadence span mismatch")
            leading, trailing, empty = self.first, self.duration-self.last, None
            require(leading+gaps["sum_ns"]+trailing == self.duration,
                    "cadence window partition mismatch")
        else:
            require(self.first is None and self.last is None, "empty cadence has bounds")
            leading = trailing = None
            empty = self.duration if self.admitted else None
        value = {"support": self.support(), "recorded_rows_including_repeats": self.count,
                 "first_elapsed_ns": self.first, "last_elapsed_ns": self.last,
                 "before_first_row_ns": leading, "after_last_row_ns": trailing,
                 "admitted_window_without_rows_ns": empty, "adjacent_elapsed_gaps": gaps}
        if self.source_order:
            require(set(self.joint) <= {(e,s) for e in ELAPSED_CLASSES for s in DIRECTIONS}
                    and all(type(n) is int and n >= 0 for n in self.joint.values())
                    and sum(self.joint.values()) == gaps["count"],
                    "cadence joint ordering mismatch")
            require(sum(self.joint["equal",s] for s in DIRECTIONS) == self.gaps.buckets[0],
                    "cadence elapsed equality mismatch")
            value["elapsed_and_source_order_counts"] = {
                elapsed: {source: self.joint[elapsed, source] for source in DIRECTIONS}
                for elapsed in ELAPSED_CLASSES}
        return value


class Epoch:
    def __init__(self, collection, ordinal, mode, report, summary):
        self.collection, self.ordinal, self.mode = collection, ordinal, mode
        admitted = report["observation_started_at"] is not None
        duration = obs.integer(report["observation_elapsed_ns"], 0, obs.MAX_U64)
        require(summary["observation_elapsed_ns"] == duration
                and summary["stop"] == report["stop"], "cadence receipt boundary mismatch")
        self.all = Window(admitted, duration)
        self.symbols = {symbol: Window(admitted, duration, source_order=True) for symbol in SCOPE}
        self.pairs = Counter()
        previous = None
        for index, row in enumerate(report["trades"], 1):
            obs.integer(row["ordinal"], index, index)
            elapsed, trade = row["observed_elapsed_ns"], row["trade"]
            symbol = trade["symbol"]
            require(symbol in self.symbols, "cadence row outside scope")
            self.all.add(elapsed)
            self.symbols[symbol].add(elapsed, obs.timestamp(trade["timestamp"], positive=True))
            if previous is not None:
                self.pairs[previous, symbol] += 1
            previous = symbol
        require(self.all.count == report["count"] == summary["count"] ==
                sum(window.count for window in self.symbols.values()),
                "cadence receipt row mismatch")
        require(set(summary["scopes"]) == set(self.symbols), "cadence scope mismatch")
        for symbol, window in self.symbols.items():
            scope = summary["scopes"][symbol]
            require(window.count == scope["count"]
                    and window.first == scope["first_observed_elapsed_ns"]
                    and window.last == scope["last_observed_elapsed_ns"]
                    and sum(window.joint[e,"regressed"] for e in ELAPSED_CLASSES)
                        == scope["source_time_regressions"]
                    and sum(window.joint[e,"equal"] for e in ELAPSED_CLASSES)
                        == scope["equal_source_time_transitions"],
                    "cadence reviewed scope mismatch")

    def report(self):
        require(sum(self.pairs.values()) == self.all.gaps.count
                and set(self.pairs) <= {(a,b) for a in SCOPE for b in SCOPE},
                "cadence symbol adjacency mismatch")
        return {"collection": self.collection, "epoch": self.ordinal, "mode": self.mode,
                "recorded_admitted": self.all.admitted,
                "observation_elapsed_ns": self.all.duration,
                "all_rows": self.all.report(),
                "per_symbol": {symbol: window.report() for symbol,window in self.symbols.items()},
                "adjacent_recorded_symbol_pairs": {
                    a: {b: self.pairs[a,b] for b in SCOPE} for a in SCOPE}}


def aggregate(windows):
    support, joint = Counter(), Counter()
    gaps = Gaps()
    rows = windows_with_rows = duration = 0
    empty_ns = leading_ns = trailing_ns = 0
    for window in windows:
        value = window.report()
        support[value["support"]] += 1
        rows += window.count
        duration += window.duration
        gaps.merge(window.gaps)
        joint.update(window.joint)
        if window.count:
            windows_with_rows += 1
            leading_ns += value["before_first_row_ns"]
            trailing_ns += value["after_last_row_ns"]
        elif window.admitted:
            empty_ns += window.duration
    require(gaps.count == rows-windows_with_rows
            and duration == leading_ns+trailing_ns+gaps.total+empty_ns,
            "cadence aggregate window mismatch")
    require(sum(support.values()) == len(windows), "cadence aggregate support mismatch")
    return {
        "epochs": len(windows), "recorded_rows_including_repeats": rows,
        "epoch_support_counts": dense(support, SUPPORT),
        "sum_observation_duration_ns": duration,
        "sum_before_first_row_ns": leading_ns, "sum_after_last_row_ns": trailing_ns,
        "sum_admitted_empty_window_ns": empty_ns, "adjacent_elapsed_gaps": gaps.report(),
        "elapsed_and_source_order_counts": {
            e: {s: joint[e,s] for s in DIRECTIONS} for e in ELAPSED_CLASSES}
        if windows and windows[0].source_order else None,
    }


class Coverage:
    def __init__(self):
        self.collections = 0
        self.epochs = []

    def add_collection(self, ordinal, mode, reports):
        require(type(ordinal) is int and ordinal == self.collections+1
                and ordinal <= MAX_COLLECTIONS, "invalid cadence collection ordinal")
        require(mode in ("single", "reconnect"), "invalid cadence mode")
        require(1 <= len(reports) <= (1 if mode == "single" else epochs.MAX_EPOCHS),
                "invalid cadence epoch inventory")
        selected = [Epoch(ordinal, i, mode, report, summary)
                    for i, (report, summary, _) in enumerate(reports, 1)]
        require(sum(epoch.all.count for epoch in (*self.epochs,*selected))
                <= MAX_COLLECTIONS*obs.MAX_TRADES, "cadence row budget exceeded")
        self.epochs.extend(selected)
        self.collections += 1

    def summarize(self):
        overall = aggregate([e.all for e in self.epochs])
        symbols = {symbol: aggregate([e.symbols[symbol] for e in self.epochs])
                   for symbol in SCOPE}
        pairs = Counter()
        for epoch in self.epochs:
            pairs.update(epoch.pairs)
        require(overall["recorded_rows_including_repeats"] ==
                sum(s["recorded_rows_including_repeats"] for s in symbols.values())
                and sum(pairs.values()) == overall["adjacent_elapsed_gaps"]["count"],
                "cadence campaign inventory mismatch")
        return {"epochs_by_selection": [epoch.report() for epoch in self.epochs],
                "all_rows": overall, "per_symbol": symbols,
                "adjacent_recorded_symbol_pairs": {
                    a: {b: pairs[a,b] for b in SCOPE} for a in SCOPE},
                "gap_bucket_lower_bounds_ns": list(GAP_BOUNDS),
                "adjacency_is_within_epoch_only": True,
                "elapsed_values_are_not_source_timestamps": True,
                "repeated_rows_preserved": True,
                **dict.fromkeys(CLAIMS, False)}
