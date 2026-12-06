"""Receipt-local cadence of selected normalized observations.

Elapsed values share a monotonic origin only within an admitted epoch.
Source timestamps are compared within the same symbol, not between
symbols or across observation boundaries. No latency or loss inference.
"""
from collections import Counter
import review_alpaca_observation as obs
import review_alpaca_epochs as epochs
import alpaca_source_gap_support as source_gaps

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


INTERLEAVING = ("adjacent_in_global_rows", "interleaved_other_symbol_rows")


def reconcile_gaps(total, parts):
    """Reconcile every bucket and duration, not only adjacency counts."""
    expected = Gaps()
    for part in parts:
        expected.merge(part)
    require(expected.report() == total, "cadence gap partition mismatch")


class InterveningRows:
    """Exact count of retained rows between same-symbol endpoints."""
    def __init__(self):
        self.count = self.total = self.zero = 0
        self.minimum = self.maximum = None

    def add(self, count):
        obs.integer(count,0,obs.MAX_TRADES)
        self.count += 1
        self.total += count
        self.zero += int(count == 0)
        self.minimum = count if self.minimum is None else min(self.minimum,count)
        self.maximum = count if self.maximum is None else max(self.maximum,count)

    def merge(self, other):
        self.count += other.count
        self.total += other.total
        self.zero += other.zero
        if other.count:
            self.minimum = other.minimum if self.minimum is None else min(self.minimum,other.minimum)
            self.maximum = other.maximum if self.maximum is None else max(self.maximum,other.maximum)

    def report(self, expected, direct):
        require(all(type(n) is int and n >= 0 for n in (self.count,self.total,self.zero))
                and self.count == expected and self.zero == direct <= self.count,
                "cadence intervening row mismatch")
        positive = self.count-self.zero
        if self.count:
            require(type(self.minimum) is int and type(self.maximum) is int
                    and 0 <= self.minimum <= self.maximum <= obs.MAX_TRADES
                    and (self.minimum == 0) == (self.zero > 0)
                    and (self.maximum > 0) == (positive > 0)
                    and positive <= self.total <= positive*self.maximum
                    and self.count*self.minimum <= self.total <= self.count*self.maximum,
                    "cadence intervening row extrema mismatch")
        else:
            require(self.minimum is None and self.maximum is None and self.total == 0,
                    "invented empty intervening row statistics")
        return {"count":self.count,"minimum":self.minimum,"maximum":self.maximum,
                "sum":self.total,"zero":self.zero,"positive":positive}


class Adjacency:
    """Receipt-local pair and interleaving timing support; no retained rows."""
    def __init__(self):
        self.pairs = {(a,b): Gaps() for a in SCOPE for b in SCOPE}
        self.by_symbol = {
            s: {(kind,direction): Gaps() for kind in INTERLEAVING for direction in DIRECTIONS}
            for s in SCOPE}
        self.skipped = {s: InterveningRows() for s in SCOPE}
        self.prior = {}
        self.last = None
        self.rows = 0

    def add(self, symbol, elapsed, source):
        require(self.rows == 0 or self.last is not None, "cannot append to merged adjacency")
        require(symbol in SCOPE and type(source) is int and source > 0,
                "invalid cadence adjacency row")
        obs.integer(elapsed, self.last[1] if self.last else 0, obs.MAX_U64)
        index = self.rows+1
        if self.last is not None:
            prior_symbol, prior_elapsed = self.last
            self.pairs[prior_symbol,symbol].add(elapsed-prior_elapsed)
        if symbol in self.prior:
            prior_index, prior_elapsed, prior_source = self.prior[symbol]
            skipped = index-prior_index-1
            kind = INTERLEAVING[int(skipped>0)]
            direction = epochs.time_class(prior_source,source)
            self.by_symbol[symbol][kind,direction].add(elapsed-prior_elapsed)
            self.skipped[symbol].add(skipped)
        self.last = (symbol,elapsed)
        self.prior[symbol] = (index,elapsed,source)
        self.rows = index

    def merge(self, other):
        # Merge only existing within-epoch observations. Never reuse last
        # or prior from another epoch, including reconnects.
        require(not self.prior and self.last is None, "cannot merge into active adjacency")
        self.rows += other.rows
        for key, value in other.pairs.items():
            self.pairs[key].merge(value)
        for s in SCOPE:
            for key, value in other.by_symbol[s].items():
                self.by_symbol[s][key].merge(value)
            self.skipped[s].merge(other.skipped[s])

    def report(self, all_rows, symbols, pair_counts):
        require(self.rows == all_rows["recorded_rows_including_repeats"],
                "cadence adjacency row mismatch")
        reconcile_gaps(all_rows["adjacent_elapsed_gaps"], self.pairs.values())
        for (a,b), gaps in self.pairs.items():
            require(gaps.count == pair_counts[a][b], "cadence pair timing count mismatch")
        by_symbol = {}
        for symbol in SCOPE:
            groups = self.by_symbol[symbol]
            scope = symbols[symbol]
            reconcile_gaps(scope["adjacent_elapsed_gaps"],groups.values())
            reconcile_gaps(self.pairs[symbol,symbol].report(),
                           [groups[INTERLEAVING[0],d] for d in DIRECTIONS])
            joint = scope["elapsed_and_source_order_counts"]
            if joint is None:
                require(not self.rows, "missing cadence source ordering")
                joint = {e:dict.fromkeys(DIRECTIONS,0) for e in ELAPSED_CLASSES}
            for direction in DIRECTIONS:
                subset = [groups[kind,direction] for kind in INTERLEAVING]
                require(sum(g.count for g in subset) == sum(joint[e][direction] for e in ELAPSED_CLASSES)
                        and sum(g.buckets[0] for g in subset) == joint["equal"][direction],
                        "cadence source-direction gap mismatch")
            skipped = self.skipped[symbol]
            direct = self.pairs[symbol,symbol].count
            by_symbol[symbol] = {
                "elapsed_gaps_by_interleaving_and_source_direction": {
                    kind: {direction:groups[kind,direction].report() for direction in DIRECTIONS}
                    for kind in INTERLEAVING},
                "intervening_other_symbol_rows": skipped.report(
                    scope["adjacent_elapsed_gaps"]["count"],direct),
            }
        return {"global_elapsed_gaps_by_adjacent_symbol_pair":{
                    a:{b:self.pairs[a,b].report() for b in SCOPE} for a in SCOPE},
                "per_symbol":by_symbol,
                "cross_epoch_pairs_created":False,
                "intervening_rows_prove_source_loss":False}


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
        self.adjacency = Adjacency()
        self.source_gaps = source_gaps.Epoch()
        self.source_scopes = summary['scopes']
        previous = None
        for index, row in enumerate(report["trades"], 1):
            obs.integer(row["ordinal"], index, index)
            elapsed, trade = row["observed_elapsed_ns"], row["trade"]
            symbol = trade["symbol"]
            require(symbol in self.symbols, "cadence row outside scope")
            self.all.add(elapsed)
            source = obs.timestamp(trade["timestamp"], positive=True)
            self.symbols[symbol].add(elapsed, source)
            self.adjacency.add(symbol, elapsed, source)
            self.source_gaps.add(symbol, elapsed, source)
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
        all_rows = self.all.report()
        all_symbols = {symbol: window.report() for symbol,window in self.symbols.items()}
        pairs = {a:{b:self.pairs[a,b] for b in SCOPE} for a in SCOPE}
        adjacency = self.adjacency.report(all_rows,all_symbols,pairs)
        source = self.source_gaps.report(all_rows,all_symbols,adjacency,self.source_scopes)
        return {"collection": self.collection, "epoch": self.ordinal, "mode": self.mode,
                "recorded_admitted": self.all.admitted,
                "observation_elapsed_ns": self.all.duration,
                "all_rows": all_rows, "per_symbol": all_symbols,
                "adjacent_recorded_symbol_pairs": pairs,
                "adjacency_timing": adjacency,
                "source_timestamp_displacements":source_gaps.report(source)}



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
        adjacency = Adjacency()
        for epoch in self.epochs:
            pairs.update(epoch.pairs)
            adjacency.merge(epoch.adjacency)
        require(overall["recorded_rows_including_repeats"] ==
                sum(s["recorded_rows_including_repeats"] for s in symbols.values())
                and sum(pairs.values()) == overall["adjacent_elapsed_gaps"]["count"],
                "cadence campaign inventory mismatch")
        pair_counts = {a:{b:pairs[a,b] for b in SCOPE} for a in SCOPE}
        adjacency_report = adjacency.report(overall,symbols,pair_counts)
        source = source_gaps.aggregate([(e.source_gaps,e.source_scopes) for e in self.epochs],
                                       overall,symbols,adjacency_report)
        return {"epochs_by_selection": [epoch.report() for epoch in self.epochs],
                "all_rows": overall, "per_symbol": symbols,
                "adjacent_recorded_symbol_pairs": pair_counts,
                "adjacency_timing": adjacency_report,
                "source_timestamp_displacements":source_gaps.report(source),
                "gap_bucket_lower_bounds_ns": list(GAP_BOUNDS),
                "adjacency_is_within_epoch_only": True,
                "elapsed_values_are_not_source_timestamps": True,
                "repeated_rows_preserved": True,
                **dict.fromkeys(CLAIMS, False)}
