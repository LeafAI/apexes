"""Exact same-symbol source timestamp displacement within selected epochs.

Source and observer clocks are not subtracted from one another. A regression
is a recorded timestamp comparison, not proof of a delivery or exchange fault.
"""
from collections import Counter
import review_alpaca_observation as obs

require = obs.require
SYMBOLS = ("AAPL", "IBM")
DIRECTIONS = ("regressed", "equal", "advanced")
INTERLEAVING = ("adjacent_in_global_rows", "interleaved_other_symbol_rows")
BOUNDS = (0, 1, 1_000_000, 10_000_000, 100_000_000, 1_000_000_000, 10_000_000_000)
# Larger than all positive four-digit Gregorian source timestamps.
MAX_SOURCE = 10**21


def bucket(value, maximum):
    obs.integer(value, 0, maximum)
    return max(bound for bound in BOUNDS if value >= bound)


class Magnitudes:
    def __init__(self):
        self.count = self.total = self.squared = 0
        self.minimum = self.maximum = None
        self.buckets = Counter()

    def add(self, value):
        b = bucket(value, MAX_SOURCE)
        self.count += 1
        self.total += value
        self.squared += value*value
        self.minimum = value if self.minimum is None else min(self.minimum,value)
        self.maximum = value if self.maximum is None else max(self.maximum,value)
        self.buckets[b] += 1

    def merge(self, other):
        self.count += other.count
        self.total += other.total
        self.squared += other.squared
        self.buckets.update(other.buckets)
        if other.count:
            self.minimum = other.minimum if self.minimum is None else min(self.minimum,other.minimum)
            self.maximum = other.maximum if self.maximum is None else max(self.maximum,other.maximum)

    def report(self, expected, direction):
        require(type(self.count) is int and self.count == expected
                and type(expected) is int and expected >= 0
                and type(self.total) is int and self.total >= 0
                and type(self.squared) is int and self.squared >= 0
                and set(self.buckets) <= set(BOUNDS)
                and all(type(n) is int and n >= 0 for n in self.buckets.values())
                and sum(self.buckets.values()) == self.count, "source gap inventory mismatch")
        if self.count:
            require(type(self.minimum) is int and type(self.maximum) is int
                    and 0 <= self.minimum <= self.maximum <= MAX_SOURCE
                    and self.count*self.minimum <= self.total <= self.count*self.maximum
                    and self.count*self.minimum**2 <= self.squared <= self.count*self.maximum**2
                    and self.total**2 <= self.count*self.squared
                    and self.squared <= self.maximum*self.total
                    and self.buckets[bucket(self.minimum,MAX_SOURCE)] > 0
                    and self.buckets[bucket(self.maximum,MAX_SOURCE)] > 0,
                    "source gap moment mismatch")
            require(self.maximum == 0 if direction == "equal" else self.minimum > 0,
                    "source gap direction mismatch")
        else:
            require(self.minimum is None and self.maximum is None and
                    self.total == self.squared == 0, "invented empty source gap")
        return {
            "count":self.count, "sum_ns":self.total, "sum_squared_ns2":self.squared,
            "minimum_ns":self.minimum,"maximum_ns":self.maximum,
            "counts_by_inclusive_lower_bound_ns":{str(b):self.buckets[b] for b in BOUNDS},
        }


class Series:
    def __init__(self):
        self.cells = {(kind,direction,b):Magnitudes() for kind in INTERLEAVING
                      for direction in DIRECTIONS for b in BOUNDS}
        self.rows = self.pairs = 0
        self.first = self.last = None

    def add(self, index, elapsed, source):
        require(type(index) is int and 1 <= index <= obs.MAX_TRADES, "source gap row budget exceeded")
        obs.integer(elapsed, 0, obs.MAX_U64)
        obs.integer(source, 1, MAX_SOURCE)
        if self.last:
            i,t,s = self.last
            require(index > i and elapsed >= t, "invalid source gap observation order")
            delta = source-s
            direction = "advanced" if delta > 0 else "regressed" if delta < 0 else "equal"
            kind = INTERLEAVING[int(index-i > 1)]
            self.cells[kind,direction,bucket(elapsed-t,obs.MAX_U64)].add(abs(delta))
            self.pairs += 1
        else:
            require(self.rows == 0, "cannot append merged source gap series")
            self.first = source
        self.last = index,elapsed,source
        self.rows += 1

    def merge(self, other):
        require(self.first is None and self.last is None, "cannot merge active source gap series")
        self.rows += other.rows
        self.pairs += other.pairs
        for key,value in other.cells.items():
            self.cells[key].merge(value)

    def endpoint_net(self, scope):
        require(self.rows == scope["count"], "source gap scope count mismatch")
        if not self.rows:
            require(self.first is None and self.last is None
                    and scope["first_source_unix_ns"] is None
                    and scope["last_source_unix_ns"] is None, "source gap empty boundary mismatch")
            return 0
        require(self.first == scope["first_source_unix_ns"]
                and self.last[2] == scope["last_source_unix_ns"], "source gap endpoint mismatch")
        return self.last[2]-self.first

    def report(self, reference, scope, net):
        require(self.rows == scope["recorded_rows_including_repeats"]
                and self.pairs == scope["adjacent_elapsed_gaps"]["count"],
                "source gap pair count mismatch")
        require(type(net) is int, "invalid source gap endpoint net")
        totals = {d:Magnitudes() for d in DIRECTIONS}
        by_interleaving = {}
        for kind in INTERLEAVING:
            values = {}
            for direction in DIRECTIONS:
                elapsed = reference["elapsed_gaps_by_interleaving_and_source_direction"][kind][direction]
                sub = Magnitudes()
                cells = {}
                for b in BOUNDS:
                    cell = self.cells[kind,direction,b]
                    cells[str(b)] = cell.report(elapsed["counts_by_inclusive_lower_bound_ns"][str(b)],
                                                direction)
                    sub.merge(cell)
                values[direction] = {
                    "all_source_magnitudes":sub.report(elapsed["count"],direction),
                    "by_observer_gap_bucket_ns":cells,
                }
                totals[direction].merge(sub)
            by_interleaving[kind] = values
        joint = scope["elapsed_and_source_order_counts"]
        if joint is None:
            require(self.rows == self.pairs == 0, "missing source gap ordering")
            joint = {e:dict.fromkeys(DIRECTIONS,0) for e in ("equal","advanced")}
        combined = {d:totals[d].report(sum(joint[e][d] for e in joint),d) for d in DIRECTIONS}
        require(sum(m.count for m in totals.values()) == self.pairs
                and totals["advanced"].total-totals["regressed"].total == net,
                "source gap signed endpoint conservation mismatch")
        return {
            "recorded_rows_including_repeats":self.rows,"same_symbol_pairs":self.pairs,
            "signed_source_displacement_sum_ns":net,
            "absolute_source_displacement_sum_ns":sum(m.total for m in totals.values()),
            "by_source_direction":combined,
            "by_interleaving_and_source_direction":by_interleaving,
        }


class Epoch:
    def __init__(self):
        self.symbols = {s:Series() for s in SYMBOLS}
        self.rows = 0

    def add(self, symbol, elapsed, source):
        require(symbol in SYMBOLS, "invalid source gap symbol")
        self.symbols[symbol].add(self.rows+1,elapsed,source)
        self.rows += 1

    def report(self, all_rows, symbols, adjacency, scopes):
        require(self.rows == all_rows["recorded_rows_including_repeats"]
                and self.rows == sum(s.rows for s in self.symbols.values()), "source gap epoch count mismatch")
        return {symbol:series.report(adjacency["per_symbol"][symbol], symbols[symbol],
                                     series.endpoint_net(scopes[symbol]))
                for symbol,series in self.symbols.items()}


def aggregate(epochs, all_rows, symbols, adjacency):
    totals = {s:Series() for s in SYMBOLS}
    nets = dict.fromkeys(SYMBOLS,0)
    rows = 0
    for epoch, scopes in epochs:
        rows += epoch.rows
        for symbol, series in epoch.symbols.items():
            nets[symbol] += series.endpoint_net(scopes[symbol])
            totals[symbol].merge(series)
    require(rows == all_rows["recorded_rows_including_repeats"]
            and rows == sum(s.rows for s in totals.values()), "source gap campaign count mismatch")
    return {symbol:series.report(adjacency["per_symbol"][symbol], symbols[symbol],nets[symbol])
            for symbol,series in totals.items()}


def report(symbols):
    return {
        "source_magnitude_bucket_lower_bounds_ns":list(BOUNDS),
        "observer_gap_bucket_lower_bounds_ns":list(BOUNDS),
        "per_symbol":symbols,
        "cross_epoch_pairs_created":False,
        "cross_symbol_source_displacements_created":False,
        "source_and_observer_clocks_subtracted":False,
        "source_displacement_proves_delivery_latency":False,
        "source_displacement_proves_source_loss":False,
        "representative_source_cadence_estimated":False,
    }
