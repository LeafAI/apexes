# Exact selected-period report summary (#270)

The interactive report's plot range selects inclusive indices in the
immutable retained equity array. Reduced plot points are a presentation
projection, not sufficient input for an exact period evaluation. The
new expandable summary reads every retained sample in that range,
independently for the primary and aligned comparison receipts.

## Selected-window semantics

The selected period reports the first, last, minimum and maximum exact
sample indices, UTC timestamps and Decimal equity values. Equal extrema
retain the earliest index; timestamps may be equal without collapsing
sample identity. The observed equity change is last minus first in the
reported unit. The local change percentage uses the first selected
sample as base, not the first sample of the entire retained report.

The local running peak resets to the first selected sample. The worst
signed drawdown percentage is calculated from all exact observations
in their retained order, with the original peak and trough indices.
An earlier out-of-range peak is intentionally not carried into this
metric; the existing full-run drawdown curve and episode view are
unchanged. Tied worst observations keep the earliest pair. An increasing
or single-sample positive-equity window has zero local drawdown. Negative
equity after a positive peak is not clamped to minus 100 percent.

Nonpositive initial selected equity means local return and drawdown are
unavailable, not zero. Every Decimal arithmetic step is checked. Overflow
in a drawdown calculation makes the whole local drawdown unavailable
rather than selecting a later valid suffix. Exact extrema and other
individually representable metrics remain visible.

## Independent fill counts and navigation

The equity series is indexed and the independent fills are timestamped.
The summary counts all retained buy/sell fills between the first and
last selected UTC timestamps, including both endpoints and all fills at
an equal-time boundary. It does not invent an ordering between the two
arrays or apply the separate activity/fill filters. These are row counts,
not completed position counts, fee conversions or realized P&L.

The expanded panel shows both receipts in separate columns without
subtracting their monetary quantities or ranking them. Buttons navigate
the existing exact sample inspector to either receipt's extrema or
local drawdown peak/trough at the aligned sample index. Each receipt's
local base, peak and counts are computed independently. Existing
comparison admission guards remain unchanged.

One cache entry per receipt is keyed by exact immutable result ID and
inclusive range, including unavailable projections. Changing the range
or selected receipt invalidates the entry; unrelated frame updates do
not rescan 100,000 samples. No history of old range projections is kept.
The panel computes only while expanded. No receipt bytes are modified.

Tests cover exact range-local returns, reset peaks, tie ordering,
nonpositive bases, overflow, invalid ranges, one-sample windows,
100,000-point projection, inclusive equal-time fill boundaries, independent
comparison bases and headless inspector navigation. These observations
are descriptive: no intraperiod interpolation, annualization, source
validation, profitability certification, replay or promotion authority
is asserted. Physical display and real historical report review remain
separate qualifications.
