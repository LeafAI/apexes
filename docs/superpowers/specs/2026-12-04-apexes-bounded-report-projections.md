# 9.5 — Bounded retained report presentation

Refs #270. The viewer still loads and validates the same immutable
research result and input artifacts. This change limits repeated frame
work without changing retained economic values or the comparison
eligibility contract.

## Plot range and extrema

The plot first/last sample controls select an inclusive index range
independently of the fill time filter and exact sample inspector.
The full-range button restores the complete observation range.
Both reports in a comparison share the selected indices and the
original UTC origin. Return and drawdown continue to be calculated
against the complete retained series, never rebased to the window.

A range with at most 2,048 samples plots every sample. Larger ranges
retain the first and last sample and the earliest minimum and maximum
of each of 1,023 contiguous interior index buckets. Selection uses
exact Decimal comparisons; selected indices are emitted in ascending
original order. Equal timestamps are not sorted again or deduplicated.
Each curve has at most 2,048 points; extrema may differ between
curves, so this is not pointwise resampling or interpolation. Zooming
a reduced curve cannot restore omitted points: narrow the sample
range for full sample resolution. The exact inspector still exposes
every retained sample independently of the plot. Intermediate local
turning points within a bucket may be omitted; line segments are
visual approximations and are not additional observations.

A single projection cache per viewer is replaced when the selected
range or normalization changes. Unchanged frames clone only the
bounded plot coordinates into egui; report loading and decimal
metric calculation remain unchanged. No persistent cache is written.

## Fill selection

A selection cache is keyed by immutable result ID, symbol substring,
side and optional inclusive UTC window. It uses the chronological
binary-search bounds and records matching original row indices,
then computes the exact native fee attribution once for that selection.
Page navigation slices the selected indices directly without rescanning
the full trade array. Out-of-range pages clamp to the last page;
a selection refuses a different result ID. Empty selections retain
one empty page. Arithmetic overflow leaves the selected rows
available without presenting a fabricated summary. Changing the
selected run or filter replaces the cached selection; no unbounded
history of selections is kept. The fill summary remains descriptive
and never converts native fee currencies.

## Verification

```sh
cargo test --locked -p apexes-ui --lib backtest_report::projection
cargo test --locked -p apexes-ui --test backtest_report -- --nocapture
```

New regressions exercise exact small ranges, 100,000-index bounded
extrema selection, deterministic ties, invalid ranges, repeated
timestamps, spikes and negative equity, exact fill pages, native
fees, overflow, mismatched result identity and a 12,000-sample /
12,000-fill per-report comparison through repeated headless frames.
The retained fixture contains only synthetic economic values.
Elapsed frame-test time is diagnostic, not a latency SLA. The
maximum supported decoded artifact size and sample/fill limits remain
unchanged. Full real-data rendering, interactive visual review and
production performance measurements remain open.
