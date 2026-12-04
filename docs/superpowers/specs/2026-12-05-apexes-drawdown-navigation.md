# 9.5 — Exact sampled drawdown episode navigation

Refs #270. The retained report already renders bounded overview plots
and an exact sample inspector. This adds a descriptive episode index
over the full retained equity sequence, independent of plot resolution,
so individual peaks, troughs and observed recoveries are navigable.

The last equal or higher equity sample is the high-water anchor.
A strictly lower next sample starts an episode; the earliest exact
minimum equity becomes its trough. A return to or above the anchor
closes the episode at that sample. The final underwater episode is
unrecovered, not assigned an artificial recovery timestamp.
Equal UTC timestamps remain distinct indices in retained order.
A shared recovery/next-peak index belongs to the later episode in
the inspector. No interpolation or timestamp-based reordering occurs.

Depth uses the model's existing signed checked Decimal percentage.
The worst displayed depth is selected by that percentage, with ties
resolved to the earliest episode; the exact within-episode trough is
chosen using equity, not rounded depth. Negative equity is not
clipped. Episode duration is the number of adjacent retained sample
intervals, NOT wall-clock duration or trading periods. Underwater
counts exclude the peak and recovery sample. Longest span ties
retain earliest episode. No episode is represented by invented zero
depth, recovery or duration.

The index is built once per immutable report when opening the viewer.
It is receipt-bound, linear in sample count, with at most 50,000
episodes for 100,000 samples. All/recovered/unrecovered filters are
contiguous slices, page size 25. Exact sample lookup is logarithmic
and does not scan the curve each frame. Primary and comparison
episodes are independent. The existing comparison guard requires
identical timestamps and other receipt compatibility.

The collapsible table lists peak/trough/recovery-or-last UTC and
indices, signed depth and observed intervals. Navigation buttons
set the plot sample range and exact inspector to the selected
episode peak, trough or recovery/last. Overview projections still
obey the existing point cap; the exact inspector is unchanged.
Plot range navigation does not automatically alter the independent
fill filter. No report data, strategy configuration or receipt is
modified.

## Verification

```sh
cargo test --locked -p apexes-ui --lib backtest_report::episodes
cargo test --locked -p apexes-ui --test backtest_report
```

Unit tests cover equal peaks and troughs, recovery boundaries,
negative equity, monotonic and singleton curves, stable ties and
full-cardinality pages. Integration tests cover exact selected
receipts with duplicate timestamps, independent aligned comparison
episodes and headless report construction. This is observed sampled
evidence, not intraperiod extrema, execution verification,
production profitability or a native display latency SLA.
Issue #270 remains in progress.
