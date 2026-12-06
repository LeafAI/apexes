# Alpaca selected normalized observation cadence (#236)

The selected collection campaign reviewer additionally accounts for
receipt-local observation timing. Each admitted epoch defines a
separate monotonic elapsed origin. The diagnostic never subtracts
elapsed times from different epochs, including recorded reconnect
epochs within the same collection.

For all retained rows together and each selected symbol separately,
report four distinct support classes: refused admission, admitted
without rows, one row, and multiple rows. Report the elapsed time
before the first and after the last row only for nonempty windows;
an admitted empty window has its own duration. The three intervals
(leading, adjacent gaps, trailing) exactly partition a nonempty
window. All original rows, including repeated IDs, remain counted.

Each adjacent elapsed gap contributes to exact integer count, sum,
minimum, maximum and a fixed bucket with inclusive lower bound.
Bounds are 0, 1 ns, 1 ms, 10 ms, 100 ms, 1 s and 10 s; the zero
bucket isolates identical elapsed timestamps. Empty distributions
have no extrema. Campaign aggregation merges only existing
within-epoch gaps, not boundaries. Same-symbol adjacency is
computed independently of the interleaved global arrival order.

For each symbol, the joint counts of equal/advanced monotonic elapsed
time and regressed/equal/advanced source time reconcile with the
existing reviewed source-time summaries. For the combined series,
only adjacent symbol-pair counts and elapsed gaps are computed;
cross-symbol source ordering is not asserted. Receipt-local and
campaign row totals, admitted support and scope counts reconcile
with the existing admission and ID accounting.

The reconnect reviewer exposes the already validated observation
duration in its epoch summary; receipt and selection schemas do not
change. The report retains selection ordinals, relative durations
and aggregate counts, not raw trade IDs or absolute timestamps.

These are descriptive observations of retained normalized rows,
not a proof of exchange inactivity, completeness, transport loss,
latency, cross-epoch clock alignment or representative arrival
rates. Live API access and production qualification remain open.

Run the offline regression suite without credentials:
```sh
python3 -B -W error::ResourceWarning -m unittest discover -s scripts -p 'test_*alpaca*.py'
```
