# Quote movement conditioned on recorded observation gaps (#248)

Retain an exact, bounded description of adjacent observed quote
movements inside each synchronized normalized depth segment.
Only a snapshot followed by a linked increment, or two linked
increments, produces a transition. An invalidation closes the
series; neither reset gaps nor unobserved intermediate prices
are incorporated into movement statistics.

Classify each transition by its kind (snapshot-to-increment or
increment-to-increment) and the observed nanosecond gap. Fixed
inclusive lower bounds are 0, 1 ns, 1 ms, 10 ms, 100 ms, 1 s and
10 s. Equal timestamps occupy the zero bucket even when prices
change. The final bucket includes every longer supported interval.

Each cell retains exact count, elapsed sum, zero count and extrema,
and the signed and absolute rational movements of best bid, best
ask, spread and doubled midpoint. The 3-by-3 bid/ask direction
table retains observed joint movements. The same observations
are aggregated by kind and gap bucket independently. Empty cells
have null extrema, not invented zero observations.

The sum of all gaps must equal the sum of the independently
retained segment spans, and the maximum must match the largest
within-segment gap. The first kind has exactly one transition
per bridged segment; the remainder are linked increments.
All movement totals, extrema and joint direction cells reconcile
with the independently accumulated quote transition summary.
Only bounded counters and exact fractions are retained for each
fixed cell; no additional list of events is needed.

The paired reviewer retains independent summaries per market;
it neither combines market prices nor relaxes the selected-byte
closure. The observation clock does not establish exchange
latency, continuous source availability, or any time-weighted
price. No path between recorded endpoints is inferred. Genuine
collector and independent reference coverage remain outstanding.

Run:
```sh
python3 -B -W error::ResourceWarning -m unittest discover -s scripts -p 'test_*depth*.py'
```
