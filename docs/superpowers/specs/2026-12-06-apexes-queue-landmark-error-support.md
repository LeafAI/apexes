# F03.02 — Fixed-horizon crossing timing support

Refs #247. The selected, frozen-factor landmark comparison reports timing
error statistics in addition to paired crossing outcomes. For each of the
seven predeclared horizons and three fill thresholds, only samples with
the full observed horizon are eligible.

## Matched crossings

When both recorded and predicted crossings occur by the inclusive
horizon, compute the signed error as predicted minus recorded crossing
elapsed time. Positive values mean the observed crossing came first.
Separate observed-earlier, simultaneous and predicted-earlier magnitude
distributions. Record exact integer nanosecond count, sum, squared sum
and extrema, plus signed, absolute and squared error sums. Empty groups
have null extrema; a simultaneous observed pair has a real zero error.
The signed sum reconciles with the difference of the two elapsed-time
sums on the matched cohort. No floating point or per-sample output is
needed.

## Censored crossings

When only one crossing occurred by the horizon, report the elapsed
distance from that crossing to the horizon as a lower-bound magnitude,
separately for observed-only and predicted-only. If the missing crossing
ever occurs, the actual magnitude is strictly greater than that bound.
A zero bound is possible at the exact horizon and is not a zero matched
error. Crossings known only after the horizon are deliberately treated
the same as absent crossings at that horizon. Neither-crossed samples
have no timing error or bound. Shorter windows remain excluded entirely.

## Reconciliation and claim ceiling

Each timing inventory reconciles with the independently maintained
paired outcomes. All moment sums and extrema reconcile across passive
buy/sell groups separately for training and holdout. The crossing scan
and selected factor are unchanged. Fixed-size counters suffice per
horizon and threshold; the selected-byte closure remains intact.

These conditional statistics are descriptive. Matched timing errors
are not an estimate for all orders; censoring bounds are not imputed
errors, measured latency or evidence that an eventual crossing exists.
No representative calibration or independent source qualification is
claimed. Issue #247 remains in progress.

Run the offline queue regression suite:
```sh
python3 -B -W error::ResourceWarning -m unittest discover -s scripts -p 'test_*queue*.py'
```
