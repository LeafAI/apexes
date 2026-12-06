# Paired reset quote endpoint diagnostics (#248)

Compare the last valid retained quote before a reset with the next
recovery snapshot. These are discrete endpoints, not a quote transition
within a synchronized segment. Leading and trailing gaps do not
supply paired endpoints. Count their invalidations separately so that
the paired denominator reconciles with the independently reviewed journal.

For each pair, partition elapsed recorded time into last-valid to first
invalidation, first to last invalidation, and last invalidation to
snapshot. Retain count, zero count, exact sums, squared sums, extrema,
and component products. Reconcile the total and recovery moments;
the single-invalidation case necessarily has zero invalidation span.
Check the existing reset-duration marginals and independently
reconstructed terminal best price and quantity at the segment ordinal.

Group by one or multiple invalidations and fixed inclusive observation
gap buckets. Retain best bid, best ask, spread and doubled-midpoint
differences; bid/ask top-level change classes; exact relative-spread
and best-level imbalance band transitions and joint directions.
Reconcile class and direction marginals. Aggregate using bounded
counters, with only observed joint cells and no cross-market pooling.

Neither endpoint equality nor difference proves order identity, flow,
continuous quotes, exchange outage or exchange latency. This reviewer
adds offline retained evidence diagnostics, not genuine independent
source qualification. Tests include both markets, empty and unpaired
support, zero timestamps, exact arithmetic, invalidation inventory,
marginal tampering and selected receipt pinning. Issue #248 remains open.
