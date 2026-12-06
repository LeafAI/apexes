# Observed-window support for attrited queue samples (#247)

Fixed landmarks must remain fully observed. A sample whose retained duration
is between adjacent landmarks cannot contribute to the later landmark,
including when both crossings have already been observed. This diagnostic
does not change the eligible population, fit, threshold or landmark.

For each attrited sample, compare its earlier fixed-horizon outcome with
its actual recorded window-end outcome. These two outcomes are monotone;
the nine feasible cells retain exact counts and the duration remaining
after the earlier horizon. Each cell retains independent matched-error
and censored-bound summaries at both boundaries. New crossing offsets
are measured from the earlier horizon and remaining observed time is
measured from the crossing to the actual end. Count, sum, squared sum,
extrema and the offset/remaining mixed product are recorded exactly.

The per-cell earlier timing summaries reconcile with the independently
accumulated excluded timing support. The actual window extensions
reconcile with a threshold-independent attrition-duration accumulator.
The end timing summaries reconcile with a separate aggregate. Newly
observed crossing offsets, remaining times and duration moments obey
the exact additive identities. Previously matched errors are unchanged;
resolved earlier one-sided crossings preserve direction and the known
earlier crossing, while persisting bounds use the actual observed end.

The diagnostics reconcile across passive-side partitions. Empty support
has null extrema, not fabricated zero observations. No crossing beyond
the observed end is used, and no later-landmark outcome is inferred.
Variable-duration support is not a fixed-horizon probability or evidence
of noninformative censoring or representative performance.

Run the queue Python regression suite with ResourceWarning as error.
Issue #247 remains open pending external evidence.
