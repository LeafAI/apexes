# F03.02 — Paired selected queue benchmark diagnostics

Part of issue #247. Aggregate loss comparisons can hide observations on
which a calibrated queue model performs worse. This offline diagnostic
compares the already training-selected factor with fixed reference
predictions on the exact selected observations, separately on training
and chronological holdout.

## Reproduction

Use the existing queue calibration selection and its independently retained
SHA-256 digest:

```sh
python3 -B scripts/review_queue_benchmarks.py evidence/queue \
    --sha256 "$EXPECTED_SELECTION_SHA256"
```

The selected input/report closure remains pinned through the numerical
review and final digest verification. No calibration binary is executed.
The existing strict numerical reviewer recomputes the original training
grid and selected report; the diagnostic refuses inconsistent inputs or
outputs rather than substituting its own selected factor.

## Reference predictions

Five predeclared references are compared with the same selected factor:

- zero fill (fraction zero);
- full fill (fraction one);
- no visible queue ahead (factor zero);
- full visible queue ahead (factor one);
- unweighted mean of recorded training order fill fractions.

The last reference is computed once from training labels only and is
carried unchanged to holdout. It is not a quantity-weighted average,
and it need not represent a possible rounded execution quantity.
It is a rational prediction of a normalized fraction, not a trading
or execution model. The endpoint factors are fixed, not searched on
holdout. The diagnostic does not pick a winning model, change the
selected factor, or choose a reference after viewing holdout labels.

## Paired metrics and partitions

For every selected order and reference, compare absolute and squared
loss on the normalized fill fraction. The signed difference is
selected loss minus reference loss; negative is improvement.
Retain counts of improvement, equality and regression, exact summed
improvement/regression magnitudes, paired delta extrema, mean losses
and mean difference. Relative reduction is one minus selected total
loss divided by reference total loss; it is null for a zero reference
loss denominator and may be negative.

Also compare three-class (zero, partial, full) correctness and binary
full-fill correctness on the same observations. Each paired matrix
counts both correct, only selected correct, only reference correct
and neither correct. Partial-class agreement does not imply exact
fill-quantity agreement.

Report these diagnostics for each complete partition and separately
for passive Buy and Sell. Empty side groups have null means, extrema
and relative reduction rather than fabricated zero rates. The side
counts, exact losses and matrices must reconcile to the overall
partition, and the selected and endpoint absolute losses and binary
full-fill mismatches must agree with the existing exact scorer.
Training and holdout are never pooled.

## Verification and limitations

All fractions remain exact and bounded, with a separate additional
diagnostic work budget. CI runs deterministic tests for conflicting
paired outcomes with equal aggregate loss, zero-denominator and
negative relative reduction, independent side partitions, fixed
holdout factors, training-only baseline construction, malformed
selection and the synthetic producer fixture.

This diagnostic does not establish statistical confidence, model
superiority, independently verified maker labels, depth feed integrity,
empirical calibration or deployment authorization. Real market evidence
and independent provenance remain required. Issue #247 remains open.
