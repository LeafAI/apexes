# F03.02 — Training-only queue factor deletion sensitivity

Part of #247. The selected isolated passive-order calibration reports a
factor minimizing the training grid's rounded mean absolute fill-fraction
error. A single minimum is not evidence of stability: deleting an
individual observation may change the minimizing factor. This offline
diagnostic exposes that sensitivity without changing the original
calibration or using holdout labels to fit alternative factors.

## Selected evidence

```sh
python3 -B scripts/review_queue_training_stability.py evidence/queue \
    --sha256 "$EXPECTED_SELECTION_DIGEST"
```

The existing selected-directory reader and numeric reviewer verify the
selected marker, input, original binary digest label and report. The
same exact arithmetic and report-rounding tolerance are applied before
the additional analysis. The original holdout is checked for arithmetic
consistency at the original selected factor, but is never passed to the
deletion analysis. No executable or network call is made.

## Exact finite-grid diagnostic

For each training observation in turn, remove only that observation.
For every existing candidate, subtract the deleted observation's
normalized absolute loss from the full training loss sum, and divide by
the remaining training count. This is algebraically equivalent to
scoring each remaining training subset from scratch. The arithmetic
uses exact bounded rational numbers; the selected original Rust score
may differ by its already documented numeric rounding band.

Record the smallest exact minimizing factor of each remaining subset.
Distinguish this deterministic tie-break winner from the set of all
exact minima and the set of candidates within the existing absolute
numeric rounding band of the minimum. Compare it with both the original
selected factor and the smallest exact winner of the full training
sample. Report the selected factor's excess remaining mean error and
absolute factor displacement.

For each deletion, compare the chosen deletion winner's loss on the
omitted training observation with the original selected factor's loss
on that observation. The omitted row did not choose its deletion winner,
but the original factor did use it. This is not an independent holdout
comparison or an unbiased generalization estimate.

Aggregate results over all training deletions and by the deleted order's
passive side. For each fixed grid factor retain exact minimum membership,
rounding-band membership and tie-break winner counts, and reconcile the
side partitions. No order identities, raw observations or alternative
holdout-factor predictions are emitted.

## Bounds and interpretation

With one training observation, no nonempty remaining fit is possible.
Report this explicitly and preserve empty group statistics as null, not
zero. With multiple observations each row contributes exactly one
deletion. The extra prediction work is linear in the existing grid
work (one prediction per training observation/candidate). No quadratic
sample refitting or persistent per-row loss matrix is used. The report
contains at most three fixed-grid count tables (overall, Buy, Sell).
The existing grid-work and rational-bit bounds are enforced; the
reconstructed full-training sums must reconcile exactly.

A stable result only means resistance to individual deletions within
the supplied grid and selected training observations. A changed
tie-break winner can occur even when the original remains an exact
minimum; the membership counters retain that distinction. The diagnostic
does not choose a replacement production factor, establish confidence
intervals, qualify independence or representativeness of empirical
labels, prove real queue positions or authorize deployment.

## Tests

Fifteen regressions cover conflicting and stable labels, flat minima,
rounding-band near ties, one-sample and empty-side behavior, exact
brute-force deletion equivalence, linear work, bounded arithmetic,
holdout isolation, original report validation, descriptor-pinned
selection and CLI refusal. The standard CI suite runs the reviewer.
Actual independently attested depth and maker-fill evidence remains
necessary to close #247.
