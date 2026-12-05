# F03.02 — Chronological support and fixed-factor queue error

## Scope

An isolated calibration's training and holdout score averages conceal temporal
support and concentration of error. This offline diagnostic consumes the same
digest-selected input, report and binary identity as the existing numerical
review. It compares the already selected training factor with the retained
labels; it does not choose a new factor from either partition.

```sh
python3 -B scripts/review_queue_temporal.py evidence/queue-calibration \
    --sha256 "$EXPECTED_SELECTION_SHA256"
```

The selected files remain pinned through independent numerical validation and
the final digest checks. No executable is loaded or run, no market or account
service is contacted, and no settings are changed.

## Chronological support

The chronological order of retained observations is validated by the existing
input admission rules. Each training or holdout partition is reported
separately. Its elapsed span is the interval from the first selected snapshot
to the last observation end. For each order, snapshot age is the interval from
snapshot to acceptance, and observation horizon is the interval from
acceptance to observation end.

The selected window duration is the sum of those ages and horizons. The
partition span must exactly equal that duration plus the sum of gaps between
successive selected windows. The selected window fraction is the ratio of
selected window duration to elapsed span. This is **not** measured collector
uptime, trade feed completeness, market activity coverage or an outage rate.
The separate split report records the gap from the last training observation
end to the selected boundary and from that boundary to the first holdout
snapshot; it does not add the split gap to either partition.

All differences are exact nanoseconds, with UTC-offset normalization and no
floating-point clock arithmetic. Distribution summaries include counts,
integer sums, extrema, exact rational means and nearest-rank p50/p95/p99.
Empty distributions have null extrema, means and quantiles. Unix timestamps
are encoded as decimal strings to retain precision.

## Retained tape and snapshot sequence observations

For each order, retained trade timestamps are checked within the admitted
causal observation horizon. Summaries distinguish time to the first retained
print, time from the last retained print to the observation end, spacing
between adjacent retained prints, equal-timestamp pairs, and orders with no
retained prints. Maximum spacing per order also includes both boundaries; an
empty tape contributes its entire observation horizon to this distribution.
An empty tape may indicate inactivity or missing data; neither is inferred.

Model-eligible prints are also measured separately. Each retained print is
classified by aggressor side and limit-price eligibility; the eligible
quantity for every order must exactly reconcile with the numerical review.
The report distinguishes orders with no eligible prints from orders with
no retained prints and measures eligible-print spacing and boundary waits.
This is evidence about the isolated model's admitted input, not a claim
about actual executions, missing trades or exchange-level coverage.

Consecutive snapshot sequences are classified as advanced, equal, regressed or
missing. Counts include only adjacent selected snapshots, not intermediate
updates, and are not a check of native update continuity or a claim about
exchange resets. The comparison across the split is shown separately.

## Fixed-factor temporal error

Every admitted order uses the same validated training-selected factor.
Earlier and later halves of each partition split by order count, assigning
the extra sample to the earlier half for odd counts. Empty halves retain
zero counts and null averages. No boundary depends on a label or prediction.

The exact cohort accumulators are reused; their sum must reproduce each
partition's total. Error signs are classified in chronological order with
counts, numbers of contiguous runs, longest runs and adjacent sign changes.
Holdout-minus-training differences are exact rational differences of
selected descriptive statistics, not confidence intervals, drift tests,
effect-size inference or evidence of independent samples.

## Qualification and limitations

The regression suite covers nanosecond offsets, nearest-rank boundaries, empty
tapes, equal timestamps, sequence observations, split and span identities,
chronological signs, odd/singleton partitions, fixed factor usage, bounded
work and mutation rejection. The hosted synthetic calibration retains the
temporal report with the prior evidence artifacts and checks the exact
synthetic split gap and holdout errors. Neither synthetic nor caller-declared
recorded evidence establishes empirical calibration, native feed
completeness or statistical confidence. Issue #247 remains in progress.
