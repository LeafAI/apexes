# F03.02 — Fixed-cohort queue calibration diagnostics

## Scope and reproduction

The existing isolated queue calibration reviewer verifies the selected
training grid and holdout predictions, and the fit diagnostics describe
continuous algebraic geometry. This additional offline report examines
the fixed training-selected factor across predeclared order cohorts.
It does not search for a new factor in any cohort, including training
cohorts, or use holdout labels to choose factors or cohort boundaries.

```sh
python3 -B scripts/review_queue_cohorts.py evidence/queue-calibration \
    --sha256 "$EXPECTED_SELECTION_SHA256"
```

The same bounded selected-input contract is used. The selected marker,
input and report remain pinned through structural and numeric validation,
cohort calculations and final checks. No binary is executed by the
reviewer. The binary digest identifies a selected producer artifact but
does not attest its execution or source identity.

## Fixed groups

Training and chronological holdout samples remain separate. Each
dimension independently partitions every sample exactly once. Dimensions
are marginal summaries, not an exhaustive cross-product or a set of
independent samples.

| Dimension | Fixed categories |
| --- | --- |
| Passive side | Buy, Sell |
| Visible ahead / order quantity | Zero, positive below one, one or more |
| Eligible traded volume / order quantity | Zero, positive below one, one or more |
| Snapshot age (ms) | Zero, (0,100], (100,1000], above 1000 |
| Observation horizon (ms) | (0,1000], (1000,10000], above 10000 |

The two time dimensions compare exact nanosecond differences, without
rounding to milliseconds. The tape-volume dimension uses retained
post-acceptance observations and is descriptive, not an ex-ante feature
available when an order is placed. No dimension is defined by the
observed fill label or the predicted fill.

## Statistics and reconciliation

Use the same independently validated selected-factor prediction for every
sample. For quantity q, prediction p, and supplied label y, let
e = (p-y)/q. Compute exact reduced rational values for:

- Sample-weighted mean absolute error, mean signed error, and mean
  squared error (without taking a square root).
- Sample-weighted mean predicted and observed fill fractions.
- Quantity-weighted absolute error = sum(abs(p-y))/sum(q), and signed
  error = sum(p-y)/sum(q).
- Total order quantity and absolute/signed quantity differences.
- Error direction counts and the full nine-cell confusion matrix
  (actual class as row, predicted class as column; zero/partial/full).

Empty cohorts have zero counts and sums, and null means. The quantity
weighted statistics are descriptive sums over selected isolated orders,
not market volume or a simulated portfolio. Different weighting schemes
can yield different results; neither is a selection rule.

Each marginal dimension is reconciled against the partition's complete
exact accumulators and confusion cells. Overall means and full-fill
counts are independently compared with the existing numeric reviewer.
The existing rational bit budget applies to every accumulator and
squared-error calculation; no approximation is used to evade it.

## Qualification limits

The deterministic tests cover exact thresholds, all confusion cells,
weighting differences, empty cohorts, refusal of tampered evidence,
partition accounting and absence of alternate holdout factor evaluation.
Hosted CI additionally retains a cohort report for the existing synthetic
calibration CLI fixture and checks the selected factor and exact holdout
matches. It does not establish sample representativeness, statistical
confidence, empirical maker-label accuracy or production readiness.
Issue #247 remains in progress; no deployment authorization is given.
