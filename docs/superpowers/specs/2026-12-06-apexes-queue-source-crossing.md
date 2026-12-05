# Selected source fill-threshold crossing diagnostics (F03.02)

Issue #247 remains in progress. This offline reviewer compares recorded maker
fill milestones against the retained tape using the original training-selected
queue factor. It does not change simulation or execution behavior.

## Invocation

```sh
python3 -B scripts/review_queue_source_crossing.py "$selected_root" \
  --sha256 "$retained_source_selection_digest"
```

The existing source closure pins and checks all six selected files before
diagnostic execution and checks their bytes again before returning. Selection,
numeric admission, sample inventory and normalized source reconciliation are
unchanged. The report does not evaluate alternative holdout factors.

## Milestones and boundaries

For each admitted order, independently accumulate eligible trade quantities and
recorded maker fills over the interval (acceptance, observation horizon].
Equal timestamps are grouped within each source; no ordering is inferred
between sources. At each tape timestamp the predicted quantity is the eligible
volume less the fixed visible queue estimate, floored at zero and capped at
the order quantity. Record the first timestamp at which each of three milestones
is reached:

- First strictly positive quantity.
- At least half of the original order quantity.
- The entire original order quantity.

The half threshold is an exact rational comparison, not a rounded lot size.
The final observed quantity, eligible volume and predicted quantity must
reconcile with the admitted sample and fixed-factor horizon prediction.
Crossings must be ordered and within the original window. A milestone not
reached by the horizon is right-censored, not assigned a zero time or treated
as impossible after the horizon.

## Reporting

For each milestone classify samples into neither reached, observed only,
predicted only, observed earlier, equal recorded timestamps, or predicted
earlier. Report elapsed nanosecond distributions for each source's reached
milestones, censoring durations and directional differences for paired
unequal crossings. Equal timestamps are counted separately; no difference
is imputed for unpaired samples.

Training and holdout have separate overall and passive-side cohorts.
Counts, extrema and milestone nesting reconcile across cohorts and source
closure. Empty distributions have explicit zero counts and null extrema.
Only aggregate data and selection digests are returned, not order or fill
identifiers, individual observations or absolute timestamps.

## Limits

This is a descriptive diagnostic of selected normalized evidence. Differences
do not measure exchange execution latency and matching timestamps do not prove
clock alignment or trade/fill identity. Neither a crossing nor a censored
observation proves queue position, continuous order lifecycle, independent
provenance, completeness, empirical calibration or deployment readiness.

Tests use synthetic fixtures for exact thresholds, timestamp ties, censoring,
both sides, horizon boundaries, inventory reconciliation, pinned source
mutation and redacted refusals. Production evidence remains necessary.
