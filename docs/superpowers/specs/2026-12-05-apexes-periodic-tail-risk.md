# F03.05 — Fixed-cadence empirical tail loss

Refs #250. An opt-in offline evaluator extends selected equity analysis
with empirical loss quantiles and expected shortfall. The existing
fixed-cadence evaluator and retained report schema are unchanged.

## Inputs and selection

```sh
python3 -B scripts/evaluate_periodic_tail_risk.py \
  --report retained.json --sha256 SELECTED_SHA256 \
  --period-seconds 60 --confidence 0.95
```

The optional --reference and --reference-sha256 must be supplied
together. Reference bytes must be independently selected and distinct
from the primary report. Both use the existing strict equity parser:
3 to 100,000 positive samples in the Rust Decimal domain, 16 MiB
per report, exact UTC instants at the caller's fixed cadence. A paired
evaluation additionally requires identical timestamps at nanosecond
precision. No sorting, resampling or missing-value filling is used
for time-series input. Legacy performance metrics are not consulted.

## Empirical calculation

For each adjacent equity observation, the signed loss is
(previous equity minus next equity) divided by previous equity.
Negative loss means a gain; no floor at zero is imposed.
Confidence c is an exact decimal between 0.5 and 0.999 inclusive.
For n returns, require n times (1-c) to be at least one. This is
a minimum mathematical sample requirement, not a statistical
adequacy claim.

Sort losses in ascending order for the quantile definition:
historical VaR is the observation at one-based rank ceil(n*c).
For empirical expected shortfall, average the largest n*(1-c)
loss observations, using a fractional weight for the next
observation when the tail mass is nonintegral. At integer mass,
the nearest-rank VaR observation need not itself contribute to ES.
Ties do not expand the mass. The result reports full and fractional
weights, counts strictly above/equal/below VaR, counts of gains,
losses and zeros, and the earliest worst observation interval.
All rankings, ties and weights are calculated with exact rational
arithmetic. Weighted sums use 256-digit Decimal working precision;
ratios are rendered using the existing 34-significant-digit policy.
These rendered statistics are rounded, not exact rational receipts.

For paired reports, active loss is reference simple return minus
primary simple return at each aligned observation. Quantiles and
shortfall are computed from those paired losses, not by subtracting
the two marginal quantiles. The reference is an independently
selected equity series, not necessarily an economic benchmark.

The result binds both exact selected report digests, cadence,
confidence, sample horizon and calculation conventions. It contains
bounded summary statistics, not an unbounded tail observation list.
The implementation stores at most the selected bounded series and
uses an O(n log n) sort. A refusal emits no positive receipt.

## Verification

```sh
python3 -B -W error::ResourceWarning -m unittest discover -s scripts -p test_evaluate_periodic_tail_risk.py -v
python3 -B -W error::ResourceWarning -m unittest discover -s scripts -p test_evaluate_periodic_equity.py -v
```

Nineteen new tests include independent empirical quantile integration
with exact fractions, integer and fractional mass, ties, all gains,
flat and extreme equity, minimum effective mass, paired active
risk, exact timestamp alignment, selection refusal, deterministic CLI
output, and maximum supported cardinality. Existing evaluation tests
remain unchanged.

These are in-sample descriptive statistics, not a calibrated future
loss distribution, capital requirement, confidence interval, or
investment recommendation. No cash-flow adjustment, annualization,
source provenance or actual strategy execution is established.
Issue #250 remains in progress.
