# F03.05 — Independent fixed-cadence equity evaluation

Refs #250. Event-driven equity marks do not establish a daily (or
any other fixed-cadence) return series. This opt-in offline evaluator
accepts a caller-selected, regularly spaced equity curve in the
existing backtest report JSON shape, with an optional separately
selected reference curve. The legacy performance tracker, retained
report schema, and strategy and promotion behavior remain unchanged.

## Usage

```sh
python3 -B scripts/evaluate_periodic_equity.py \
  --report /private/report.json --sha256 <selected-report-sha256> \
  --period-seconds 86400 --target-per-period 0
```

Use independently selected SHA-256 commitments to the exact report
bytes. Optionally specify both `--reference` and `--reference-sha256`
for an aligned reference, and explicitly opt into `--annualize-365`.
The program emits a JSON evaluation to stdout or refuses without
emitting a positive result. Keep the selected files and ancestors
trusted and immutable; file verification is sequential, not a
cross-file snapshot or independent artifact provenance verification.

## Accepted observations

The equity curve contains 3–100,000 chronological samples in up to
16 MiB of decoded JSON per report. Equity must be strictly positive,
representable in the Rust decimal coefficient/scale domain, and
recorded at the exact caller-selected integral-second cadence
(1 second to 365 days). RFC3339 timestamps are compared as integer
nanoseconds after UTC normalization. Gaps, duplicate instants,
regressions, nonpositive equity and unsupported clock fields are
refused. The optional reference must have distinct selected bytes
and exactly equal sample instants. No interpolation, resampling,
sorting, calendar inference or gap filling occurs. The program does
not consume the legacy aggregate metrics or inspect execution fills.

## Definitions

For consecutive equity values E0 and E1, simple period return is
(E1 - E0) / E0. All reported returns and drawdown are fractions,
not percentage points. The explicit constant target is a return
per selected period, between -1 (exclusive) and 1 (inclusive).

- Total return: terminal equity change divided by initial equity.
- Sample period volatility: Bessel-corrected standard deviation of
  the simple period returns (denominator n-1).
- Period Sharpe: mean return in excess of the constant target divided
  by sample period volatility.
- Target downside deviation: root mean square of the negative excess
  returns, including zeros for periods meeting the target (denominator n).
- Period Sortino: mean excess return divided by target downside deviation.
- Maximum sampled drawdown: positive magnitude of the largest
  peak-to-observation decline divided by the running peak.
- Reference comparison: mean paired return difference, sample tracking
  error (standard deviation of paired differences) and information
  ratio (mean paired difference divided by tracking error).

A zero denominator produces JSON null rather than an invented zero
or infinity. Equity values and native equity change are serialized
as decimal strings. Computed statistics use a 160-digit Decimal
working context and a 34-significant-digit output representation;
they are numerical estimates, not symbolic exact rational arithmetic.
The optional square-root-of-time scaling uses 365 * 86400 / period
seconds as periods per year. It applies to volatility, Sharpe,
Sortino, tracking error and information ratio, not cumulative return
or drawdown. This convention assumes suitable return behavior and
continuous calendar sampling, not an exchange-specific trading year.

## Verification and limits

```sh
python3 -B -W error::ResourceWarning -m unittest discover -s scripts \
  -p test_evaluate_periodic_equity.py -v
```

Independent hand-computed synthetic cases include symmetric returns,
nonzero targets, downside deviation, flat/constant returns, extreme
decimal magnitudes, drawdown and scale-invariant benchmark comparison.
Tests exercise strict timestamp and digest selection, matching horizons,
nonregular files and CLI refusal. No real historical data is acquired.
The metrics are meaningful as investment returns only if the selected
equity series has compatible economic units and no external flows (or
has already been appropriately adjusted). The tool does not establish
these assumptions, source completeness, independent benchmark
investability, actual execution, profitability or deployment approval.
F03.05 remains in progress.
