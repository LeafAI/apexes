# F05.02 — Trend Guard V2 research candidate

This opt-in offline candidate lives at
`research/strategies/trend_guard_v2.drift`. The deployed V1 script and default
strategy selection are unchanged. No live promotion or recommendation follows
from this synthetic comparison.

## Fixed candidate

One Binance unit-multiplier Spot instrument quoted in USDT per fresh session.
The script accepts only one-minute closed bars using the causal time gate;
duplicates and overlapping bars cannot update indicators. Trade arrival counts
do not drive decisions. The three/eight-bar EMAs and eight-bar dispersion screen
entries against twice the frozen simulated taker fee plus a 10 bps buffer.
That buffer is not a measured slippage or spread estimate. Unknown fees block
entries; a fee hurdle at or above the fixed 1.5% target blocks entries too.

The candidate uses 50 USDT notional and the instrument lot size, no leverage,
a maximum of 15 entry attempts, and a three-minute elapsed entry gate. An exit
attempt resets a three-accepted-bar reentry brake; exits have a separate
one-minute elapsed retry gate. The 0.6% stop, 1.5% target and trend-break exits
use observed bar closes, not intra-bar stops or guaranteed fill prices.
Disable exits and risk exits do not depend on warm-up or costs. Open orders
block new intents. Engine execution, fees, risk policy and instrument conformity
remain authoritative. Restart/state recovery is not qualified.

## Comparison

```sh
cargo test --locked -p apexes-backtest --test trend_guard_baseline trend_guard_v2 -- --test-threads=1
```

The deterministic fixture uses the same 28 one-minute periods for both scripts,
with 30 trades and depth snapshots per minute; eight flat periods, twelve
rising periods and eight falling periods. Both use the same 1,000 USDT balance,
instrument, 10 bps taker fees and 500 ms causal order latency. The unsealed
fixture is stably ordered by observation time (bar close, not open) for both
causal runs, and both reports must record zero timestamp regressions. Reports retain
fills, fees, equity and performance measures; V2 must repeat its normalized
economic report, and a 100 bps taker fee or legacy open-time bar replay must
produce no V2 entries. This does not require either strategy to outperform.

For historical research, retain exact strategy, trade/depth/bar dataset and
coverage, hypothesis and cost/execution configuration using F05.01. Evaluate
both strategies on the same selected dataset and assumptions, separately
reporting net P&L, drawdown, turnover, fill count and fees. Tune only on the
training partition; reserve untouched walk-forward and sensitivity evidence.
The synthetic fixture is not historical source coverage, realistic spread
modeling, statistical validation, or proof of profitability. Those remain open.

## Pinned offline comparison command

`trend-guard-compare sources` prints the exact compiled V1/V2 source hashes.
Retain a version-1 `TrendGuardComparisonPlan` independently of the observations:
compiled source identities, observation-schema dataset manifest, source-coverage
receipts for every non-synthetic source identity, full Binance unit-multiplier USDT Spot instrument, starting
quote cash, maker/taker fees, causal latency, depth policy, execution policy,
explicit positive order quantity/notional/position limits and non-nil replay
namespace. Remaining engine settings are fixed by the version-1 implementation.

```sh
cargo run --locked -p apexes-backtest --bin trend-guard-compare -- sources
cargo run --locked -p apexes-backtest --bin trend-guard-compare -- \
  compare selected-plan.json ordered-events.json > comparison.json
```

The CLI bounds plan and event files to 4 MiB and 128 MiB. It checks the selected
source identities, sealed observation order, instrument scope and assumptions
before either strategy runs. Both unchanged compiled scripts run with fresh
interpreter, risk registry and engine state using identical data and policies.
The output retains the full plan, canonical plan hash, both full economic
reports and their canonical fingerprints; any validation or execution failure
returns no success report. This is an offline synchronous API. No live promotion,
configuration changes, strategy optimization or new execution authority occurs.

### Receipt-reconciled comparison mode

For datasets with explicit collection receipts, use the separate fail-closed
entry point:

```sh
cargo run --locked -p apexes-backtest --bin trend-guard-compare -- \
  compare-with-receipts selected-plan-with-coverage.json ordered-events.json \
  > receipt-reconciled-comparison.json
```

This mode requires a `SourceCoverage` value that covers every declared stream
for the entire selected time range, with complete non-overlapping windows,
unique receipt IDs, exact event counts and any declared contiguous source
sequences. Bar receipts must identify their interval. The sealed dataset,
receipt manifest and observations are verified before either candidate runs.
V1 and V2 must retain exactly the same reconciled coverage report, in addition
to the same manifest, fees, depth, execution and latency assumptions.

The result's `receipt_reconciliation` block reports checked/empty windows and
sequence availability. Both `receipts_independently_attested` and
`upstream_completeness_verified` deliberately remain false: these receipts are
caller-supplied claims reconciled against the selected bytes, not an independent
exchange attestation. This is an evidence-strength improvement over manifest
hashing alone, not proof that an upstream collector returned every market event.
Do not describe a synthetic fixture as historical evidence, and do not promote
F05.02 until a genuine, independently qualified source dataset becomes available.

2026-12-03: 119 strategy unit, 361 backtest unit and 16 Trend Guard integration
tests passed. The comparison regression verifies repeated fingerprints, both
nonempty execution reports, CLI round trip and refusal of reordered observations,
wrong source hash and missing required limits. Strict Clippy passed for all
strategy and backtest targets. Synthetic inputs do not qualify authentic source
coverage, actual exchange fill quality or strategy performance on unseen data.

## Opt-in instrument-scoped candidate (F04.01)

`research/strategies/trend_guard_v2_scoped.drift` is a separate offline
research candidate, not a replacement for the original V2 comparison
source or deployed V1. It keeps the one-minute Binance USDT Spot
decision rules and uses named scoped EMA(3), EMA(8) and stddev(8).
Entry attempts and accepted bars since exit are stored in transactional
instrument state. The existing elapsed-time gates remain instrument-local.

The 15-entry ceiling is now per instrument, not an account-wide cap.
Shared account balances, risk limits, working orders and position
reconciliation remain the engine's responsibility. Use only distinct
symbols in one venue/asset-class session; the position context is still
symbol-keyed. Scoped indicators admit positive prices up to 1e12.
No existing launch configuration selects this candidate.

Run the offline interpreter regression:

```sh
cargo test --locked -p apexes-strategy --test scoped_trend_guard -- --test-threads=1
```

It compares intents against independent original V2 sessions, including
asymmetric warm-up, fees, working orders, cold risk exits, duplicate
bars, entry budgets and checkpoint continuation. Synthetic positions
model fills for the callback tests; no exchange order is sent.
The checkpoint tests qualify strategy state only, not account recovery
or production deployment. The separate opt-in mean-reversion migration preserves its original
600-trade windows using the extended scoped SMA/stddev bound; the V2
strategy and its existing windows remain unchanged.
