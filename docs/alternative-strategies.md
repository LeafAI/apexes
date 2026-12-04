# F05.03 — Alternative strategy references

These fixed research candidates are deliberately small, transparent references.
They are not optimized, not live strategies, and not claims of positive returns.
The existing deployed scripts and strategy selection remain unchanged.

| Candidate under `research/strategies/` | Entry signal | Signal exit |
| --- | --- | --- |
| `reference_trend.drift` | 3/8-bar EMA positive gap | Fast EMA below slow EMA by 3 bps |
| `reference_mean_reversion.drift` | Discount to preceding eight-bar SMA | Close at or above preceding SMA |
| `reference_breakout.drift` | Close above maximum of preceding three closes | Close below preceding close by 30 bps |
| `reference_relative_strength.drift` | ETH return exceeds aligned BTC return | Relative return below -30 bps |

All use one-minute causally available closed bars and ETHUSDT Binance Spot
execution only. BTCUSDT is observation-only; relative strength requires
adjacent closes on both instruments and the exact same bar boundaries,
with the benchmark received before the target decision. A missing or late
benchmark suppresses entry, never causes retrospective execution. Duplicates
and overlapping bars cannot update the signal.

Common assumptions: 50 USDT entry notional rounded down to the instrument lot
size, 15 entry attempts maximum, three-minute entry pacing, one-minute exit
retry pacing, a 0.6% stop and a 1.5% target measured on bar closes, no leverage,
no shorting. An entry signal must exceed twice the frozen simulated taker fee
plus a 10 bps friction buffer, and that hurdle must be below the target.
This is a screening heuristic, not a forecast or measured execution cost.
Unknown costs block entries; risk and disable exits remain independent of
costs and warm-up. Engine risk checks and actual order conformity prevail.

## Identical synthetic comparison

```sh
cargo test --locked -p apexes-backtest --test trend_guard_baseline alternative_ -- --test-threads=1
```

Every candidate receives the same unsealed, observation-ordered fixture from
the V2 comparison (flat, rising and falling ETH prices) extended by eight
one-minute recovery bars at 101 USDT, plus flat BTC bars on identical
boundaries. The recovery supplies both an exit signal for mean reversion
and subsequent events for its delayed order to execute. Each independent run starts with 1,000 USDT,
10 bps taker fees, 500 ms causal order latency and a fresh engine limit checker:
maximum order quantity 1, maximum position quantity 1, maximum order notional
75 USDT. A repeated run must reproduce its normalized economic report,
including fills, fees, equity and performance. Tests require buys and exits,
zero timestamp regressions, no benchmark fills and bounded quantities and
notionals. Negative scenarios use 100 bps fees, legacy open-time replay,
a 0.001 quantity limit, and missing/late benchmark data.

The fixture is a verification of behavior, not a real historical dataset,
coverage receipt, cost model calibration or investment result. Retain real
strategy versions, immutable observation-ordered data and coverage, hypotheses,
configurations and result receipts using F05.01 before historical comparison.
Compare net P&L, drawdown, turnover, trade count and fees without claiming
superiority; use untouched evaluation windows for later F05.04–05 work.
Recovery, realistic execution sensitivity and live promotion remain unqualified.

## Pinned four-candidate offline comparison

The `alternative-compare` binary reuses the isolated Trend Guard comparison
executor, but binds exactly ETHUSDT and BTCUSDT Binance Spot instruments and
all four compiled reference scripts. Retain the version-1 selected plan
independently: exact source hashes, observation manifest, optional coverage,
full target and benchmark instruments, initial quote balance, maker/taker
rates, latency, depth and execution policies, explicit positive quantity,
notional and position limits, and a non-nil replay namespace. Both symbols
must have actual bar observations. The complete observation sequence is
verified without sorting, and benchmark-only fills are refused.

```sh
cargo run --locked -p apexes-backtest --bin alternative-compare -- sources
cargo run --locked -p apexes-backtest --bin alternative-compare -- \
  compare selected-plan.json ordered-events.json > comparison.json
```

Plan and observations are bounded to 4 MiB and 128 MiB. Each candidate gets
fresh interpreter, risk registry, engine and ledger state under the same
assumptions. The output retains the selected plan, canonical plan digest,
exact source identities and all four full reports and canonical digests.
Any input validation or execution failure prevents a success report. No
candidate is automatically ranked, optimized, selected or promoted.

The coverage-free exploratory path is reserved for the exact dataset source
identity `synthetic`. Every other source ID must include `SourceCoverage`
receipts matching the selected manifest and event bytes; a source-labelled
plan cannot bypass receipt admission through the original API or CLI. For a
report with an explicit receipt-reconciliation summary, use the distinct mode:

```sh
cargo run --locked -p apexes-backtest --bin alternative-compare -- \
  compare-with-receipts selected-plan-with-coverage.json ordered-events.json \
  > receipt-reconciled-alternative-comparison.json
```

This mode requires complete adjacent windows over the full half-open range,
unique receipt IDs, exact counts, interval-specific bar coverage and matching
stream identities. All four independently executed candidate reports must
retain exactly equal coverage evidence. The summary identifies all four
verified candidates, windows, empty windows and sequence coverage. It always
reports `receipts_independently_attested=false` and
`upstream_completeness_verified=false`: this reconciles caller-supplied claims
to the selected bytes but does not authenticate an exchange or prove that a
collector returned every event. Synthetic receipt tests do not qualify actual
historical data or unseen-market performance.

2026-12-03: 361 backtest unit tests, 59 historical dataset tests and 17 Trend
Guard/reference integration tests passed. Strict all-target backtest Clippy
passed. The new regression verifies nonempty target-only fills with fees,
repeated canonical digests and CLI refusal of reordered data, substituted
source sets, wrong benchmark instruments, missing benchmark observations and
missing risk limits. These synthetic results do not establish actual market
coverage, live fill quality, unseen-market effectiveness or profitability.
