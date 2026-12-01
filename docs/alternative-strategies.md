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
