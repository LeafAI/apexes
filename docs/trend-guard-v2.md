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
