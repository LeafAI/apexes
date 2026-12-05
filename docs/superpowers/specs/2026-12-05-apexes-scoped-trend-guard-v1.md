# F04.01 — Opt-in scoped trade-based Trend Guard V1

Refs #251. The original testnet-only trade strategy
`deploy/strategy.trend_guard.drift` continues to be the legacy single-symbol
script. The separate offline research variant
`research/strategies/trend_guard_v1_scoped.drift` is not selected by any
deployment default or existing comparison manifest. It differs from the
closed-bar, fee-aware V2 research strategy.

## Scope and intent parity

The variant admits trade callbacks for distinct Binance USDT Spot
instruments with multiplier one and positive prices at most 1e12. A
resolved event instrument context is required. Non-trade events and
unsupported markets do not populate scoped state. The legacy
`step` and `notional` parameters, sizing, dust handling, thresholds,
risk exits, and all default values remain unchanged. In particular the
shared step parameter must be suitable for the selected instruments;
the variant does not introduce automatic instrument-specific sizing.
Parameters are shared across the strategy, just as when independent
legacy instances receive the same parameter values.

Five counters are stored through `ctx.state_get` / `ctx.state_set`
instead of mutable interpreter globals: accepted trades, last order,
last exit attempt, cooldown end and sent entry intents. The three named
native indicators retain the original EMA(30), EMA(120) and rolling
standard deviation(120). They update before working-order and enabled
checks. No new time gate, deduplication or event scheduling is
introduced: every admitted callback advances its instrument just as
the legacy trade-count logic does. Rejected or duplicate market data
must still be handled by the surrounding ingestion/replay policy.

The stop cooldown remains three times the selected trade-count
cooldown. Exit retries remain independent of entry order spacing and
indicator warm-up; an unfilled intent consumes the same retry or entry
budget as in the original. Each instrument has its own entry cap,
which can multiply total possible intents across instruments. It is
not an account-wide order or exposure limit. Position and open-order
lookups are symbol-keyed, so identical symbols across venues or asset
classes are outside the supported scope.

## Checkpoint and verification

For offline use, construct the strategy with the explicit scoped
checkpoint constructor and selected instruments. The existing version-1
payload stores the five counters and the native indicator state; use the
exact scoped configuration hash in StateIdentity. Restore into a fresh
isolated candidate before replay continuation. This is not a live
restart policy and does not persist fills or account state.

```sh
cargo test --locked -p apexes-strategy --test scoped_trend_guard_v1
```

Seven integration regressions exercise the actual interpreter against two
independent original V1 instances, using synthetic positions and working
orders. They compare full intent fields through asymmetric warm-up,
cold risk exits and unfilled exit retries, per-symbol caps, hot notional
updates, working-order/enable gates, stop cooldown, checkpoint
continuation and unsupported event refusal. The checkpoint test compares
both continuation intents and deterministic checkpoint bytes.

No changes to the production runtime, risk policy, original strategies,
or shared limits are made. These fixtures do not prove profitability,
execution quality, live deployment readiness or durable account recovery.
The separate 600-trade mean-reversion migration uses an extended bound
for only SMA and standard deviation; Trend Guard V1 remains unchanged.
