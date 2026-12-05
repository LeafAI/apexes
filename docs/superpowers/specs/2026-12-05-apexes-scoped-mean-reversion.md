# F04.01 — Opt-in scoped 600-trade mean reversion

Refs #251. The original `deploy/strategy.mean_reversion.drift` remains
unchanged (testnet-only, single symbol). The distinct offline research
script `research/strategies/mean_reversion_scoped.drift` must be chosen
explicitly. It is not a deployment or strategy-registry default.

## Bounded windows and state

Only the standalone scoped SMA and rolling population standard deviation
admit periods up to 600; the 512 limit remains for EMA, RSI, ATR, MACD
and Bollinger. Native checkpoint restoration applies the identical
per-indicator limits, including the explicit Bollinger check. For a price
at most 1e12, even 601 squared inputs (before eviction) sum to at most
6.01e26, below the Decimal coefficient bound (~7.92e28). The existing
128-key, 16-indicator-per-key, data-value and checkpoint byte limits are
unchanged. Large populated selections may still be refused by checkpoint
size validation; the migration does not promise a maximum-size checkpoint.

The existing checkpoint payload schema is unchanged. Old bounded states
remain valid; an older executable may refuse a newer 600-period state.
No silent truncation or fallback to a 512-sample window is allowed.

Seven data keys retain the guard anchor, consecutive rejected prints,
accepted trade count, last order, cooldown end, entry ordinal and entry
budget independently per event instrument. Rejected prints update only
the consecutive-rejection count; a resync accepts the triggering trade
and reanchors without resetting either rolling window. Warm-up, working
order and order-gap gates, exit ordering (including the original warm-up
gate even for exits), rounding, dust and all parameter defaults retain the
legacy decisions. Disabled and working-order callbacks still update
accepted observations. Parameters are shared and must fit each selected
instrument. Entry caps are per instrument, not an account-wide cap.

The supported migration admits only resolved distinct Binance USDT Spot
instruments with multiplier one, positive bounded trade prices and
symbol-keyed position/order context. It does not resolve same-symbol
cross-venue/asset-class collisions or define new deduplication rules.

## Verification

```sh
cargo test --locked -p apexes-indicators checkpoint::tests
cargo test --locked -p apexes-strategy --test scoped_mean_reversion -- --test-threads=1
cargo test --locked -p apexes-strategy period_tests
```

Synthetic callback tests compare full intent fields with independent
instances of the unmodified legacy script. They cover asymmetric 599/600
warm-up, rejection streaks and reanchor, working-order/disable gates,
trade-count spacing, per-symbol cap, hot notional, and exact checkpoint
continuation with full/partial windows and pending rejection streaks.
Native tests cover period boundaries, before/after-eviction continuation
and restoration. Neither these tests nor checkpointing qualify live
execution, strategy profitability, account recovery or production risk
limits. Issue #251 remains open for independent qualification.
