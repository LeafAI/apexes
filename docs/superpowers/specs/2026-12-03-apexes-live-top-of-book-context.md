# F04.03 — Live top-of-book strategy context

## Scope

Expose the current live market-data `Tick` quote to Rust and Drift strategies
through the existing `StrategyContext::book` field. Keep the source and
integrity distinctions explicit so a best-bid/ask quote is never described as
synchronized full depth.

## Contract

- The live order executor accepts only a `MarketEvent::Tick` for this context.
  It does not turn mark prices, depth deltas, or unbuilt depth snapshots into a
  book observation.
- `observed_at` is the Tick's original source timestamp; `decision_at` is the
  loop's logical callback time. Future observations and quotes older than the
  fixed one-second context bound are unavailable.
- Bid and ask prices and displayed quantities must be positive, and bid must be
  strictly below ask. Stale, future, crossed, locked, zero-price, and empty-side
  quotes are unavailable rather than repaired or defaulted.
- `BookSource::LiveTopOfBookTicker` and `BookIntegrity::TopOfBookQuote` are
  separate from simulated remaining depth, contiguous depth, and verified
  native-range depth. No exchange sequence number or deeper levels are inferred.
- Existing top-of-book spread/slippage estimators may use the displayed level
  only and refuse a requested quantity larger than that level. They are
  hypothetical estimates, not executable quotes, multi-level fills, fees, or
  funding estimates.
- Drift DSL receives the same explicit `source`, `integrity`, sequence and
  freshness metadata as native Rust strategies.

## Verification

The live adapter tests cover a valid quote and estimator, the one-second
freshness boundary, future timestamps, crossed/locked/empty/zero quotes, and
refusal to treat mark-price or incremental-depth events as a complete book.
The Drift conversion test asserts that live source and top-of-book-only
integrity survive into script context. Backtest tests assert their source
remains `SimulatedRemainingDepth`.

## Remaining F04.03 gaps

This does not qualify synchronized live depth, live commission/fee evidence,
margin-aware live capital, live service health, slippage/funding estimates, or
historical exchange-rule provenance. Those remain explicit unavailable
capabilities until independently sourced and validated.
