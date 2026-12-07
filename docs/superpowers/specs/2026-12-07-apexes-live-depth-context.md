# F04.03 live synchronized depth context

## Purpose and boundary

Expose a bounded, read-only L2 observation to native and Drift strategy callbacks
without treating a ticker quote or a simulated book as exchange depth. The
observation is a decision-time snapshot, not an execution guarantee, order
admission signal, or promise that displayed liquidity will remain available.

`StrategyContext.depth_book` is independent from `StrategyContext.book`:

- `book` continues to expose simulated remaining depth or the current live
  best-bid/ask ticker, with its existing source and integrity labels.
- `depth_book` is populated only from the live Binance L2 adapter after a
  synchronized snapshot and accepted updates. Unsupported, stale, malformed,
  crossed, invalidated, or out-of-scope depth is `None`.

## Source and integrity labels

The live `OrderManagerExecutor` adapter is designed for the `barter-data` L2
stream. Barter aligns the initial snapshot and gap-checks its incremental stream
before publishing a fully materialized current book. These updates do not
preserve the original Binance `U/u/pu` range, so the context labels them:

- source: `binance_barter_synchronized_l2`
- integrity: `contiguous`

The independent raw capture path can preserve original Binance update ranges.
The accumulator also supports this stronger source when a caller supplies
those updates explicitly:

- source: `binance_native_range_l2`
- integrity: `verified_ranges`

For native ranges, `u` must match the update sequence, the next range must cover
the next expected update ID, and any `pu` must equal the previously accepted
sequence. Spot ranges without `pu` still require overlap/continuity. Sources
cannot be mixed within one book; a new source requires a new snapshot.

An initial snapshot is labeled `snapshot_only` until an update is accepted.
That label does not claim that a source range was independently verified.

## Validation and bounds

- Only Binance symbols with canonical uppercase alphanumeric names are
  accepted.
- A snapshot requires a sequence, both nonempty sides, strictly sorted
  best-to-worst positive levels, and a non-crossed best bid/ask.
- Barter updates replace both sides with the complete current book and require
  a strictly advancing sequence. They are not treated as raw price-level
  deltas, which prevents removed levels from lingering in the cache.
- Native-range updates apply price-level changes; zero quantity removes a
  level. Both sides may be individually empty, but an update with no changes
  on either side is refused.
- A sequence gap, missing required range, mismatched `pu`, source switch,
  malformed level, crossed result, reconnect invalidation, future timestamp,
  or stale event clears the book.
- Each side is bounded to 1,000 levels and the live adapter retains at most 32
  symbol books. The callback freshness limit is 1,000 ms.

## Runtime wiring boundary

`OrderExecutor::depth_book_observation` and the live `OrderManagerExecutor`
adapter now implement the read-only observation path, and the unified strategy
loop attaches it to `StrategyContext`. The existing `run_live_trading` entry
point has not yet switched to that unified loop; this change does not claim that
live production strategies are already receiving the new field. The backtest
executor leaves it unavailable unless a future replay source explicitly
implements the same contract.

## Drift API

When available, `ctx.depth_book` is an object containing `symbol`, `venue`,
`source`, `integrity`, `observed_at`, `decision_at`, `age_ms`, `max_age_ms`,
`sequence` (string, to preserve the full u64), `best_bid`, `best_ask`, `bids`,
and `asks`.

- `ctx.depth_book.estimate_walk_slippage_bps("buy", quantity)` walks asks.
- `ctx.depth_book.estimate_walk_slippage_bps("sell", quantity)` walks bids.
- `ctx.depth_book.estimate_walk_quote_notional("buy", quantity)` and the
  corresponding sell call return the quote notional of the hypothetical walk.

Both estimators return null when the requested quantity exceeds retained
levels, the observation is stale/invalid, arithmetic is unavailable, or the
result cannot be established. Invalid argument types or side names return
undefined. The estimate is VWAP versus the captured midpoint; it does not
include fees, funding, queue position, hidden liquidity, latency, or market
impact beyond the visible levels.

## Qualification

Strategy unit tests exercise snapshots, Barter materialized updates, native
range continuity, Spot and Futures sequence semantics, zero-quantity deletes,
source mismatch, invalidation, malformed/crossed books, freshness, scope,
level-bounded walking, and insufficient-liquidity refusal. Drift tests verify
that source/integrity labels, sequence strings, levels, and estimator functions
are exposed without converting unavailable values to zero.

No live order is submitted by this context. The production adapter is read-only;
full real-service health, account completeness, fee/funding authority, and
exchange execution acceptance remain separate F04.03 gates.
