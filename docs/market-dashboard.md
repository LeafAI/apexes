# Real-time market dashboard: depth and trade observations

The `apexes-ui` dashboard is a read-only operator/research view over the existing
`MarketEventBus`. It does not create orders, create a trading-grade complete
exchange book, or make execution decisions. Its bounded read-only projection
merges a provider-qualified depth snapshot with only source-contiguous updates.

## Data path

- `main.rs` subscribes to the configured Binance Spot instruments and starts the
  local Axum WebSocket bridge.
- `/ws` forwards trades and ticks. `/ws/depth` forwards depth events and emits
  an ordered per-instrument invalidation before forwarding data on every new
  socket. A client that reconnects therefore cannot mistake pre-disconnect
  observations for a current book.
- The client deserializes events and reconnects with bounded exponential
  backoff (500 ms initial, 30 s maximum). A malformed frame is skipped; a
  closed upstream subscription closes the socket so the client retries.
- `DashboardApp::drain_updates` routes events into independent per-symbol
  depth and trade projections. A disconnect does not erase the last received
  trade tape; depth is visibly stale while disconnected and is reset by the
  next `/ws/depth` invalidation.

## Level-2 depth ladder

The depth panel displays up to 20 levels per side from a bounded local book,
best price first. A valid provider snapshot establishes the book; subsequent
updates are applied only when their source range bridges the prior sequence
(`U..u` includes the prior update ID plus one for Spot, or `pu` equals the
previous final ID when supplied). Zero-size delta rows remove a price from the
book and are separately called out as recent removals. Bid and ask quantities
use a shared linear scale based on the largest positive native quantity in the
current projection. Bars are not cumulative depth, quote notional, or
cross-asset comparable values. The UI reports snapshot/synchronized status,
sequence, book and update level counts, event timestamp, and stale/disconnected
state.

Depth input is bounded to 20,000 levels per event and 20,000 retained levels
per side. Malformed prices/quantities, duplicate prices within a side, invalid
source ranges, sequence regressions/gaps, backwards timestamps, crossed
snapshots, and crossed results after applying a delta clear the current
projection. An incremental event cannot establish a book on its own; after an
invalidation or reconnect, a new snapshot is required before freshness returns.
The display remains explicitly a bounded local projection of the provider's
depth-limited snapshot, not the complete exchange book. Zero-size snapshot
levels are refused; zero-size delta levels are removals.

## Tick-by-tick trade heatmap

The heatmap retains at most 256 observed trades per configured symbol in
receipt order. The horizontal axis is receipt order (older to newer), the
vertical axis bins observed prices into 16 relative rows, and intensity is
normalized against the largest retained native quantity. Buy/sell/unknown side
is distinguished without guessing an aggressor side when the feed omits it.
Hovering a cell exposes its timestamp, price, quantity, and side. The panel
labels the tape as observed receipts, not a complete exchange tape; missing
messages and exchange-side completeness cannot be inferred from this view.

## Stream freshness

The transport indicator and market-data freshness are separate signals. For
the selected symbol, the dashboard reports trade, ticker and depth receipt
freshness independently. Depth receipt freshness is qualified by bounded
stateful snapshot/delta validation: invalid prices or quantities, duplicate
side prices, invalid source ranges, non-advancing or discontinuous sequences,
oversized events, and crossed results do not refresh the depth-health indicator.
The UI projection and freshness indicator share the same admission result. Invalid events retain
receipt age and exchange timestamp as diagnostic context while the status
returns to waiting for a valid observation. Age is measured with a local monotonic clock when the
UI drains an event; exchange timestamps are retained for context but are not
used to decide whether the local stream is fresh. The default thresholds are
15 seconds for trades and 5 seconds for ticker and depth observations. These
are operator visibility thresholds, not exchange latency guarantees.

A transport reconnect invalidates the previous observation epoch and resets
the remembered depth sequence boundary and local book. Retained trade/depth
values remain visible as historical context, but each stream stays in a
waiting state until a new valid event arrives. Depth specifically requires a
new synchronized snapshot before deltas can be admitted after reconnect. A depth invalidation specifically
requires a subsequent depth observation before the depth stream is fresh. This
prevents an open WebSocket or an old retained heatmap from being mistaken for
current market data.

## Running and checking

Run the dashboard from the workspace with `cargo run --locked -p apexes-ui`.
The default local bridge port is 9731; `--port` overrides `APEXES_UI_PORT`.
The application connects to the Binance public market-data feed using the
standard TLS transport on port 443 (`with_quiet_bars(true)`), which also
finalizes populated bars during quiet periods without changing the raw trade
stream. It displays connection/reconnect state in the window.

Focused automated checks:

```sh
cargo test --locked -p apexes-ui --lib
cargo test --locked -p apexes-ui --test server_client_roundtrip
cargo fmt --check
cargo clippy --locked -p apexes-ui --all-targets -- -D warnings
```

The integration tests use `MockMarketDataProvider` and a real local WebSocket
listener. They verify reset-before-depth-data ordering and transport of
snapshot/delta observations without depending on external services. They are
not evidence of current Binance availability, exchange feed completeness,
long-duration reconnect stability, or rendering on a physical display.

## Qualification boundary

Before feature 9.1 can be marked complete, retain a dated operator evidence
record from a real display session showing: successful initial public feed
connection; observed depth and trades for a configured symbol; disconnect and
reconnect with depth invalidation before fresh observations; stale-state
presentation during interruption; and a clean UI render after recovery. Record
OS/display details, build revision, feed/session window, reconnect outcome, and
any dropped/invalidated observations. Do not include API keys or private account
information. A unit test or mock-server screenshot must not be substituted for
this real-feed/display evidence.


## Qualification

The deterministic suite includes a local WebSocket restart drill: it starts the
client, confirms the initial depth invalidation, stops the server, observes the
client enter `Reconnecting`, restarts the server on the same address, confirms
a second invalidation, and verifies a new depth snapshot reaches the client.
The dashboard tests also verify per-symbol routing, stale-state semantics,
independent local receipt freshness for trade/ticker/depth streams, reconnect
epoch invalidation, invalid depth refusal, receipt-order preservation, bounded
projections and headless rendering in both light and dark themes.

An opt-in live-feed smoke test checks the real public Binance Spot provider
without credentials (trade, ticker, synchronized depth snapshot and depth
delta). Run it deliberately on a workstation with outbound network access:

```sh
cargo test --locked -p apexes-ui --test live_market_feed -- --ignored --nocapture
```

The live-feed smoke test passed on 2026-12-06: 19 trades, 91 ticker events,
one synchronized depth snapshot and one incremental depth event were received
in 0.89 seconds. The retained run record is `docs/evidence/market-dashboard-live-feed-2026-12-06.md`.
This is not a sustained availability SLA or a substitute for a manual review
of the rendered desktop window. The dashboard feature stays In Progress until
physical-display qualification and a fresh post-reconnect UI review are
retained. The 2026-12-08 external-display hot-plug record and post-change native
freshness-indicator screenshot are retained in
`docs/evidence/market-dashboard-display-reconnect-2026-12-08.md` and
`docs/evidence/market-dashboard-feed-freshness-review-2026-12-08.jpg`. The
review confirmed fresh trade/ticker/depth receipt ages and the 256-trade
heatmap; the Level-2 panel was collapsed in the captured frame. The hot-plug
record also identified the distinction between an open transport and stale
market events.

The 2026-12-08 expanded native Level-2 review is retained in
`docs/evidence/market-dashboard-display-reconnect-2026-12-08.md` and
`docs/evidence/market-dashboard-level2-live-review-2026-12-08.png`. It shows a
real BTCUSDT incremental depth observation, the explicit not-a-complete-book
boundary, bid/ask levels and removals while all three selected-symbol streams
are fresh. The companion native freshness/heatmap capture remains
`docs/evidence/market-dashboard-feed-freshness-review-2026-12-08.jpg`.


## Operator presentation defaults

The Level-2 observation and tick-by-tick heatmap panels are expanded by default
so the two primary feature-9.1 visualizations are visible on first launch.
Their versioned widget IDs intentionally avoid inheriting a collapsed state
that an older build may have persisted under the original label-derived IDs.
After first launch, operators can still collapse either panel; the new state
is retained across frames and restarts. This migration does not force panels
open after an operator explicitly collapses them. The Level-2 panel labels snapshot versus incremental observations
and retains the explicit boundary that an incremental update is not a complete
order book.


## Synchronized depth projection limits

The provider's public Spot capture synchronizes its REST snapshot with the
WebSocket update stream before publication. The UI independently applies the
same sequence bridge to a bounded `BTreeMap` projection, so a missing update,
sequence regression, malformed delta, or crossed resulting book clears the
projection instead of displaying stale levels as current. The UI retains at
most 20,000 price levels per side and renders the best 20 per side. This is a
read-only depth-limited snapshot plus validated changes; it is not an
exchange-complete book and must not be used as an execution quote source.
