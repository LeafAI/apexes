# 9.1 — Observed trade heatmap

The market dashboard's selected-symbol view now includes a collapsible
trade heatmap using the existing trade event stream. It retains at most
256 compact observations per configured Binance Spot symbol, evicting the
oldest receipt first. Invalid nonpositive prices or quantities and events
outside the selected universe are excluded from this projection. Trade IDs
and arbitrary payload fields are not retained.

Each column represents one received trade, not a fixed time interval. Rows
represent relative observed price within the retained window. Equal prices
occupy the same row; a constant price uses the middle row. Intensity reflects
native quantity relative to the largest observed quantity for this symbol.
Buy, sell and unavailable sides retain their reported distinction; the UI
never infers aggressor side from price movement. Hover exposes exact price,
quantity, side and exchange timestamp. Receipt order need not match exchange
time order. The displayed first/last timestamps are not coverage bounds.

The projection is descriptive, not an order book, authoritative market tape,
or proof of feed freshness. Disconnects retain observations with an explicit
warning; reconnects can span gaps, duplicates or reordered events. History
is local and ephemeral. No trading or execution behavior is changed. The
existing channel and other dashboard memory bounds are unchanged.

2026-12-03: 178 UI unit tests and one dashboard headless integration test
passed; strict Clippy for the UI library, market dashboard binary and
integration target passed. Tests exercise bounded history, per-symbol
isolation, invalid inputs, exact price/quantity encoding, missing sides and
headless rendering. Level-2 depth, live feed/reconnect qualification,
end-to-end backpressure and physical display review remain open.

## Level-2 observation panel

The market dashboard uses the new local `/ws/depth` endpoint. The existing
`/ws` retains its trade/tick payload contract. The depth endpoint emits an
ordered per-instrument invalidation before forwarding events on each new
connection; both endpoints close on broadcast lag or upstream termination.
The display retains at most 20 observed levels per side per configured
Binance Spot symbol. It rejects malformed ranges, invalid prices/quantities,
duplicate prices, oversized inputs (over 20,000 levels), and nonincreasing
known incremental sequences. Explicit invalidation clears displayed levels.
The panel separates snapshots from incremental observations, displays zero
incremental quantities as removals, and marks disconnected, stale (over five
seconds) and future-dated observations. It does not reconstruct a complete
book from incremental updates or claim original source-range continuity.
The current provider does not expose original source ranges for all updates.

2026-12-03: 180 UI unit tests, four loopback server/client integration
cases and one dashboard headless rendering case passed. The new roundtrip
covers ordered connection reset and snapshot/incremental forwarding;
projection tests cover invalidation, capacity, freshness and malformed
observations. Strict Clippy for the library, dashboard binary and both
integration targets passed. Live source continuity, complete reconstructed
book display, bounded transport queues and real display review remain open.
