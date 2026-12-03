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
