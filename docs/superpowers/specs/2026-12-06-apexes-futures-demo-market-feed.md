# Isolated USD-M Futures demo market feed (#825)

This additive provider is a first Rust market-data milestone, independent
of the manual demo order utility. It is not wired to the existing Spot
operator or engine. Normalized MarketEvent currently has only venue and
symbol, so do not combine Spot and perpetual feeds in one unqualified
gateway/cache. Keep existing live-launch restrictions.

The provider uses the dedicated demo WebSocket host documented in Binance
USD-M Futures General Info:
https://developers.binance.com/en/docs/products/derivatives-trading-usds-futures/general-info

Select raw aggregate-trade and one-second mark-price market streams and
raw public bookTicker streams, using the current public/market route split.
There is no mainnet or legacy-host fallback, credential, or caller URL
override. Actual demo routing still requires external qualification.

Admit only one to four distinct Binance USDT perpetual instruments and
open all their sockets concurrently under a 15-second connect bound.
Each instrument's three feeds have independent observation deadlines
(120s trade; 30s ticker and mark). Control frames do not extend them.
Limit messages/frames to 16 KiB. The pull-based stream has no detached
producer or unbounded channel queue. A detected invalid frame, timeout
or disconnect terminates the combined subscription, rather than silently
continuing on incomplete data or reconnecting across an unmarked gap.

Decode typed fields without float conversion. Reject foreign symbols,
non-UM product markers when present, invalid/duplicate required fields,
nonpositive prices/quantities, locked/crossed books, future/stale or
regressing timestamps and duplicate/regressing IDs. Preserve taker side
and label aggregate IDs as aggregate IDs. Do not infer missing trades,
exchange continuity, funding settlement or individual fill identity.
No synthetic bars or depth are produced in this milestone.

The provider is not a live readiness/authorization gate: initial
connection is not initial fresh observation coverage, and independent
feeds are not a globally ordered event log. Before enabling strategies,
add product-scoped gateway identity, verified instrument rules, startup
observation coverage, bar support, independent account recovery,
position/margin reconciliation and reduce-only execution.

Offline tests exercise subscription admission, exact routes and decimals,
typed market frames, freshness/duplicate/identity rejection, failure
propagation and controlled loopback WebSocket ping/idle behavior.
No exchange credentials or orders are used. External demo connectivity
and complete Rust workspace CI remain necessary before claiming working
end-to-end sessions.
