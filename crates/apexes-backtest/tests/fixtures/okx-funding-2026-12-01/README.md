# OKX BTC-USDT-SWAP historical funding provenance fixture

This fixture retains exact response bytes from OKX public REST endpoints, retrieved on 2026-12-08. `selection.json` pins each request URL, retrieval window, byte count and SHA-256 digest.

- Funding history: `/api/v5/public/funding-rate-history`, `BTC-USDT-SWAP`, three settlements on 2026-12-01 UTC.
- Independent mark-price observations: `/api/v5/market/history-mark-price-candles`, one-minute candles opening at each selected funding boundary.

The historical funding response exposes `fundingTime`, `fundingRate` and `realizedRate`, but no separate timestamp for when the final rate first became available. The verifier therefore records settlement timestamps and never claims pre-boundary availability. The one-minute mark-price candle is an independent boundary-price reference, not a claim that its open is the exact settlement mark used by the venue.

The verifier independently recomputes signed funding cash for long and short fixed-notional positions and a fixed-unit reference benchmark using the selected mark-candle opens. This is a cross-venue accounting cross-check, not an executable-fill, fee, leverage-rebalancing, liquidation or publication-time qualification.
