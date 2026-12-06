# F04.05 — Independent funding mark-price reference receipts

## Goal

Retain a separate Binance USDⓈ-M mark-price kline response for every observed
funding settlement policy row. This qualifies local consistency between the
`fundingRate` endpoint's settlement mark and the venue's independent
`markPriceKlines` endpoint without treating either response as authenticated.

## Contract

- `ObservedFundingReferenceReceipt` preserves exact UTF-8 response bytes,
  SHA-256, byte count, symbol, UTC funding boundary, HTTPS endpoint/query,
  HTTP status and caller-recorded retrieval interval.
- Accept only HTTP 200 from
  `https://fapi.binance.com/fapi/v1/markPriceKlines` with exactly the
  `symbol`, `interval=1m`, `startTime`, `endTime` and `limit=2` query fields.
- Require two consecutive one-minute candles with exact open/close timestamps,
  positive low, and high no lower than low. The first candle's high/low range
  must contain the settlement price parsed from the funding-rate response.
- A source receipt with references must contain exactly one matching reference
  for every observed policy `(symbol, boundary)` row. Partial, duplicate,
  missing, reordered-window or out-of-range evidence is refused.
- Reference responses are retained inside `ObservedFundingSourceReceipt`, so
  durable `FundingSettlementEvidence` revalidates their byte digests, query,
  timestamps, coverage and mark-price range on decode.
- `qualify_observed_policy_with_references` and
  `CapturedObservations::qualify_funding_policy_with_references` require full
  reference coverage; policy-only and raw-funding-response qualification
  remain distinct weaker levels.

## Trust boundary / non-goals

The two endpoints are separate APIs from the same venue, not independent
providers. The endpoint, HTTP status and retrieval timestamps are caller
supplied. Digests establish local byte consistency only; they do not prove TLS
peer identity, server authorship, response completeness, pagination coverage,
or trusted acquisition time. A candle range is a consistency check, not proof
that the funding endpoint's mark price is the true settlement price. This does
not enable repeatable startup claims, runtime state application, or live order
activity.

## Verification

Fixture tests reparse all three funding boundaries and their corresponding
mark-price kline responses, check exact response retention and durable
round-trip, and reject missing/duplicate references, altered bytes, changed
candle ranges, malformed second-candle windows, and policy/reference mismatch.
