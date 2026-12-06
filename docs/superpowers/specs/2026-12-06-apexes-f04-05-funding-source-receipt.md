# F04.05 — Retained raw funding-source receipts

## Goal

Retain enough bounded source material to independently reparse the exact Binance USDⓈ-M funding-rate response used to construct an observed funding policy. The receipt is an auditable derivation record, not a venue-authenticity proof.

## Contract

- Accept only a bounded UTF-8 JSON array with 1–4096 records and at most 4 MiB of raw response bytes.
- Accept only HTTP 200 responses from the Binance USDⓈ-M `/fapi/v1/fundingRate` HTTPS route. Require exactly the `symbol`, `startTime`, `endTime` and `limit` query parameters, with a symbol matching every parsed record and a query window covering each normalized settlement boundary.
- Reject unknown JSON fields, unsupported `rateType`, malformed symbols, duplicate/reordered `(fundingTime, symbol)` keys, invalid decimals, nonpositive mark prices, excessive rates, and timestamps outside the one-second UTC settlement-boundary tolerance.
- Preserve the exact raw response bytes as UTF-8, response byte count, record count, caller-provided retrieval interval, endpoint, response SHA-256 and canonical parsed-policy SHA-256.
- Reconstruct the policy from retained bytes and verify both digests, counts, route and source ID whenever the receipt is validated.
- Carry the optional receipt from the backtest registry through `FundingReport` into durable `FundingSettlementEvidence`; legacy evidence without a receipt remains readable and does not acquire source-authenticity status.
- The historical endpoint does not provide a separate publication timestamp. Parsed observations therefore use the settlement boundary as `published_at`, preventing a false claim of pre-boundary availability.

## Trust boundary / non-goals

The endpoint, retrieval timestamps and raw bytes are caller supplied. A SHA-256 digest proves only local byte consistency. This feature does not authenticate TLS peer identity, establish venue authorship, prove the provider returned a complete history, validate pagination completeness, or create a trusted acquisition service. It does not change startup authority, repeatable restart claims, or live order permissions.

## Verification

Tests cover fixture-based policy reconstruction, exact byte and digest retention, durable serialization, and rejection of changed policy, changed raw bytes, changed endpoint, mismatched record count, non-200 response, invalid retrieval interval, malformed JSON, untrusted routes, wrong symbols, invalid source IDs and empty responses.

## Independent mark-price reference extension

A source receipt can optionally carry one `ObservedFundingReferenceReceipt` per
policy observation. These are exact raw responses from the separate
`markPriceKlines` endpoint. When references are present, receipt validation
requires complete coverage and confirms each funding response mark price lies
within the first one-minute candle's low/high range; both consecutive candles'
open/close timestamps are checked. Consumers that require this stronger level
must call `validate_complete_references` or
`qualify_observed_policy_with_references`. Separate endpoints from the same
venue provide a consistency check, not independent-provider authentication.
