# F03.05 prospective funding-rate stream provenance

## Purpose

Historical Binance funding-rate REST responses expose the scheduled settlement
boundary but not the original publication timestamp. The USDⓈ-M public
`markPrice@1s` stream carries a prospective funding-rate observation with an
exchange event timestamp, rate, and next funding boundary. Retain that stream
fact for future independent historical comparison instead of inferring a
publication time from a later REST retrieval.

## Retained observation

- Parse `e=markPriceUpdate`, `E` (exchange event time), `s` (symbol), `r`
  (funding rate), and `T` (next funding time) from the exact raw stream message.
- Retain the raw message bytes as UTF-8 text, lowercase SHA-256 byte commitment,
  source identifier `binance-usdm-mark-price-1s`, and local receive time.
- A malformed optional funding section does not discard an otherwise valid
  mark-price update; it simply does not create funding evidence.
- Reject a non-causal funding boundary and oversized source payload. The
  boundary is not hard-coded to an eight-hour cadence because exchange
  intervals can vary by contract. Missing funding fields remain absent, never
  synthesized as a zero rate.
- Deduplicate repeated unchanged rate observations for a symbol/boundary while
  retaining each distinct rate change. Apply strict count and total-byte caps.
- Persist the optional observation in the ClickHouse mark-price row using
  nullable columns. The writer performs an additive idempotent migration; old
  rows decode with no funding observation.
- Carry retained rate observations into `FundingReport` and the bounded
  `FundingSettlementEvidence` checkpoint, filtered at the observation cursor.
  The raw payload is re-hashed and its symbol, event time, rate and next
  boundary are revalidated before capture.

## Evidence boundaries

The stream's `E` field is the exchange event timestamp, while `received_at` is
local receipt time; they are intentionally distinct. This provides prospective
publication/event-time provenance from the time the recorder is running. It
does not retroactively recover publication timestamps for historical REST
rows. The SHA-256 digest commits to retained local bytes but is not a Binance
signature, TLS certificate attestation, or proof of upstream completeness. It
does not change funding settlement accounting or authorize live execution.

## Verification

Unit tests cover stream parsing, raw-payload digest, exchange/local timestamp
separation, malformed/noncausal optional fields, report deduplication,
unified-loop capture, and checkpoint cursor filtering. Storage conversion
tests cover exact evidence round-trip, partial-row refusal, additive schema
columns and legacy rows without funding evidence.
