# F04.05 retained funding settlement evidence

## Purpose

Retain the funding movements that the historical event loop actually applied at
an observation checkpoint. Previously, `FundingReport` held those movements
for report reconciliation, while `CapturedObservations` retained balances,
positions, realized P&L, fees, and risk observations without the funding
settlement facts that explain part of the balance trajectory.

## Retained contract

- A capture may carry an optional `FundingSettlementEvidence` field. Missing
  remains distinct from an explicitly present empty settlement list, preserving
  compatibility with older captures.
- Evidence records the observed funding source ID and a lowercase SHA-256
  commitment to the exact serialized observed-policy bytes, when the report
  used an observed policy, plus the exact ordered `FundingSettlement` movements
  applied by the loop through the capture cursor.
- Fixed-rate simulation evidence has no external source ID and may retain Mark
  or EntryFallback valuation source labels. Observed-policy evidence carries
  its bounded source ID and requires ObservedSettlement price source labels.
- Only movements whose `observed_at` is no later than the capture cursor are
  included. Periodic and final capture paths use the same bounded conversion.
- Validation bounds the settlement count and field sizes; checks UTC eight-hour
  boundaries, causal observation times, source/price-source compatibility,
  nonzero position quantities, positive valuation prices, and canonical
  application ordering.
- Durable encoding/decoding validates the optional field. A separate
  `qualify_funding_settlements` operation requires byte-for-byte semantic
  equality with independently selected funding evidence before comparison.

## Evidence boundaries

This is retained application evidence, not a funding restore format. It does
not prove the source ID's authorship, venue authenticity, upstream response
completeness, or publication-time truth. A matching independently selected
record is still only as trustworthy as that independent selection. It does
not authorize a repeatable startup claim, alter live OMS/EMS state, or enable
live order activity. Older captures without this field remain readable but
cannot qualify funding settlement continuity.

## Verification

Tests cover canonical durable round-trip, independently selected exact-match
and mismatch behavior, post-cursor exclusion, invalid boundaries and values,
source/price-source mismatches, and legacy absence. The observed-funding replay
continues to exercise exact boundary settlement and deterministic accounting.

## Compatibility and failure semantics

- The capture schema remains additive: old JSON that omits `funding_settlements`
  decodes to `None`; new capture writers emit `Some` only when a funding report
  was supplied to the event loop.
- A report with funding disabled still has an empty settlement list when a
  capture is requested, distinguishing an inspected no-settlement state from
  an old capture whose funding coverage was never recorded.
- An over-capacity report or malformed settlement refuses checkpoint capture;
  the loop does not truncate the settlement list and silently claim continuity.
- A capture consumer must treat `None` as unavailable evidence, not as proof
  that no funding occurred. Exact-match qualification is deliberately opt-in
  and requires a separately selected evidence object.

## Independent observed-policy qualification

A consumer that has independently selected the observed funding policy may call
`CapturedObservations::qualify_funding_policy` with both that policy and an
independently selected settlement-evidence object. Qualification:

- Recomputes SHA-256 over the exact serialized policy and requires the retained
  source ID and digest to match.
- Validates policy source identity, bounded observation count, unique
  symbol/boundary keys, venue/symbol scope, UTC eight-hour boundaries,
  publication no later than settlement boundary, positive settlement price,
  and bounded funding rate.
- Requires each retained observed settlement to resolve to the selected
  policy observation for the same symbol and boundary, and requires its
  observation time not to precede publication.
- Recomputes notional and signed funding balance delta with checked Decimal
  arithmetic from the retained position quantity and the selected policy's
  price/rate. Price source, rate, and valuation price must agree exactly.
- Requires the independently selected settlement evidence to pass the same
  policy qualification and equal the capture's retained evidence.

This closes local consistency between the selected policy bytes and recorded
settlement arithmetic. It still does not authenticate the provider, prove
that the provider's response was complete, or prove the independent selection
was obtained through a trusted channel. Those require a separately qualified
source adapter/signature or venue reconciliation path.

## Raw-source response receipt

The backtest registry may additionally provide an `ObservedFundingSourceReceipt`
with the observed policy. Its Binance USDⓈ-M constructor accepts the exact UTF-8
`fundingRate` response bytes, the bounded HTTPS endpoint/query, HTTP status, and
caller-recorded retrieval window. It parses only the supported regular funding
records, checks the response symbol and query time range, normalizes the venue's
sub-second funding timestamp only within the existing one-second boundary
allowance, and preserves the original response bytes plus SHA-256 and byte count.

The receipt also commits to the parsed policy digest. Runner preflight reparses
the retained bytes and refuses a policy/receipt mismatch before replay. When
present, the raw response is carried through `FundingReport` into durable
`FundingSettlementEvidence`; capture decoding rechecks its byte count, digest,
endpoint, record count and policy commitment. Legacy policy-only configurations
remain usable but do not claim raw-response retention.

The HTTP status, endpoint and retrieval window are caller-supplied metadata;
this does not itself establish a TLS peer, trusted clock, signed response,
server authorship or upstream completeness. The historical Binance endpoint
still supplies no separate publication timestamp, so modeled availability
remains the settlement boundary. Independent mark-price candle comparison
continues as a separate reference check in the fixture qualification.
