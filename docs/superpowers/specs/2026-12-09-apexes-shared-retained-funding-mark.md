# Shared exact retained funding mark validation

Historical attribution previously used a generic JSON value and permissive
decimal parsing, while the prospective strategy view rejected duplicate
required fields and precision loss. A recomputed digest could therefore
retain malformed archive data that did not qualify at the strategy boundary.

Move the map-only typed parser and exact decimal grammar to core, shared
by both paths. Match all retained identity fields: combined stream, event
type, symbol, event/boundary timestamps, mark and signed indicative rate.
Reject positional objects, duplicate required fields even if equal,
numeric rather than string amounts, unrepresentable decimals, invalid
symbol/time/rate/price and oversized payloads. Unknown extension fields
are allowed. Both callers independently verify byte digests; the shared
decoder does not authenticate authorship.

Historical attribution also rejects a receipt preceding event time. It
does not adopt the live five-second decision fence: delayed archived
receipts remain retainable and do not represent available live forecasts.
Validation happens before report deduplication. Existing serialized
receipt fields and digest algorithm remain unchanged. Previously accepted
malformed retained evidence may now fail validation.

No historical final settlement source, payment arithmetic, live cache,
matching, settlement or admission changes. Real venue qualification is
outstanding. Tests cover exact signed amounts, every relevant duplicate
field, semantic relabeling with fresh digest, payload bounds and archive
round-trip/deduplication.
