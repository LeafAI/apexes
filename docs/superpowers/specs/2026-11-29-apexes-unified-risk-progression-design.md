# F04.05 — Unified receipt-bound risk progression

## Contract

Qualify the independently selected opening and closing wallet collection
receipts and complete existing offline transition. Require both exact
risk handoff receipts for the same selected run. Require opening wallet
inspection before opening risk capture, closing risk capture and
retention before closing terminal collection, and nonregressing handoff
times. Reinspect the exact journal and acknowledged capture and match
both risk handoffs.

Require an actual registered checker and independent pristine
configuration. Qualify supported topology and private reconstruction.
Independently replay equity inputs, registered and separate market
monitor progression, accepted order identity and daily limit counters,
risk fill projections and circuit state, and margin tick projections
and margin state. All progression checks consume the same verified
journal and capture. Stateless built-in slots are qualified by exact
configuration. Missing causal evidence or unsupported slots refuse;
absence of a registered checker is outside this narrow qualification.

Issue a distinct bounded canonical risk progression witness containing
the complete receipt-bound transition witness and exact opening and
closing risk handoff digests and timestamps. Preserve existing receipt
formats and APIs. Create-new retention, independently selected digest
on read and exact comparison with a fresh qualification are required.
The checksum is not a signature or proof of external provenance.

## Verification

The two-store PostgreSQL fixture independently qualifies two runs with
test-seeded nonpristine limits, shared circuit and margin trips and
actual market/equity progression. It verifies the retained margin trip,
persistence, reopen and requalification, rejects cross-run handoffs,
wrong digests and witness interchange, and refuses absent registered
coverage. Existing direct-fill fixtures qualify the individual nonzero
acceptance, fill and margin callback paths. The combined two-run
fixture is flat and has no new order or fill.

## Limits

The combined qualification is read-only and restricted to the existing
direct Spot historical scope. It is not independent proof of source
completeness, nonzero external fees, leveraged margin, funding
provenance, actual preceding execution or live restoration.
It returns no executable checker, does not change startup claims,
and never grants repeatable startup authority.

## Verification results

Rust 1.99.0, locked dependencies: 244 OMS/EMS/live tests, 900
core/risk/research/engine tests and 27 Binance wiremock REST tests
passed (1,171 total, zero failures, four external ignored). Strict
workspace Clippy, formatting and diff checks passed; disposable
PostgreSQL stopped and removed. Full workspace build/test, independent
review, remote CI and real-service qualification remain outstanding.

## Next

Bind exact independently retained risk-progression witnesses for both
runs into the existing dual-risk-handoff successor qualification,
requiring exact requalification and no gaps or reset across boundaries.
Preserve the one-time startup claim and current scope restrictions.
