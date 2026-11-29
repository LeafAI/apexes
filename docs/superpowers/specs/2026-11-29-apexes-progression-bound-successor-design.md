# F04.05 — Progression-bound successor qualification

## Contract

Require two independently selected receipt-bound historical runs and
their exact risk-progression witnesses. Each progression must embed the
same selected transition witness. Check distinct independently supplied
progression digests, rerun full unified risk progression using fresh
isolated strategy candidates, and compare the exact result with the
retained witness.

Then run the unchanged dual-risk-handoff successor qualification using
the prior closing and successor opening handoffs from those very same
progression selections. It requalifies both transition witnesses and
checks checkpoint linkage, configuration, chronology, wallet and
inventory continuity, execution disjointness, and exact risk state.
Two individually valid progressions do not imply valid succession.

Issue a new bounded canonical receipt with its own checksum domain,
the complete dual-handoff successor receipt and both exact progression
digests. Retain using create-new semantics; reopen with an independently
selected digest and compare only against a freshly qualified result.
Do not alter prior receipt formats or grant startup authority.

## Verification

The two-store PostgreSQL fixture covers independently qualified
nonpristine market, limit, circuit and margin state. It checks exact
successor receipt persistence and fresh requalification, rejects wrong
digests, swapped or duplicate witnesses and changed bindings, and
requires exact RiskState refusal for independently valid runs with a
reset between them. Both original claims and coherent boundaries
remain unchanged.

## Limits

The fixture is flat Spot with test-seeded opening risk; actual
preceding execution, nonzero external fees, leveraged recovery,
authoritative funding/valuation provenance and complete upstream
market history are not established. The checksum is not a signature.
Each run consumes two separate pairs of private strategy candidates
rather than requiring Clone or sharing restored state. No live restore
or repeatable startup authority is provided.

## Verification results

Rust 1.99.0, locked dependencies: 244 OMS/EMS/live tests, 900
core/risk/research/engine tests and 27 Binance wiremock REST tests
passed (1,171 total, zero failures, four external ignored). Strict
workspace Clippy, formatting and diff checks passed; disposable
PostgreSQL stopped and removed. An initial debug test stack overflow
was fixed by boxing nested qualification futures without changing
thread stack limits. Full workspace build/test, independent review,
remote CI and real-service qualification remain outstanding.

## Next

Exercise the combined progression witness on actual nonzero direct
Spot execution with independently selected opening/closing wallet
collection and risk handoffs. Qualify the real acceptance, fill,
equity and tick callbacks together; retain the existing one-time
claim and unsupported-scope restrictions.
