# F04.05 — Receipt-bound seeded first equity

## Contract

Expose an inspection-only seeded first-equity projection. First
independently requalify the actual receipt-bound transition
(including opening and closing collection, exact allocation,
scope, observation history, journal and strategy evidence).
Require the separately selected opening mark receipt and digest
and exact independently retained pre-start history. Use the
actual transition's opening collection, tracked allocation and
instrument configuration rather than allowing an independent
second selection for those fields.

Reconstruct the isolated opening mark projection and compare
the complete recomputed sealed receipt to the independently
selected receipt. The same reconstructed projection that
matched the sealed receipt is consumed by the first-sample
calculation; never initialize from unverified serialized rows.
Require the retained first completed observation to follow
opening collection completion and the predecessor ordinal.
Require zero applied fills in the first sample. Apply only that
first event in isolation. Validate mark source order, positive
bounded prices, exact balance rows and complete fresh marks
at the first observation. Preserve original source timestamps
for unchanged marks; a valid mark replacement changes only
its own source and price. No later observations participate
in this calculation.

Return the selected opening mark receipt digest and freshly
qualified actual transition digest, exact first cursor, sorted
asset/venue/symbol/price/source-time rows and counterfactual
equity inputs/total, alongside the separate actual retained
equity sample. No new durable first-sample witness is issued
by this task. Neither numerical equality nor a qualified
counterfactual is evidence that live consumed the marks.

## Managed evidence

Extend the existing managed multi-asset fixture: independently
selected 1 BNB, 4 BTC and 1000 USDT; pre-start BNB 300 and BTC
100, exact sealed equity 1700. The actual first BTC mark 110
produces isolated first equity 1740. The BNB source remains at
the predecessor, BTC source advances to the actual first
observation. The separate actual cold sample remains 1441 and
actual receipt-bound risk progression refuses EquityMismatch.

Verify both exact selected digests and first cursor, the exact
first mark rows, and equality to the independently reconstructed
preview. Wrong receipt digest, substituted valid receipt,
inconsistent receipt/history pairing, changed history, missing
and stale marks refuse. A separately selected alternate history
with BNB 301 and its own valid sealed receipt produces 1741,
a different selected digest, the same actual transition digest
and the same actual cold sample. Reopen the original receipt and
pre-start history and reproduce the original result after the
negative cases; verify the acknowledged boundary and one-time
claim remain unchanged.

## Verification and limits

269 OMS/EMS/live-trading tests with disposable PostgreSQL,
zero failures or ignored; strict workspace Clippy, formatting
and diff checks with Rust 1.99.0 locked. Existing managed
fixture extended, rather than duplicating the database test.
Exchange and market evidence are mocked. Full workspace build
and test, remote CI, independent review and real-exchange
qualification remain outstanding. No live mark seeding,
runnable restoration, new startup admission or actual risk
state application is implemented.

## Next

Extend the isolated seeded projection across the retained
no-order observation history, checking complete exact sample
inputs, bounded per-sample freshness and original source
provenance. Refuse unsupported fill prefixes. Preserve the
separate actual cold samples and every startup authority gate.
