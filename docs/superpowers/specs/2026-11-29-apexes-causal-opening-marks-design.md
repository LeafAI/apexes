# F04.05 — Causal opening wallet marks

## Contract

For independent read-only equity replay, a nonzero opening
nonquote tracked balance must have an actual MarkPrice event
in the first completed observation. The selected observation
receipt already binds its exact scope, order, clock and event
bytes; do not derive a mark from the captured equity sample,
reporting price, trade print or later observation. Require the
instrument/venue and base asset to match, a positive bounded
price, source timestamp no later than the first consumer
availability timestamp, and source age at most five minutes
(the existing closing fee mark age bound). Zero balances and
the single quote of record require no mark. If more than one
nonquote opening asset needs a mark, the current one-event-per-
sample cold-start envelope refuses rather than infer missing
marks.

Retain exact reconstruction of all first equity inputs, total
and dispatched value from the independently supplied allocation
and actual causal mark map. Do not apply a mark to live recovery
state, grant execution authority or relax the flat successor
inventory gate. SourceAvailability receipts use source time;
ConsumerUtc receipts additionally allow delayed availability
and must respect the age bound. This is a selected-history
freshness check, not authentication of exchange data or its
wall-clock acquisition.

## Managed qualification

Reuse the native-fee partial liquidation history from PR #178.
The independently supplied next allocation is 0.498498 BTC
and 99955 USDT. The no-order comparison has no strategy-owned
positions. Its first event is a 110 USDT BTC mark, followed by
a trade at 110, with actual no-order callbacks and independent
observation receipt. Explicitly seed the separate reporting
price map for chart valuation; this does not seed risk marks.
Both equity samples contain the exact BTC balance and mark,
unmarked quote balance, zero applied fills and dispatched
equity of 100009.83478 USDT.

Both receipt-bound transitions and risk progressions qualify
independently. The progression-bound successor inspection
refuses with Inventory specifically, and no successor receipt
is written. Both preserved boundaries and one-time claims
remain unchanged. Retain the original trade-only comparison
as a missing-mark negative test: its transition qualifies,
but independent risk progression refuses EquityMismatch.

The independent replay unit test verifies a fully rehashed
ConsumerUtc history with 300 seconds of delay qualifies while
301 seconds refuses, despite internally consistent captured
equity arithmetic. Existing future-mark substitution, changed
opening balance, omitted mark and absent equity tests refuse.

## Verification and limits

All 266 OMS/EMS/live-trading tests passed with disposable
PostgreSQL, zero failures or ignored; strict workspace Clippy,
formatting and diff checks passed with Rust 1.99.0 locked.
Managed execution and risk callbacks are actual; exchange
evidence is mocked. Opening freshness is scoped to the first
sample; later mark expiry/source regression is not yet
independently qualified. Full workspace build/test, remote CI,
independent review and real-service qualification remain
outstanding. No runtime restoration or admission changes.

## Next

Independently qualify bounded per-sample mark freshness,
including later expiry, source-time regression, missing marks
and fresh replacement. Retain exact valuation, receipt binding
and all existing startup and flat-only successor gates.
