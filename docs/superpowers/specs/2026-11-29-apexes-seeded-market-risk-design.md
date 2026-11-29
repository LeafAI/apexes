# F04.05 — Seeded registered market-risk projection

## Contract

Freshly requalify the selected durable seeded execution receipt
against the exact independently qualified actual transition and
opening mark evidence. Independently inspect the selected opening
and closing risk receipts against the coherent capture. Require
complete registered built-in slot evidence, independent pristine
configuration, known shared alias topology and at least one
registered market event monitor. This narrow API refuses separate
loop-local market monitors, explicitly unqualified market or
margin monitors, unsupported/custom slots and legacy unknown
aliases. It does not qualify limit, circuit or margin progression.

Match every retained observation cursor and actual equity sample
against the freshly requalified execution history. Independently
replay actual market and equity callbacks using retained dispatched
equity values and compare the actual closing market slots. This
checks callback-state consistency, not actual causal mark valuation.
Replay the same ordered events with counterfactual seeded equity
values using a separate private reconstruction of the exact opening
state, preserving the shared adapter aliases and callback deduplication.
Reuse the existing bounded offline market arithmetic and configuration
qualification; never expose a runnable checker, adapter or handle.

Return only registered market-slot rows (pre-trade versus event
monitor role, original slot index, shared alias, market snapshot)
for the projected state and separate actual closing state. Bind
the selected execution, actual transition and opening/closing
risk digests and closing cursor in the read-only result. Other risk
slots are configuration-qualified only. No automatic order,
de-risking, mark consumption or restoration authority is introduced.

## Evidence

Extend the existing private market replay unit test with duplicate
event adapters sharing one handle, distinct monitor handles,
unchanged price windows and distinct seeded equity windows.
Unsupported slots, missing alias topology and zero equity refuse.
Existing actual market replay comparisons reuse the same private
projection and preserve their configuration checks.

Extend the PostgreSQL-backed multi-asset managed execution fixture
with the reopened seeded execution witness and independently selected
opening and closing risk receipts. Independently script two new
reference monitors from the original pristine configuration using
the five retained events and exact actual/seeded equity sequences.
Seeded values: 100300, 100300, 100309.9, 100309.9, 100309.79.
Actual dispatched: 100001, 100001, 100010.9, 100010.9, 100010.79.
Compare exact projected and actual market snapshots, including
price windows, distinct equity windows, role/index and shared alias.
Verify repeatability, selected digest binding, closing cursor and
wrong execution/opening-risk/closing-risk digest refusals. The
existing cold-risk progression refusal and unchanged claim/boundary
checks remain in force.

## Verification and limits

355 risk/OMS/EMS/live-trading tests with disposable PostgreSQL,
zero failures or ignored; strict workspace Clippy, formatting and
diff checks with Rust 1.99.0 locked. Managed exchange and market
evidence mocked; full workspace test/build, remote CI, independent
review and real-exchange qualification remain outstanding. This
projection does not authorize live risk restoration, actual
valuation claims, or hypothetical order/position changes.

## Next

Extend the receipt-bound market-risk projection to the independently
configured separate loop-local market monitor, preserving exact
retained events and counterfactual equity values, distinct actual
closing snapshot, explicit unsupported-slot refusal and all startup
and de-risking authority gates.
