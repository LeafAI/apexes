# F04.05 — Registered account-equity observation coverage

## Contract

Feed the existing ledger equity observation to registered
market-condition monitors once per admitted market event. In immediate
execution, sample at the existing post-matching/de-risking observation
point. In event-time replay, sample after boundary funding and before
matching, as for the existing loop-local monitor. Market-event dispatch
precedes the sample; both precede strategy evaluation. When both
registered and local monitors exist, use the same computed equity.

Add a default no-op equity callback to the registered event-monitor
trait for custom source compatibility. The built-in event adapter
updates its actual shared monitor. Reuse one identity-deduplicated
dispatch routine for both event and equity callbacks. Distinct handles
are independent even with identical configurations. Aggregate and log
violations; existing registered pre-trade checks can see the resulting
state. No new execution, liquidation or de-risking authority follows
from dispatch. Existing loop-local de-risking policy is unchanged.

## Verification

The shared-handle component test checks one price and equity sample
per distinct actual monitor and one account-wide violation per monitor.
The replay integration test asserts market/equity/strategy ordering
and actual flat ledger equity in immediate and event-time modes.
The two-store PostgreSQL successor test verifies independently seeded
historical equity windows advance with actual ledger equity, including
a retained account-wide reduction fraction, exact cross-boundary
equality, and pristine reset refusal. Both original claims remain.

## Limits

This is local ledger equity, not independent exchange account equity
or proof of continuous risk monitoring. Preserve the pre-existing zero
fallback when the ledger equity calculation is unavailable; do not
qualify that fallback as authoritative valuation. No new provenance,
production restore API or repeatable startup authority is provided.
Event-time ordering is tested on a flat no-fill fixture; distinct
execution-induced equity values and supplemental fill sampling are
not independently qualified here.

## Verification results

Rust 1.99.0, locked dependencies: 243 OMS/EMS/live tests, 895
core/risk/research/engine tests and 27 Binance wiremock REST tests
passed (1,165 total, zero failures, four external ignored). Strict
workspace Clippy, formatting and diff checks passed; disposable
PostgreSQL stopped and removed. Full workspace build/test, independent
review, remote CI and real-service qualification remain outstanding.

## Next

Qualify actual retained account-equity observation inputs and their
availability/order relative to fills, funding and market events, rather
than inferring risk history from final snapshots. Preserve explicit
valuation limitations and existing recovery authority boundaries.
