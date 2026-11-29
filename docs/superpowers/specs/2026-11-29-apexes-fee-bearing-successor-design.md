# F04.05 — Quote-fee-bearing flat successor

## Contract

Reuse the independently preserved two-execution Spot fixture with
one-unit buys at 100 and sells at 110, with independently programmed
exchange commissions of 0.10 and 0.11 USDT respectively. Require
actual order, fill and terminal callbacks, two quote-valued fee
decisions, no missing valuation or external fee, and closing fee
evidence of 0.21 USDT at execution and mark with zero revaluation.

Each run realizes 10 USDT gross and 9.79 USDT net; the actual ledger
closes flat. The first run opens at 100000 USDT and closes at
100009.79. Its four causal equity samples are 100000, 100009.90,
100009.90 and 100009.79. The successor opens at the exact net
allocation and closes at 100019.58, with equity samples 100009.79,
100019.69, 100019.69 and 100019.58. Verify the actual applied-fill
prefix and gross realized ledger separately from commission expense.

Use separate PostgreSQL stores, independently constructed prior
registered risk history, disjoint execution identities, exact
opening and closing risk handoffs, and independently qualified
progression witnesses. Require cumulative daily count and volume of
four, exact causal market/equity progression and unchanged untripped
circuit/margin state. Persist and independently requalify the
successor receipt without changing either coherent boundary.

Refuse gross fee-free successor allocation of 100010 USDT before
creating a startup claim, then qualify the exact net allocation.
Refuse independently supplied zero-valued closing fee totals with
FeeMismatch, preserving the original claim.

## Scope

Real PostgreSQL and managed local callback execution with mocked
exchange fills, commission and wallet evidence. Same-day Spot
quote-asset fees only; not base-asset or external fee-token recovery.
No authoritative exchange evidence, funding provenance, production
risk/ledger restoration or new startup authority. Separate loop-local
market monitor restoration remains outside scope.

## Verification

Rust 1.99.0 locked: all 250 OMS/EMS/live-trading tests passed against
disposable PostgreSQL, zero failed or ignored. Strict workspace
Clippy, formatting and diff checks passed. Full workspace build/test,
remote CI, independent review and real-service qualification remain
outstanding.

## Next

Qualify base-asset commission on a managed Spot buy, a net-inventory
sell, independently retained execution/closing fee valuations and
flat net successor allocation without weakening recovery gates.
