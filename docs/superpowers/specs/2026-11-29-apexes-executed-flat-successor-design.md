# F04.05 — Executed flat-boundary progression successor

## Contract

Reuse the callback-driven two-fill managed Spot round trip, with a
registered daily limit checker and no separate loop-local market
monitor. Require two accepted orders, two applied fills, four causal
equity observations, realized P&L of 10 USDT and a flat closing ledger
with 100010 USDT and zero BTC. Preserve the original PostgreSQL store,
strategy checkpoint, selected opening/closing wallet and actual risk
handoffs, and independently requalify its durable progression witness.

In a separate PostgreSQL schema, publish the exact selected predecessor
checkpoint, collect the successor's opening wallet and allocation before
startup, and run a managed no-order strategy from that checkpoint.
Independently seed the registered daily limit checker through the two
known historical acceptance callbacks; never copy the retained risk
snapshot into a runnable checker. Collect actual successor opening and
closing handoffs and the independent closing wallet. Qualify both
historical transition and progression witnesses and bind their exact
digests through the existing progression-bound successor API. Persist,
reopen and requalify the receipt; refuse overwrites and wrong digests.

An otherwise independently qualified successor with pristine risk
counters must fail with RiskState. A request to allocate 100009 USDT
against the independently observed 100010 USDT wallet must fail opening
collection with Allocation(Balance), before creating a startup claim.
For each completed run verify the unchanged coherent boundary and one
startup claim; for the rejected opening collection verify zero claims.

## Scope

Real PostgreSQL, managed local callbacks and risk handoffs; independently
programmed mock exchange terminal and wallet evidence, zero fees.
The positive successor has only registered daily limit state. The existing
full registered and loop-local monitor progression cases are unchanged.
No production restoration, new startup permission, authoritative
exchange evidence, funding, source completeness or live qualification is
established.

## Verification

Rust 1.99.0 locked: all 247 OMS/EMS/live-trading tests passed, including
PostgreSQL integration tests, zero failures or ignored. The first broad
run on a fresh database failed six unrelated integration tests because
public OMS tables had not been initialized; the CI-prescribed OMS-first
suite fixed the setup and passed twice. Strict workspace Clippy,
formatting and diff checks passed. Full workspace build/test, remote CI,
independent review and real-service qualification remain outstanding.

## Next

Extend executed-boundary successor coverage to independently constructed
registered circuit, market and margin state and negative state continuity
cases. The separately constructed loop-local market monitor cannot
currently be restored into a runnable successor; keep that limitation
explicit and do not relax startup claims or evidence gates.
