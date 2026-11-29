# F04.05 — Two executed flat boundaries

## Contract

Exercise two independently preserved managed Spot round trips. Each
starts flat and executes a one-unit buy at 100 and sell at 110,
with zero fees, actual order, fill and terminal callbacks, and four
causal equity samples. The initial allocation is 100000 USDT and
zero BTC; the first run closes at 100010 USDT and the second opens
with that exact independently collected allocation and closes at
100020 USDT. Each realizes 10 USDT within its own ledger.

Use separate PostgreSQL schemas and copy only the exact selected
strategy checkpoint to the successor store. Independently reconstruct
the successor opening registered checker through the known first-run
acceptance, market and equity inputs. Configure a daily count capacity
of four for both runs. Require the first closing and successor opening
registered states to match exactly, cumulative daily count and volume
of two at opening and four at closing (same UTC day), changing market
history with final equity 100020, and unchanged untripped circuit and
margin state. Require both runs to independently qualify their wallet,
transition and progression witnesses and actual risk handoffs.

For the matching pair, assert distinct client order IDs, exchange
order IDs and exchange trade IDs across the two stores. Persist and
reopen the progression-bound successor receipt and compare it with
fresh qualification; reject overwrite and wrong digest.

For each negative pair, use a separately executed successor with
the same risk and wallet continuity but either repeated exchange
trade IDs or a repeated exchange order ID. Program the identities
in mock exchange execution before evidence collection. Both runs
must independently qualify before the link refuses with
ExecutionOverlap. Assert the exact intersections and distinct client
order IDs, and verify both coherent boundaries and the original
one-time claim count for every pair.

## Scope

Real PostgreSQL and managed local callback execution; independently
programmed mocked exchange transport, fills and wallet evidence.
Same-day zero-fee Spot case only; no leveraged margin activity, external
funding or authoritative exchange evidence. Separate loop-local market
monitor restoration and production risk/ledger application are not
qualified. No changes to production startup claims, admission or
recovery authority.

## Verification

Rust 1.99.0 locked: all 249 OMS/EMS/live-trading tests passed against
disposable PostgreSQL with zero failures or ignored. Strict workspace
Clippy, formatting and diff checks passed. Full workspace build/test,
remote CI, independent review and real-service qualification remain
outstanding.

## Next

Qualify fee-bearing flat Spot succession with independently retained
nonzero quote-asset commission, net allocation and causal equity/P&L
progression. Keep external fee-token and funding provenance limitations
explicit; do not weaken the existing recovery gates.
