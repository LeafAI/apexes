# F04.05 — Managed continued periodic execution qualification

## Contract under test

Preserve the detached periodic capture and terminal-only publication
introduced in PR #214. This slice changes tests and design/roadmap
documentation only. No change to live trading, the startup claim,
checkpoint authority, or checkpoint publication.

Run a restored managed direct Spot strategy through a buy of one BTC at
100 USDT, a subsequent mark, a sell of one BTC at 110 USDT, and a
final mark. The exchange and market feeds are independently scripted
mocks, PostgreSQL and the unified loop are real. The driver waits for
the actual strategy terminal callback before sending the next mark.
Start with 100000 USDT and zero BTC; after the buy the ledger has
99900 USDT and one BTC, after the sell 100010 USDT and flat inventory.
The configured registered risk checker and separate local market
monitor both retain their actual callbacks.

Attempt every completed observation. Require refusal while each
new order is working or its callbacks are incomplete, successful
detached candidates at the two subsequent marks, exact original
predecessor, distinct order IDs, stable run scope, increasing intent,
fill and terminal watermarks, correct order/fill counts and independent
strategy envelope values. Check the head and one-time claim remain
unchanged and zero boundaries exist when each order is accepted.
Decode both candidate captures; compare exact retained events,
fill prefixes, equity samples, order acceptances, risk fills and
margin ticks for the earlier prefix, and the expected ledger balances,
positions and realized P&L. Compare the final candidate against
the single terminal boundary, including all retained risk/ledger
histories and exact journal and strategy envelope evidence.

The separate manager interruption test independently checks
working-order refusal and unpolled/unacknowledged callback refusal,
then a completed prefix. Hold the actual startup claim row lock
in another transaction: the NOWAIT inspection must refuse without
faulting the gate. Release it and reproduce the exact same candidate
before terminal publication.

Run the two-fill fixture again with a deferred test-only constraint
trigger that refuses terminal commit. Both detached candidates
remain inspectable, but the original head and sole claim survive,
there are no committed boundaries, and the existing terminal failure
health gate engages. Neither candidate is a recovery fallback.

## Historical journal evidence limit

Independently compute the existing v1 journal hash from the tiny
fixture's canonical complete PostgreSQL JSONB order and fill rows
at each completed execution, with domain, row counts, UUID ordering
and row hashes. Compare with both candidate journal digests. Once
the second execution has completed, select the first intent's
rows and reproduce the first digest in this fixture: previously
terminal rows have not changed. In a test-only transaction change
the earlier order's updated_at, recompute the earlier and later
digests and require both to differ; roll the transaction back
before verifying the committed terminal boundary. No journal rows
are changed persistently.

This establishes fixture-specific equality, not a general
append-only journal contract. The full digest incorporates row
counts and every row field in UUID order, not just the execution
sequence. A larger digest alone proves neither containment nor
preservation of old rows. Later changes to terminal rows are
conservatively invalidating; selecting by intent ordinal does not
recover historical versions. Do not infer a historical witness
from current rows if their commitments differ.

## Next

Design bounded historical row commitments captured during the
locked periodic inspection, with independent digest selection,
exact original claim/head, owner/run scope and cursor, intent/
fill/terminal watermarks, and capture/envelope hashes. Compare
the earlier commitment identities and hashes against a freshly
qualified later candidate, rejecting old row substitutions,
mutations, missing identities, unsupported order evolution or
incomplete callbacks. Keep this read-only; design atomic
multi-boundary acknowledgement only after prefix qualification
is proven. Keep actual runtime restoration, repeatable startup,
and real-source acquisition blocked on their existing gates.

## Verification

Focused managed continued-execution and callback/lease refusal
tests passed on Rust 1.99.0 with disposable PostgreSQL. Full risk/OMS/EMS/live-trading regression suite: 364 passed, zero
failures or ignored. Strict workspace Clippy, formatting and diff
checks passed. Focused tests rerun after an equivalent test-only
arithmetic expression was corrected for Clippy. The previous PR
qualified 631 backtest/strategy tests (two ClickHouse-dependent
tests ignored); not rerun for this test-only slice. No real-exchange or live source
qualification; full workspace build/test, hosted CI and
independent review remain outstanding.
