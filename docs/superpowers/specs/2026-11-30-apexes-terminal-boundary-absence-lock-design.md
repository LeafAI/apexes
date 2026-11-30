# F04.05 — Atomic terminal-boundary absence lock

Review found that the unchanged-outcome branch reads the empty terminal
boundary predicate without locking the table against inserts. Row locks
cannot protect a missing singleton. Atomic staging similarly could publish
while a separate transaction held a boundary writer-compatible table lock.
The cooperative schema advisory lease does not exclude independent SQL writers.

Both atomic staging (including rollback diagnostics) and exact outcome
inspection now acquire a SHARE ROW EXCLUSIVE NOWAIT terminal-boundary
table lock after the claim and before selecting the bound head. The order
is claim, terminal boundary table, bound head, execution journal, batch
tables. The existing bounded timeout, one-time claim and exact selected
receipt rules remain. Ordinary terminal publication is unchanged. This
is protection during qualification, not a promise against later database
mutation or all possible external transaction schedules.

Regression: hold a ROW EXCLUSIVE lock independently on the terminal
boundary table while exercising actual managed atomic final-stop publication
and inspection of both unchanged and acknowledged states. Prior to the fix,
the publication regression failed because the attempt succeeded; after the
fix, refusal and exact reinspection after release qualify. All six atomic
integration tests pass locally, including transport and managed cancellation.
Strict all-target Clippy for OMS/live-trading, formatting and diff checks pass.
Hosted CI and independent review remain required; no new recovery authority.

## Opening admission predicate qualification

The explicit opening inspector and one-time startup claim previously
read empty execution/claim/batch predicates without excluding independent
writers. Both now use the same opening qualification: bounded transaction
lock and statement timeouts, startup-claim table and terminal-boundary
table writer exclusion, exact bound head, journal SHARE locks (including
existing EMS parent and child tables), batch locks, and absence checks.
The original claim is still inserted exactly once, synchronously. No
claim is made by opening inspection. Existing legacy startup and ordinary
publication are unchanged; no protection against concurrent arbitrary DDL
or post-transaction mutations is asserted.

The new regression independently holds each of seven table writer locks
and requires both read-only inspection and managed startup claim refusal,
no durable claim or head change, and successful reinspection after release.
Before the fix the orders-lock case incorrectly succeeded. The existing
managed publication contention fixture now introduces its writer lock only
after the second accepted order proves startup completed, so admission
refusal cannot masquerade as publication qualification. Four opening tests,
one zero-fill/semantic-claim regression and all six atomic integration tests
passed; strict OMS/live-trading all-target Clippy and format/diff checks pass.
Hosted CI and independent review remain required.
