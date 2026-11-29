# F04.05 — Explicit atomic batch publication and outcome inspection

## Scope and selection

PR #221 reserved and qualified the actual bounded acknowledgement tables,
with rollback-only staging and test-only committed rows. This slice adds
an explicit library-only terminal publication mode. Ordinary single-boundary
publication and the rollback diagnostic remain unchanged. No CLI or
default live engine wiring, intermediate head selection, second startup
claim or restored runtime state is enabled.

Choose atomic mode by constructing FinalStopStaging::new_atomic_publication
with an existing private receipt directory and a caller-controlled,
independent selection digest destination, then using the existing explicit
managed final-stop runner. Require a fresh output, explicit delivered stop,
quiesced supplemental work and complete actual final capture with a
distinct earlier successful periodic candidate. Retain the exact canonical
framed receipts using the existing create-new persistence and 32 MiB
aggregate bound. Qualify the ordered observation, ledger, risk and
callback extension and the exact final manager execution prefix.

Before attempting database publication, derive an expected terminal
CoherentCheckpointReceipt from the independently selected proposal,
not from a database result. Persist canonical versioned batch-intent.json
containing the batch digest, expected terminal receipt and ordered member
candidate digests. Write the SHA-256 of these exact intent bytes to the
separately supplied create-new selection destination; fsync both files
and containing directories. Reopen the intent using the selected digest.
No existing receipt or selection file is overwritten. A file failure
can leave evidence files without an attempted database write. Keep these
files and independently retain the digest outside the database and receipt
authority; a caller-controlled local selection file is not authenticated
upstream evidence or a guarantee against common storage loss.

## Atomic transaction

The final-stop hook receives the exact encoded final capture and can
return an acknowledged alternate publication, or an error. In atomic
mode every refusal, including one before database writes, aborts the
stop and never falls through to the ordinary single-boundary writer.
In rollback mode the existing diagnostic outcome remains separate from
ordinary publication. There is no second capture invocation.

The manager checks the existing conservative quiescence and callback
preflight and consumes its process-local claim before awaiting the write.
An attempt guard faults the health gate on a failed or cancelled attempt;
the durable original claim remains intact. The shared locked staging
function independently reconstructs receipt framing and manifest,
verifies the original owner/claim/head and exact locked final journal,
requires absent boundary and batch, stages bounded persistent batch and
member rows plus the actual terminal head and boundary, forces deferred
checks, and verifies exact staged members, attachments, boundary and
unchanged claim. The diagnostic always rolls back. The atomic writer
alone commits the complete transaction. Return the exact expected
terminal receipt only after COMMIT succeeds; the final-stop runner
compares it with the independently selected receipt and stores the
ordinary acknowledged stop result without invoking another writer.

Classify pre-transaction validation/preflight failure as NotAttempted.
If staging fails and explicit rollback is acknowledged, return RolledBack.
If rollback or commit cannot be acknowledged, return Unknown rather than
guessing from a database error. Cancellation during the transaction also
consumes the process-local claim and faults the gate. Do not retry any
publication or infer that a failing COMMIT rolled back. A successful
diagnostic is still not an acknowledgement. An error after a committed
write may require independent inspection; no fallback is allowed.

## Outcome resolution after reopen

Reopen the independently selected intent with its separately retained
digest and the full ordered receipts with their selected candidate
digests. Call resolve_periodic_batch_commit with that independently
selected batch digest and expected terminal receipt on a fresh owner-bound
store. The live layer recomputes the complete proposal; OMS validates the
exact framed evidence again. Under the original claim/head, journal
and batch locks, there are only two positive outcomes:

- Acknowledged: exact independently selected terminal head/boundary,
  current journal and complete immutable batch header/member bytes.
- OriginalUnchanged: exact original claim/head, no terminal boundary
  and no batch or member rows, and current exact selected final journal.
  This is a read-only observation of unchanged checkpoint publication
  state, not a rollback of actual trades, not proof of a historical
  transaction outcome in the presence of privileged external mutation,
  and not permission to rerun or retry publication.

A mismatch, partial batch, missing member, lock contention or inaccessible
database is unresolved (error). Never treat failed acknowledgement
verification as proof of rollback. The resolution transaction always rolls
back and does not mutate a claim, repair a journal or select a fallback.
Repeated exact readback is idempotent; writes are one-shot, not retried.

## Qualification and limits

Extend the actual managed two-fill integration fixture to qualify atomic
publication of two independently selected members, with exact strategy,
ledger, observation and registered/local risk/callback bytes. Verify
the real durable terminal receipt and rows, original claim, prewrite
selection intent, exact readback after reopening, repeated resolution,
wrong selection refusal, and partial batch corruption refusal. Exercise
deferred constraint refusal with acknowledged rollback, actual backend
termination during the transaction with unknown result, and a prewrite
receipt collision. All failed atomic stops leave the original publication
state and engage the health gate; no ordinary single-boundary fallback.
Reopen the independently selected intent and resolve unchanged state
after both rollback and connection loss; deliberately inserted partial
rows refuse. Ordinary and rollback-only fixture scenarios remain covered.

The disconnect fault terminates the database backend before COMMIT is
sent, not after a server-committed transaction loses its response. The
successful commit/readback case demonstrates the acknowledged branch
after reopen; genuine lost-COMMIT-response fault injection remains an
independent qualification target. Cancellation guard behavior is not
a substitute for fault injection at every await. File I/O occurs
synchronously at stop; there is no end-to-end stop-latency guarantee.
Controlled databases must use trusted transactional triggers. The new
library mode is not enabled by the engine and is not qualified for
real exchange production deployment. External source authenticity,
ledger/risk state application and repeatable startup remain open.

## Next

Independently qualify the commit-response ambiguity and cancellation
boundary with a controlled PostgreSQL transport fault harness: suppress
a successful COMMIT response after server commit, drop before commit,
and cancel during the write or acknowledgement. Require the selected
intent to survive, no fallback or repeated write, exact reopened
resolution, original one-time claim preservation and a faulted gate
on unacknowledged attempts. Test conflicts, partial records, and
unavailable evidence as unresolved, then independently review the
publication/inspection lock order and runtime stop invariants before
considering any repeatable recovery authority.

Rust 1.99.0 locked: 366 risk/OMS/EMS/live-trading tests passed with
disposable PostgreSQL and 632 backtest/strategy tests passed; zero
failures, two ClickHouse-dependent tests ignored. Strict workspace
Clippy, formatting and diff checks passed. Full workspace build/test,
independent review, hosted CI and real exchange/source qualification
remain outstanding.
