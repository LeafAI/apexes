# F04.05 — Atomic multi-boundary acknowledgement qualification

## Proposed transaction (not enabled)

The only admissible starting state is the original bound owner, exact
one-time startup claim and original checkpoint head, with no committed
boundary. At explicit quiescent stop, select a bounded ordered chain
of independently retained periodic receipts and one separately selected
final candidate. The final candidate is an unacknowledged representation
of the actual quiescent terminal capture; qualification does not itself
prove that the caller has stopped the loop. Reject equal or regressing
cursors, substituted owner/head/run, non-extending journal row or
callback prefixes, and capacity overflow. Bind each exact strategy
envelope, capture, journal, complete framed attachment and selected candidate digest in a canonical
ordered manifest. A manifest digest identifies the entire batch, not a
startup permit. The final member alone is the proposed head.

For a future production writer, keep the existing exclusive inventory
lease, lock the original claim/head and journal in one transaction, verify
absence of a competing acknowledgement, reproduce the exact final
execution prefix from current-process acknowledged callbacks and locked
rows, and check the entire independently selected chain. Qualification
must be repeated inside that write transaction; a prior read-only result
must never authorize a later write. Insert immutable acknowledgement
rows keyed by owner/batch digest/member index, with exact receipt and
attachment bytes or durable content-addressed attachment references
verified before commit. No intermediate row is an eligible head. Atomically
install only the final head and terminal boundary, preserving the original
claim. No new startup claim, recovery replay or execution repair is allowed.

An exact retry may return the previously acknowledged result only after
verifying the complete stored manifest, every ordered member, attachments,
final head, boundary and original claim. A different batch, stale head,
missing member, mutated attachment or inconsistent state must refuse.
After ambiguous commit, independently inspect the complete acknowledged
state; never assume rollback, retry orders, or choose an earlier member
as fallback. A known or unknown terminal failure engages the existing
health gate. A read-only qualification refusal does not engage it.
Crash before commit leaves the original state; successful commit exposes
the entire batch and final head together. No partial acknowledged batch.

## This slice

Implement the bounded manifest and read-only fresh final-execution
qualification using existing durable receipts and manager inspection.
Maximum 16 periodic members plus one final member; aggregate framed
receipt bytes at most 32 MiB. Require a strict advancing cursor for
every member, exact original predecessor/owner/scope and independent
digest selection. The terminal member is the last selected candidate,
not a CoherentCheckpointReceipt. Fresh verification checks execution
provenance only; no live stop assertion or independent source provenance.

Exercise the proposed transaction in isolated test-only PostgreSQL
tables. No production schema migration, writer or head-selection change.
Test all-or-none insertion, original claim preservation, final-head
selection, exact retry, conflicting retry, deferred commit failure and
rollback/disconnect before commit. The isolated model does not establish
production lock ordering or atomic runtime recovery; these remain
prerequisites to a production transaction.


## Verification scope

The existing managed manager-level receipt test constructs a three-member
proposal (empty prefix, acknowledged executed prefix, later final
observation with unchanged completed execution). Its observation
attachments are independently constructed test inputs, not actual
final live-loop capture provenance. Verify separately selected
commitments, same original owner/claim/head and run scope, ordered
cursors, exact historical extension and fresh final-execution
qualification. Refuse empty/oversized member counts, duplicate or
reversed cursors and substituted selected digests. An alternate
valid chain with the same final head has a different manifest digest.

The test-only model verifies the full framed attachment hashes before
staging, rejects substituted/swapped bytes and mismatched original
owner/claim/head, and inserts ordered acknowledgement rows plus a
distinct final boundary and final head in one transaction. Separate
readers cannot see uncommitted members or head; a competing state lock
refuses NOWAIT. Explicit rollback, connection close before commit, and
a deferred constraint failure at commit leave all model rows unchanged.
Commit and discard the acknowledgement, then verify exact retry
against the complete stored manifest, attachments, final head, final
boundary and original claim. Refuse competing batch with the same
final head and damaged stored members, attachments, head, claim,
boundary or manifest. This is an isolated SQL transaction model, not a
new production schema, real ambiguous network-commit fault injection,
or proof of actual callback atomicity. Existing production terminal
failure still faults the manager; the detached chain remains readable
but fresh qualification refuses after the failure.

Rust 1.99.0 locked: all 365 risk/OMS/EMS/live-trading tests passed
with disposable PostgreSQL, zero failures or ignored. Strict workspace
Clippy, formatting and diff checks passed. The 632 backtest/strategy
tests previously qualified in PR #216 (two ClickHouse-dependent tests
ignored) were not rerun for this live-trading-only slice. Full workspace
build/test, independent review, hosted CI and real exchange/source
qualification remain outstanding.

## Next

Integrate a rollback-only staged acknowledgement qualification into
the actual owner-bound OMS checkpoint transaction. Reuse production
claim/head and journal locking and verify final current-process
execution, complete attachment/row/callback chain and the staged
terminal/head/member evidence together; always roll back. Exercise
lock contention and failure/corruption isolation against real
checkpoint tables. Prove final live-loop quiescence and production
lock ordering before exposing any commit path. Preserve the original
one-time claim and all existing runtime gates.
