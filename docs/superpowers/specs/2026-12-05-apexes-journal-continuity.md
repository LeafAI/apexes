# 8.3 — Open local journal continuity checks

Part of #240. The bounded Unix-local producer outbox and consumer inbox
retain an authoritative committed snapshot under an exclusive lock.
Previously an already-open handle could continue using its cached state
after a committed leaf was edited, removed or replaced. A later append
could overwrite the observed change, or an exact replay could acknowledge
a delivery without rechecking the retained committed prefix.

## Local admission

Capture the committed snapshot's device, inode, length and modification
and change timestamps from the existing stable bounded descriptor read.
Keep the stamp with the opened handle and refresh it only following a
successful durable commit. Verify that the named lock remains the same
private, singly linked regular file as the held lock description.
Verify the committed leaf's stamp and exact canonical bytes against
the in-memory snapshot. Timestamps alone are not sufficient: a same-size
write in the same filesystem clock tick can retain identical timestamps.

Read accessors refuse a detected mismatch instead of returning stale
sequence, pending payload or retained event data. Effectful operations
latch a failed continuity check and require explicit reopening. Consumer
append and exact replay admission both check the full committed prefix
before any acknowledgement is attempted. A rejected continuity check
cannot acknowledge a delivery or rewrite the changed committed file.

Producer first submission and explicit retry check continuity before
transport submission. A newly failed pre-submission check is reported
as BeforePublishUncertain with phase ContinuityCheck; a previously
latched handle retains PreviouslyPoisoned. A confirmed transport
receipt followed by a continuity failure during pending-state cleanup
is retained in ConfirmationPersistenceUncertain. A transport error
still reports PublishUnconfirmed; an observed concurrent local change
also latches the handle before any later retry. These outcomes do not
establish non-publication or authorize an automatic retry.

## Persistence

Before atomic rename, after writing and syncing the staging file,
recheck the previous committed snapshot and lock. A new journal checks
that no committed state appeared before its initial rename. After
rename and directory sync, reread the committed snapshot and require
exact expected bytes, then check lock and stamp again before accepting
the new state. Failure preserves the existing uncertain-persistence
semantics; uncommitted staging may remain for explicit recovery.
The v1 JSON layout, sequence semantics and lock names are unchanged.

## Limits and cost

The extra full-file reads and canonical serialization are synchronous
and bounded by the existing snapshot ceilings (two MiB for producer,
eight MiB for consumer). Read accessors now have work proportional to
the retained snapshot size; repeated prefix reads may be expensive.
No claim of increased throughput is made. The bounded implementation
is intended for the existing local qualification journal.

This is observed local continuity, not a hostile-writer security
boundary. Private trusted directories, stable filesystem behavior,
exclusive ownership and local fsync/rename semantics remain mandatory.
A concurrent writer can race between checks, including during network
awaits. The checks do not authenticate historical state across reopen,
prevent rollback after process exit, establish independent provenance,
or make broker/external effects exactly once. Reopening is not
authorization to resume; reconcile the selected durable state first.

## Verification

The local tests cover same-byte replacement, same-length edits, missing
or unsafe state, replaced lock, stamp refresh and exact replay,
no acknowledgment after refusal, first/retry transport refusal,
post-transport receipt preservation and no stale sequence overwrite.
The existing four broker-backed tests remain opt-in and are compiled
by the ordinary crate test target. No real multi-host qualification
is asserted.
