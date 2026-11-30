# F04.05 — Legacy startup and plain checkpoint publication locking

Legacy bound startup and plain checkpoint CAS previously inspected absent
checkpoint records without excluding independent database writers. An empty
head has no row lock to protect its absence. Before correction, the new
plain publication test accepted an independently held claim-table writer
lock. This is an admission predicate protection change, not a new recovery
mode or a restriction on legacy execution history.

Both paths use the bounded claim-table and terminal-boundary locks, lock the
head table against writers, verify the bound owner/head and acquire batch
locks before accepting absence. Legacy startup still refuses existing claims
or heads; unbound legacy behavior is unchanged. Plain CAS retains its existing
predecessor validation, exact idempotent retry, synchronous commit and claim
semantics. The write helper consumes the already locked head without reading
it twice. No publication retry authority or repeatable recovery is added.

The PostgreSQL regressions independently hold each of five checkpoint table
writer locks. Managed legacy admission refuses before callbacks, faults the
health gate, leaves no claim or head, and succeeds in a fresh session after
release. Plain CAS refuses with both empty and populated heads, preserving
exact prior state. All five OMS checkpoint tests, the legacy contention test,
six atomic tests, four opening tests and the one-time restore regression
passed locally on Rust 1.99.0. Strict OMS/live-trading all-target Clippy,
formatting and diff checks passed. Hosted CI and independent review remain
required. Arbitrary concurrent DDL and changes after the transaction are not
covered; detached inspection and other competing schedules remain review items.

## Detached coherent inspection

Both the detached boundary verifier and full coherent recovery snapshot
inspector now acquire the terminal-boundary table lock before the bound head
and journal. The latter first verifies the original claim using FOR SHARE
NOWAIT. Both set bounded 250 ms lock and 5 s statement timeouts before reading
checkpoint evidence. Neither API qualifies the complete atomic batch or
confers startup authority. The periodic prefix inspector is a separate
remaining review target.

The actual completed-direct-callback fixture independently holds boundary
writer, head exclusive, orders writer and fills writer locks. Both APIs
must refuse within the database bound and successfully reinspect the exact
selected state after release. Recovery snapshot inspection also refuses a
locked startup claim. Before correction boundary verification accepted the
boundary writer lock; after correction the complete regression passes.
All six atomic integration regressions also pass, with strict OMS/live
all-target Clippy and formatting/diff checks. Hosted CI remains required.

## Detached periodic prefix qualification

The prefix inspector previously accepted unlocked empty boundary/batch
predicates and could wait on a head before setting the journal timeout.
It now sets the bounded lock and statement timeouts at transaction entry,
locks the original claim, obtains a shared terminal-boundary table lock,
selects the bound head, verifies the journal and obtains shared batch-table
locks before testing absence. Shared locks exclude writers while allowing
other compatible read-only table locks; the transaction always rolls back.

The existing fresh-execution regression independently holds boundary,
batch header, batch member writer locks and claim/head row locks; require
bounded refusal, exact prefix equality after release, and no health fault
for diagnostic refusal. The first boundary-lock case failed before the fix.
Managed publication contention tests now hold SHARE locks, compatible with
read-only capture but incompatible with the writer's SHARE ROW EXCLUSIVE
locks. This preserves the intended publication-stage refusal rather than
rejecting the earlier candidate. All six atomic tests, the fresh-execution
regression and ordinary terminal contention test passed after the change.
Strict OMS/live all-target Clippy, format and diff checks passed. Hosted CI
and independent review remain required; recovery authority is unchanged.

## Exact head load

The standalone exact-head loader could accept an empty head while an
independent writer held a compatible table lock, or wait indefinitely on
an owner/head lock. It now sets the bounded 250 ms lock and 5 s statement
timeouts, obtains a shared head-table lock before the existing owner and
head reads, and explicitly rolls back even on success. It remains an exact
head-only read, not a journal qualification or startup admission API.
The new regression covers empty and populated heads under independent head
writer/exclusive and owner-row locks. The first case reproduced the gap
before correction. All six OMS checkpoint tests and six atomic integration
tests passed, with strict OMS/live all-target Clippy and formatting/diff
checks. Hosted CI and independent review remain required.

## Atomic relation-lock ordering

The initial unlocked absence query in atomic staging acquired batch-table
ACCESS SHARE locks before the claim and head. Remove that redundant read;
retain the authoritative absence check under the ordered writer locks.
The synchronized claim/head cycle fixture independently queries pg_locks
while the actual operation waits on the head and asserts no batch relation
lock has been acquired. The writer failed this assertion before correction.
After correction all six atomic integration tests and the fresh periodic
execution regression passed, with strict all-target OMS/live Clippy and
format/diff checks. This is an observed ordering property for these paths,
not a global deadlock-freedom proof or recovery admission authorization.

## Shared execution-journal qualification

Opening admission and coherent journal witnesses now use the same helper
for the orders, fills, Spot parent allocation and optional EMS relation
locks and unsupported-history predicates. The opening path additionally
requires empty direct orders/fills; coherent witnesses retain their exact
journal checks. Each path preserves its unsupported-history error type.
The expanded PostgreSQL fixtures install empty EMS parent/child relations
using the production parent DDL and equivalent child DDL, without starting
an EMS scheduler. Both independent EMS writer-lock cases are refused by
opening inspection, managed startup claim and detached periodic prefix
qualification; release restores exact qualification. All six atomic tests,
opening contention, periodic extension and zero-fill startup regressions
passed locally; strict all-target OMS/live Clippy, formatting and diff
checks passed. No concurrent schema creation or new recovery authority is
qualified. Hosted CI and independent review remain required.

## Explicit transaction snapshot isolation

An inherited REPEATABLE READ snapshot established before a lock wait can
hide journal rows committed before the journal lock is obtained. All owner-
bound checkpoint transactions now explicitly begin at READ COMMITTED so
post-lock reads see committed evidence, retaining existing lock ordering,
rollback and synchronous publication semantics. The actual opening inspector
regression connects with a REPEATABLE READ default, waits on an independent
owner row lock (confirmed by pg_blocking_pids), and has that blocker commit
an EMS parent history row before releasing the owner. Before correction the
inspector returned success; after correction it refuses ExecutionHistory and
no claim is created. This is fixture evidence, not a global proof of every
snapshot schedule or new startup authority. Six atomic, five opening and six
OMS checkpoint tests passed locally; strict all-target OMS/live Clippy and
format/diff checks passed. Hosted CI and independent review remain required.

The owner-wait regression now covers four independent fixtures: detached
opening inspection and actual managed startup claim under each inherited
REPEATABLE READ and SERIALIZABLE default. Each requires an independently
observed wait and a committed parent row before the operation resumes;
all refuse with ExecutionHistory, preserve the exact original head and
zero claims, and fault the managed health gate for claim refusal. The
expanded targeted test and strict all-target OMS/live Clippy passed locally.
Post-execution snapshot schedules remain to be qualified separately.

## Post-execution snapshot qualification

The atomic writer regression runs under both inherited REPEATABLE READ
and SERIALIZABLE defaults. An independent transaction holds the head row,
observes the actual publication wait through pg_blocking_pids, commits a
change to the selected order journal and releases the head. The writer
must return RolledBack, engage health, consume its process-local claim,
and refuse another publication. A test-only exact inverse mutation then
restores the original journal, allowing independent exact unchanged
outcome inspection with the sole durable claim intact.

The existing real COMMIT transport fault cases now use REPEATABLE READ
for the pre-COMMIT disconnect and SERIALIZABLE for lost acknowledgement.
For each outcome the same observed head-wait journal mutation must cause
inspection refusal, never stale acknowledgement or stale unchanged state;
restoring the exact journal allows the original outcome to be qualified.
The selected receipts are retained before mutation. No concurrent DDL or
unrestricted external writer safety is claimed. All seven atomic integration
tests passed locally, strict OMS/live all-target Clippy, formatting and diff
checks passed. Hosted CI and independent review remain outstanding.

## Ordinary terminal and prefix snapshot schedules

An independent head-row owner observes the actual operation waiting, then
commits an unsupported EMS parent history row before releasing the head.
Under both inherited REPEATABLE READ and SERIALIZABLE defaults, the detached
periodic prefix and ordinary coherent terminal writer refuse with Boundary.
Prefix refusal does not fault health; removing the test-only parent row
restores exact prefix qualification. Ordinary publication refusal engages
health and preserves the original head, zero boundaries and sole durable
claim. The same synchronized helper continues to qualify opening owner-wait
schedules. The new regression, existing opening snapshot regression and all
seven atomic integration tests passed locally, with strict OMS/live
all-target Clippy, formatting and diff checks. No production changes or
additional recovery authority are introduced by this test-only slice.

## Detached coherent recovery snapshot schedules

The acknowledged direct-callback fixture reopens the owner-bound store
with each inherited REPEATABLE READ and SERIALIZABLE isolation default,
verified through SHOW default_transaction_isolation. The retained terminal
receipt is unchanged. For each default, independently committed journal
mutation during the observed head-row wait must make both boundary
verification and full recovery snapshot inspection refuse JournalChanged.
Exact test-only inverse mutation restores the journal; the same inspector
then verifies the exact boundary and obtains a matching order/fill snapshot
without advancing or creating a claim. Existing contention, recovery
preview and corruption checks remain in place. The extended direct-callback
regression and all seven atomic tests passed locally, with strict OMS/live
all-target Clippy, formatting and diff checks. This is test-only evidence,
not a new startup authorization or proof of arbitrary external mutations.
