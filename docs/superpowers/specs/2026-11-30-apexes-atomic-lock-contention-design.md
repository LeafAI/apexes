# F04.05 — Atomic publication and outcome-inspection lock contention

## Scope

Extend the actual managed final-stop PostgreSQL integration fixture, not a
second implementation of the writer. No production behavior or startup
authority changes.

## Source review

- The owner-bound store holds a dedicated schema advisory-lock connection.
  Ordinary cooperative checkpoint writers/inspectors cannot acquire a
  second such lease concurrently. This does not exclude unrelated journal
  writers or independently connected SQL transactions.
- Batch staging checks absence, locks the original startup claim, selects
  the owner-bound head, witnesses the execution journal under SHARE NOWAIT
  locks, and acquires the batch table SHARE ROW EXCLUSIVE NOWAIT locks.
  It rechecks absence, writes the batch and terminal head/boundary in one
  transaction, and verifies the exact staged rows before commit.
- Outcome inspection locks the claim, selects the exact original or terminal
  head, checks the journal, and locks the batch tables before confirming
  absence or full acknowledgement. On the acknowledged branch it also
  locks the terminal boundary row before witnessing the journal.
- Batch staging and outcome inspection set a 250 ms lock timeout and 5 s
  statement timeout. Earlier ordinary checkpoint paths do not uniformly
  use these limits; the review does not claim a global deadlock proof.
- The managed stop records successful delivery of the explicit stop signal,
  seals the independently selected intent before attempting the write,
  and propagates atomic diagnostic refusal rather than falling back to
  ordinary publication. The existing transport cancellation cases remain
  the evidence for interruption at the wire boundaries.

## Added regression coverage

A separate PostgreSQL transaction holds a writer-conflicting lock on each
batch table in turn, compatible with the startup and detached candidate
reads. The real managed final-stop attempt must refuse with confirmed
rollback, fault the health gate, preserve the original claim and head,
leave no batch or terminal boundary, and retain the independently selected
intent. After releasing the lock, read-only resolution must confirm the
original unchanged state without another write.

For the existing transport cases (both committed and unchanged outcomes),
and the new publication-contention cases, independently hold the claim row,
head row, orders/fills/allocations journal writer locks, terminal boundary
table lock, and batch header/member writer locks. Resolution must refuse
within a bounded deadline rather than infer either outcome from unavailable
evidence. Releasing each lock must allow the exact same selected outcome
to be inspected again. Wrong selection and partial/corrupt evidence remain
refusals.

## Qualification boundaries

Hosted PostgreSQL CI, formatting and strict Clippy must pass before
acceptance. This slice does not prove all competing multi-lock schedules,
direct database tampering resistance, or cancellation/stop interleavings.
Further independent lock-order review, opposing acquisition schedules and
managed final-stop qualification remain open. Do not enable repeatable
startup claims, runtime restoration, intermediate authoritative checkpoints
or live-exchange authority.
