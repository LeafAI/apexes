# F04.05 — Persistent batch acknowledgement schema and inspection

## Contract

Reserve two actual owner-bound OMS tables through the existing checkpoint
migration: strategy_checkpoint_batch (single original owner, canonical
predecessor, unique batch digest, member count and total attachment bytes)
and strategy_checkpoint_batch_members (unique ordinal 0..16, foreign key
to batch digest, canonical member metadata and exact framed attachment).
Bound header/predecessor, per-member bytes and count in SQL. Check aggregate
size (at most 32 MiB) and exact contiguous membership under table locks
before fetching stored attachments. The application provides no update,
delete or committed insert path for these immutable acknowledgement
records in this slice. A privileged SQL writer can damage them; inspection
must refuse rather than treat database constraints as authentication.

Replace transaction-local staging with inserts into the actual reserved
tables, under the original bound connection, claim/head and journal locks
and NOWAIT batch-table locks. Refuse any pre-existing boundary or batch
records before staging and recheck absence under the batch locks. Stage
the header and every member, the real final head and terminal boundary,
force deferred constraints, check exact staged receipt, journal, header,
member metadata and bytes, verify original claim, then explicitly roll
back regardless of result. No commit branch. Existing ordinary publication
also refuses pre-existing batch evidence; existing single-boundary
read-only lookup remains compatible and cannot select an intermediate head.

Restart inspection takes separately retained full periodic and final
receipt selections, an independent batch digest and exact independently
selected terminal CoherentCheckpointReceipt. The live layer requalifies
the complete observation/callback prefix chain and manifest; OMS independently
reconstructs the candidate/frame and manifest bindings. Require exact
terminal receipt derived from the final member and exact owner fingerprint.
On the bound inventory connection, lock the original claim, verify
the current head and terminal receipt/capture/journal via existing locked
boundary inspection, reproduce complete final row commitments, then
lock the batch tables and compare the entire stored header and member set
against the independently selected evidence. Check count and aggregate
length before materializing bounded attachments, then require byte-for-byte
equality including ordinal, digest and canonical metadata. Explicitly
roll back on both success and failure. No discovery by a database-provided
hash, no fallback, no repair or recovery permit. Exact repeated inspection
is idempotent; it is not an ambiguous-commit retry protocol.

## Qualification

The real managed two-fill final-stop fixture exercises the actual reserved
schema in the rollback diagnostic, checks both tables remain empty after
success, refusal and terminal failure, and verifies ordinary publication
still works. A test-only SQL fixture then stages header/member records
after the existing single-boundary publication. Explicit rollback and
connection close before commit leave no records. Commit fixture rows only
in test code, release/reopen the bound store and inspect the selected
chain repeatedly. Refuse absent records, wrong selected digest or terminal
receipt, contention, missing/extra/reordered members, altered member JSON,
same-length or truncated attachment mutation, wrong owner/predecessor,
wrong count/size, and corrupt actual head/claim/boundary. Reopen again
with restored test data. Existing final-boundary inspection works before
and after fixture insertion. The test deliberately does not simulate an
atomic production commit; it qualifies persistence and readback only.

The manager diagnostic exercises real batch-table contention and injected
member corruption in addition to the existing head/claim/journal contention,
boundary mutation and deferred failure. Assert the original head/claim and
both reserved tables remain unchanged and the diagnostic does not fault the
gate. The terminal-only failure fixture distinguishes staged batch rows
inside the transaction from ordinary terminal publication.

## Next

Design and qualify explicit opt-in atomic batch publication at managed
final stop, with an independently selected full chain, exact preflight
and locked journal, real batch/head/boundary writes in one transaction,
and immutable stored acknowledgement. First implement and test a bounded
commit/reopen path with exact independently selected retry/ambiguity
inspection and conflict refusal. Define how the caller distinguishes
successful commit, confirmed rollback, and unknown outcome; do not fall
back to ordinary terminal publication after an attempted batch commit.
Retain the original claim and prohibit repeated startup/runtime restoration
until separately qualified. Real exchange/source provenance, independent
review and full runtime/ledger atomicity remain open.

Rust 1.99.0 locked: 366 risk/OMS/EMS/live-trading tests passed with
disposable PostgreSQL and 632 backtest/strategy tests passed; zero
failures, two ClickHouse-dependent tests ignored. Strict workspace
Clippy, formatting and diff checks passed. Full workspace build/test,
independent review, hosted CI and real exchange/source qualification
remain outstanding.
