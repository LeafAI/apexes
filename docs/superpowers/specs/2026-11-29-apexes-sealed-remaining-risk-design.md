# F04.05 — Durable remaining actual risk witness

## Contract

Issue only after fresh remaining actual risk inspection using the
independently selected combined receipt, original market/circuit
components and common execution and actual handoff evidence.
Embed the complete combined receipt once, retaining its common
owner, predecessor, coherent boundary, execution/transition,
opening mark and actual risk handoff digests. Retain the exact
remaining actual qualification plus the execution receipt's
observation cursors and retained equity applied-fill prefixes.
No caller-supplied qualification can establish provenance.

Use version 1 and domain-separated SHA-256 on canonical bytes.
Require nested aggregate integrity and exact matching qualification
digests and cursor. Bound the entire receipt to 16 MiB and each
observation/acceptance sequence to 8192 entries. Reject excess
rather than truncate. Check contiguous advancing cursors,
nondecreasing application prefixes within the ordered fill
sequence, and exact consistency with nested fill callback cursors.
Require one tick per observation with exact ordinal, valid
application prefix and eight-hour UTC funding boundary. Only
empty Spot margin status rows are supported; leveraged positions
are not qualified. Require complete unique direct acceptance
identities matching the order count, increasing intent ordinals
within the retained boundary, exact observation timestamps,
bounded positive quantities and valid Spot/Binance scope shape.
Exact journal identity and source provenance require fresh replay.

Require actual remaining rows to match the aggregate's exact
unprojected registration coverage, in order. Validate both
states, same supported configuration and shared alias state.
Recheck daily limit counter reset and increments from actual
acceptance timestamps and quantities, unchanged static checks
and unchanged margin trips for empty Spot ticks. No live trip
reset, hypothetical admission or actual causal equity is inferred.

Use existing bounded canonical reads and fsynced create-new
persistence. Reading checks integrity and structure only.
Fresh requalification requires the independently selected outer
digest, aggregate and both component selections, original
execution/collection/risk handoff evidence and fresh complete
inspection with exact receipt equality. The nested aggregate
cannot substitute for independent selection.

## Evidence

Both managed multi-asset executed cases, including the distinct
loop-local monitor, seal and reopen the exact qualification and
freshly requalify under independent digests. Refuse overwrite
and incorrect digest. Reseal missing acceptance, changed
quantity without counter update, invalid applied-fill prefix,
wrong funding boundary, missing slot and inconsistent margin
alias; structural reads refuse. A resealed false order ID or
internally consistent changed margin configuration can reopen
under its own digest but fails independent fresh qualification.
Reject noncanonical and oversized files; repeat issuance is
identical. The new assertions use a separately boxed helper
to avoid enlarging the shared execution fixture.

## Verification and limits

357 risk/OMS/EMS/live-trading tests with disposable PostgreSQL,
zero failures or ignored; strict workspace Clippy, formatting
and diff checks with Rust 1.99.0 locked. Managed exchange and
market evidence mocked. Full workspace build/test, remote CI,
independent review and real-exchange qualification outstanding.
Spot-only actual margin ticks, no leveraged risk or actual
causal equity qualification. No runtime restoration authority.

## Next

Specify and qualify continuity across consecutive flat executed
boundaries using independent, freshly requalified complete
seeded-risk witnesses and their original aggregate and component
selections. Require exact actual closing-to-opening risk handoff,
linked checkpoints/owner, disjoint executions and qualified
wallet/ledger continuity. Keep counterfactual projections
separate; never substitute projected state for actual successor
opening. Preserve flat-only admission and all startup gates.
