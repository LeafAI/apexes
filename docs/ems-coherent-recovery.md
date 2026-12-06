# Coherent OMS/EMS recovery inspection

Coherent checkpoint receipt v2 binds the strategy checkpoint to the OMS
order/fill journal and the EMS parent/child/allocation journal. The retained
EMS witness includes parent callback phases and a digest of all canonical
parent, child-link, and allocation rows. A v2 selection is accepted only when
its counts, digest, callback ordering, unique intent ordinals, parent IDs, and
terminal phases are structurally valid.

`OrderStore::inspect_coherent_recovery` now re-derives that combined witness
under the same bounded transaction and returns a complete read-only snapshot:

- all OMS orders and fills, including EMS child orders;
- direct accepted intent identities only (EMS child orders are not direct
  strategy intents);
- exact fill and terminal delivery sequences;
- the selected EMS receipt plus bounded canonical JSONB text for parent
  rows, child links, and capital-allocation rows. Child links are ordered by
parent/child identity and their per-parent sequence numbers are checked for
contiguity. EMS child orders are present
  in the same snapshot's OMS order list and are linked by their child IDs.
  Keeping canonical JSON text preserves PostgreSQL `NUMERIC` precision
  instead of round-tripping through JSON floating-point values.

The EMS snapshot is limited to 64 MiB, 2,048 parents, and the existing bounded
child journal. It is not silently truncated. A changed row, count, schema,
callback prefix, or digest refuses inspection. The read transaction locks the
same journal tables used by checkpoint publication, so the returned OMS and
EMS rows belong to the verified boundary.

This is an inspection capability, not a restart token or execution authority.
It does not replay callbacks, mutate OMS/EMS state, consume the startup claim,
or authorize a live session. Application-level restart still needs an
independently retained selection and the normal startup gates, account
reconciliation, risk restoration, and operator qualification.

## Offline verification

`EmsRecoverySnapshot::verify()` can be run after the database connection has
closed. It checks that the parent rows are strictly UUID-ordered, callback
receipts are one-to-one with parents, callback phases match the terminal
parent status, and each callback's intent ordinal matches the durable row.
It rejects any pending dispatch marker. Child links must have unique dispatch
IDs, unique per-parent sequence numbers starting at zero, valid parent IDs,
and deterministic parent/child ordering. Allocation IDs must exactly equal
the parent IDs. Finally it recomputes the domain-separated SHA-256 commitment
for the parent, child-link, and allocation row text and compares it with the
independently selected EMS receipt.

The snapshot never parses PostgreSQL `NUMERIC` values into floating-point
numbers for hashing. Each row is retained as canonical `jsonb::text`; the
hash is over those exact UTF-8 bytes plus the row identity, matching the
publication-time witness algorithm. The 64 MiB cap is checked before loading
the row payloads, and count mismatches or oversized snapshots are refused
rather than truncated.


## PostgreSQL EMS restart qualification

`PostgresEms` reconstructs scheduling from the persisted parent row and child
journal after process restart. Iceberg recovery now inspects the complete
retained child sequence before submitting another visible slice. It waits for
every prior child to reach `Filled`, `Cancelled` or `Rejected`; a missing OMS
child identity, a non-contiguous sequence, duplicate child identity or more
than 8,192 retained children refuses scheduling and trips the EMS recovery
latch. The same terminal-state poll is used after a newly submitted slice, so
fresh and restarted execution share one single-resting-child invariant.

The isolated PostgreSQL qualification starts a fresh `PostgresEms` against a
previous process's parent/child rows. It proves that an active last child
blocks a successor while earlier terminal children remain in the journal,
then allows exactly one successor after the active child becomes terminal.
Additional cases prove that an unknown retained child identity and a
non-contiguous child sequence do not trigger a replacement submission; the
missing-child case also leaves the durable parent untouched. CI runs
these tests against a disposable socket-only PostgreSQL cluster.

This is bounded EMS dispatch recovery evidence, not a complete strategy
callback replay or production recovery sign-off. It does not prove external
exchange account ownership, reconcile every venue's open orders/trades, restore
all strategy risk state, authenticate a reviewer, or qualify production RPO,
RTO and backup retention.


## Typed offline lifecycle projection

`EmsRecoverySnapshot::lifecycle()` re-verifies the complete EMS receipt before
returning typed parent, child-link, allocation-identity, and callback-prefix
records. This avoids making each recovery caller independently parse
canonical JSONB and accidentally drop the parent-to-child sequence or callback
association. Parent fields include the strategy intent scope/ordinal and the
pending-dispatch marker; child links retain parent ID, child ID, sequence, and
dispatch ID. The projection preserves the callback receipt separately from
the parent rows so callers can compare the exact callback prefix with any
proposed runtime reconstruction. `EmsLifecycleSnapshot::validate_orders()`
also cross-checks every linked child against the OMS order snapshot, rejecting
missing children, duplicate child identities, parent/child identity reuse,
and symbol/venue/side/asset-class mismatches. Complete canonical allocation
rows and parent rows remain available so exact decimal and scheduler inputs
are not lost during projection. `child_execution_views()` joins every child
link to its OMS order and fill rows, checks the per-child cumulative fill total,
rejects orphan or duplicate fill identities, and returns each child in parent
sequence order with its exact fill economics. The live recovery preview
exposes these child execution views alongside the parent callback transcript.

`CoherentRecoverySelection::inspect()` includes this projection in its
`CoherentRecoveryPreview` for v2 receipts. The preview remains read-only: it
does not instantiate a scheduler, recreate pending work, emit historical
callbacks, or grant startup permission. A future EMS-aware startup path must
still use a separate explicit contract that reconciles every linked child
against complete, fresh exchange evidence before applying scheduler state.
Missing exchange evidence remains unknown, never a synthetic terminal state.

## EMS restart interpretation rules

The typed projection is intentionally evidence-oriented. Consumers should
apply the following rules before considering any future restart application:

| Durable evidence | Safe interpretation | Restart behavior |
| --- | --- | --- |
| Parent callback phase is `completed` and the parent row is `Completed` | The synchronous strategy parent callback returned before the coherent stop boundary. | Restore the strategy envelope, but do not call `on_parent_outcome` for this historical parent again. |
| Parent callback phase is `cancelled` and the parent row is `Cancelled` | The callback prefix contains the observed terminal cancellation phase. | Preserve the receipt as history; do not synthesize a second cancellation callback. |
| Parent callback phase is `failed` and the parent row is `Failed` | The callback prefix contains the observed terminal failure phase. | Preserve the receipt as history; do not retry or replay the historical callback. |
| A parent has a pending dispatch marker | The dispatch transaction may have been interrupted before its child link was committed. | Refuse this coherent terminal boundary; use the dedicated EMS dispatch-repair path first. |
| A child link has no OMS child order | The relational witness is inconsistent or the OMS journal is incomplete. | Refuse; never create a replacement child from the inspection projection. |
| A child order has no complete exchange terminal evidence | The remote state is unknown, even if a lookup returned no row or timed out. | Keep the child unresolved and do not emit fill/terminal callbacks. |
| A child has a durable fill/terminal record and the exchange evidence agrees | The old execution is already represented in the durable ledger. | Seed the ledger from durable facts without replaying historical notifications. |

`child_execution_views()` is deliberately stricter than a convenience join:
it checks that every linked child exists in the OMS snapshot, that the child
matches its parent's symbol/venue/side and Spot scope, that fill identities
are unique, and that the exact sum of child fill quantities equals the OMS
cumulative filled quantity. It retains fill price, fee, fee currency and
exchange trade identity so later reconciliation does not need to infer
execution economics from parent aggregates.

These rules still do not create an atomic exchange snapshot. A production
restart must independently collect complete account-wide open-order coverage
and per-child terminal/trade evidence, bind it to the same credential and
instrument scope, enforce freshness, and repeat the durable-boundary check
before claiming startup. The local PostgreSQL integration suite validates the
relational and callback boundary; it is not a substitute for credentialed
exchange qualification.


## Preview consumer contract

The preview is suitable for diagnostics, reconciliation tooling, and
operator-facing evidence displays. It is not suitable as a direct input to an
EMS scheduler constructor. In particular:

- `ems_lifecycle.callbacks` is a historical receipt, not a queue of callbacks
to deliver again.
- `ems_lifecycle.parents` and `allocation_rows` preserve the durable parent
and capital-allocation facts, including exact canonical values.
- `ems_lifecycle.child_links` is the durable ordering relation; consumers must
not infer order from UUID sort order or creation timestamps.
- `ems_children` is the joined OMS execution view, sorted by parent and child
sequence, with child fills and exchange identities attached.
- A child absent from the OMS order snapshot, a fill total mismatch, or a
symbol/side/venue mismatch fails inspection instead of producing a partial
preview.

The preview is point-in-time evidence. The underlying journal can change after
the read transaction ends; callers must re-run selection verification before
any later state transition. No API in this slice converts the preview into a
startup claim or changes the existing direct-only runtime restore policy.
