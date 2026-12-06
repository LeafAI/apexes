# F04.04 — Atomic EMS strategy/callback checkpoint boundary

## Scope

Extend the existing explicit, quiescent-stop coherent checkpoint so a
managed Binance Spot run may include EMS parent/child execution history.
The strategy envelope, OMS orders/fills, EMS parent rows, EMS child links,
and the process-local parent callback prefix must be verified and bound
in the same PostgreSQL transaction. This remains publication and
read-only inspection only; it does not authorize startup restore,
repeatable recovery, or new orders after restart.

## Callback prefix

The unified loop supplies the complete current-run parent callback state
only after the synchronous strategy callback returns. Each item binds the
parent UUID, original nonzero strategy intent ordinal, and final observed
parent phase. The loop updates its local acknowledged parent state after
`on_parent_outcome` returns. Unknown/unavailable parents are not eligible.
The database witness must contain exactly the same parent set and phases.

A parent is eligible only when it is Completed, Cancelled, or Failed,
has the current run scope and a unique in-range intent ordinal, has no
pending dispatch marker or quantity, and its submitted quantity equals
the sum of its exactly linked child quantities. Any child must have one
matching `(parent, dispatch)` association, matching order identity and
instrument/side/quantity, an accepted submission with a known exchange
identity, and a positive OMS terminal marker. The existing fill and
terminal notification receipts must already cover the required execution
prefix. No working child, orphan child, duplicate dispatch, legacy marker,
contradictory link or foreign parent is admitted.

## Atomic journal commitment

The stop transaction retains the existing owner/head/claim/OMS journal
lock ordering and acquires bounded SHARE locks on both EMS relations under
the shared schema advisory guard. It hashes bounded canonical JSONB row
projections for parent orders, child links and Spot capital allocations in
deterministic key order.
The coherent receipt gains an optional EMS witness; legacy direct-only
receipts retain their existing serialized form and version. Verification
recomputes the EMS witness under the same locks and rejects any later row
mutation. The strategy envelope, coherent receipt, current head and
optional observation capture commit together with this witness.

## Safety and compatibility

- Keep opening admission and one-time startup claims execution-history-free.
  This slice does not turn an atomic stop boundary into repeatable restore.
- Continue to reject Perpetual, non-Binance, uncertain, reservation-breached,
  nonterminal, unacknowledged and allocation-inconsistent executions.
- Preserve the existing direct-only publication behavior and serialized
  receipt contract when no EMS parent/child rows exist.
- Periodic candidate publication remains unsupported for EMS callbacks
  until its candidate protocol carries and verifies the same EMS prefix.
- A missing exchange-side order is not terminal evidence. OMS markers and
  required fill prefixes remain the only accepted child terminal evidence.

## Qualification

Use the private-socket disposable PostgreSQL harness and real
`PostgresEms`, `OrderManagerChildOrderSink`, `OrderManager`, and unified
live runner with deterministic exchange transport. Cover successful
atomic publication/readback after a parent status callback, and fail-closed
cases for a parent callback prefix mismatch, active parent, pending dispatch,
working child, missing terminal evidence, inconsistent child link, foreign
run scope and post-publication EMS mutation. Also retain all direct-only
checkpoint tests and the lifecycle restart suite.

This milestone verifies the atomic quiescent boundary only. EMS-aware
restart application, durable exactly-once strategy callback replay, and
real exchange/service lifecycle qualification remain separate acceptance
items; F04.04 stays In Progress.

## One-use coherent startup claim (subsequent milestone)

The first recovery-admission primitive is a separate
`strategy_coherent_startup_claim` row. It is deliberately distinct from the
existing opening `strategy_checkpoint_startup_claim`: the latter continues
to bind the original, execution-free predecessor receipt, while the new row
binds that predecessor to one exact coherent boundary receipt and its digest.
The coherent receipt is stored in a bounded column sized for the EMS callback
prefix; its SHA-256 is retained independently for corruption checks and
operational identification.

Claiming uses one READ COMMITTED transaction with synchronous commit. The
transaction locks the coherent-claim table before checking absence, locks and
compares the predecessor claim, re-verifies the selected coherent boundary
under the existing terminal/journal lock protocol, materializes the complete
OMS/EMS recovery snapshot, and inserts the claim. The transaction commits
only after all those steps succeed. Concurrent claim attempts serialize on
the claim table; the second attempt observes the durable claim and is refused.

A rejected predecessor, wrong owner/database scope, malformed boundary, or
journal mutation does not consume the claim. A process crash or lost commit
response after a successful commit is intentionally not retryable through
this API. Operators must reconcile the durable claim rather than assume that
no response means no commit. The API returns the verified snapshot but does
not itself apply strategy state, restore EMS dispatch scheduling, replay
callbacks, reconcile exchange orders, or authorize live execution. Those
remain separate requirements before a live startup path can consume this
claim safely.

Qualification extends the real-PostgreSQL EMS boundary test to cover wrong
predecessor, wrong owner, wrong database scope, mutation-before-claim
rollback, exact successful claim, persisted receipt/digest readback, and
second-claim refusal. The claim table is part of the immutable OMS migration
ledger and runtime schema verification, so a runtime role cannot silently
operate against a partially migrated schema.

### Uncertain-commit resolution

A separate read-only inspection API reports whether the exact predecessor
and coherent receipt are durably claimed. It takes a SHARE table lock against
cooperating claim writers, validates canonical receipt encodings and the
stored boundary digest, and compares both receipts to the caller's
independent selection. A missing row is only a point-in-time observation;
it does not promise that a subsequent claim will succeed. A mismatched or
corrupt row is refused. The result is diagnostic evidence only and cannot be
used to retry the claim or bypass the one-use rule.

## Coherent strategy startup and callback-prefix continuation

The live startup path now has an explicit coherent-restore variant. It is
separate from the execution-free opening restore and requires a v2 EMS
boundary. Before claiming, the manager must be in reconciliation, have no
open orders or active reservations, and have reconstructed fill and terminal
delivery watermarks that exactly match the selected boundary. A stale
watermark refuses startup without consuming the claim.

After the atomic claim succeeds, the strategy candidate is restored from the
coherent checkpoint envelope. The verified EMS lifecycle projection is
validated against the OMS order and fill snapshot. Its terminal parent
callback receipts seed the unified event loop's parent-status map and intent
correlation map; the checkpoint's `last_intent` and `run_scope` are also
restored. This prevents old callback effects from being delivered again and
prevents new intents from reusing old ordinals or run-scope identities.

A coherent restore may publish a subsequent coherent boundary on stop. The
publication compares the exact previously selected coherent receipt against
the current boundary row, verifies that it is still the checkpoint head,
revalidates the current OMS/EMS journal and callback prefix, then atomically
replaces the boundary row and checkpoint head. The startup claim's predecessor
receipt advances to the restored checkpoint in the same claim transaction.
The singleton coherent-claim record tracks the most recent generation; a
subsequent generation may replace it only when the previous coherent receipt
is the exact checkpoint predecessor. This supports sequential restart cycles
without allowing the same boundary to be claimed twice.

The PostgreSQL integration qualification exercises an initial EMS lifecycle,
coherent restore, zero replayed callbacks, continuation checkpoint with the
same terminal callback prefix, and a second coherent restore generation.
It also verifies that a stale manager delivery watermark cannot consume the
claim and that a later journal mutation invalidates the current boundary.
