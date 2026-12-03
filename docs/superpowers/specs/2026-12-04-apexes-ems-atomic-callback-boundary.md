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
