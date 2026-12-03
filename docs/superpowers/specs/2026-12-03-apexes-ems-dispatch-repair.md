# F04.04 — Durable EMS child-dispatch repair

## Problem

EMS reserves a child dispatch before submitting it to OMS. A process can stop
between that reservation, OMS persistence, and the parent-child link commit.
Previously the durable `dispatch_pending` marker correctly stopped scheduling,
but startup could only refuse the unresolved parent. It could not distinguish
an unsubmitted child from an OMS child that was already persisted, and the
reserved slice quantity was not durable enough to recreate the first case.

## Durable reservation

Migration 2 adds nullable `pending_dispatch_quantity` while preserving the
checksum-pinned migration 1 contract. The dispatch reservation transaction now
writes the dispatch UUID and exact positive child quantity together. Normal
successful linking clears both fields in the same transaction that records the
child link and advances submitted quantity. A pending marker without both a
valid dispatch UUID and exact quantity is treated as legacy/unqualified and
remains fail-closed.

## Startup repair

Before recovering or resuming scheduling parents, startup scans a bounded
number of pending dispatches and classifies each against the OMS child table:

- If the exact child already exists, repair links that child without calling
the exchange submission path again.
- If no OMS child exists, repair reconstructs the exact child intent from the
  parent row and persisted pending quantity, then retries with the same
  dispatch UUID. OMS checks the unique parent/dispatch identity before submit
  and re-reads it after an error to resolve concurrent persistence races.
- The final parent-child link, submitted-quantity increment, and clearing of
  the pending UUID/quantity commit atomically under a parent-row lock.
- Repeated finalization is idempotent only when the exact same parent,
  dispatch, child and quantity are already recorded. Contradictory ownership,
  mismatched quantity, missing legacy quantity, or excessive pending backlog
  refuses startup and trips the scheduling state.

Repair does not infer exchange acceptance from a local receipt. OMS retains its
own submission state and reconciliation responsibility; an uncertain child
remains an OMS uncertainty rather than being resubmitted under a new identity.

## Verification

The isolated PostgreSQL EMS suite covers migration 2 and its pinned checksum,
legacy/unqualified markers, a crash after OMS persistence but before the EMS
link, a crash before OMS persistence followed by same-ID retry, exact quantity
restoration, duplicate replay returning the original child, and a second
restart that does not create another child. All 13 live PostgreSQL EMS tests
pass with one test thread.

## Remaining F04.04 scope

Atomic strategy-state/callback recovery and broader real-service lifecycle
qualification remain open. This repair is limited to durable EMS child
reservation/link recovery and does not claim those other lifecycle guarantees.
