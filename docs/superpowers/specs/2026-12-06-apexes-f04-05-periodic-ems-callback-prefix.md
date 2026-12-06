# F04.05 periodic EMS callback-prefix qualification

## Problem

Periodic strategy candidates previously captured the OMS order/fill prefix but
constructed their process-local `CompletedPrefix` with an empty EMS callback
list. The stop checkpoint path already retained the exact parent callback
prefix, but the periodic path could not carry that evidence. A candidate taken
while EMS parents existed therefore either failed closed at the database
witness or risked being treated as a direct-only candidate by a backend that
had no callback-aware inspection contract.

## Design

- The unified loop derives a deterministic, parent-ID-sorted callback prefix
  from the current parent lifecycle map and intent correlation at every
  periodic candidate and at the final candidate.
- `OrderExecutor` exposes a callback-aware periodic inspection method. Its
  default implementation delegates only for an empty callback list; non-empty
  EMS state is refused by backends that cannot authenticate it.
- The managed live adapter forwards the callback prefix to `OrderManager`.
  OMS converts it to the same callback receipt shape used by the coherent stop
  boundary and validates it against the actual locked EMS parent, child,
  allocation and OMS-link rows.
- Detached `PeriodicExecutionPrefix` evidence now optionally carries the EMS
  parent/child/allocation counts, journal digest and exact terminal callback
  receipts. The optional field is omitted for direct-only candidates so their
  existing canonical encoding remains unchanged.
- EMS callback prefixes are structurally bounded and must extend monotonically:
  old terminal parent receipts cannot disappear or change, new callback
  intents must be later than the previous intent watermark, counts cannot
  regress, and the EMS journal digest must change iff the row counts change.
- Periodic batch manifests bind the EMS evidence. The expected terminal
  `CoherentCheckpointReceipt` retains the exact EMS receipt rather than
  silently dropping it. Publication and outcome inspection still re-read the
  database witness under the existing transaction locks.

## Refusal behavior

- A `Scheduling` parent, missing callback, wrong intent, wrong phase, duplicate
  parent/intent, incomplete allocation, changed OMS child linkage, or stale
  database witness refuses the candidate.
- Direct-only and simulated executors remain compatible when the callback
  prefix is empty. A non-empty prefix never falls back to a direct-only
  checkpoint.
- This change does not restore an EMS scheduler, replay historical callbacks,
  enable repeatable startup claims, or authorize exchange order submission.
  The one-use coherent startup claim and existing live-service approval gates
  remain unchanged.

## Verification

- Strategy unit tests cover valid EMS prefixes, exact extension, missing or
  mutated parent receipts, retroactive intents, duplicate intents, nonterminal
  phases and journal/count regression.
- A disposable-PostgreSQL integration test inserts a terminal failed EMS parent
  and its released allocation, then verifies exact callback-prefix inspection;
  wrong-phase and direct-only inspection both refuse without faulting the
  managed health gate.
- A periodic-batch unit test verifies the expected terminal receipt preserves
  EMS parent counts, journal digest and callback identity/phase.
