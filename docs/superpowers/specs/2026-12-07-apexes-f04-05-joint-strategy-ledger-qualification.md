# F04.05 joint isolated strategy and ledger recovery qualification

## Goal

Verify that one independently selected strategy checkpoint and one adjacent
retained Spot-ledger handoff can both be reconstructed in isolated candidates.
Return a single owned candidate only after the strategy reproduces the exact
checkpoint bytes and the ledger replay reproduces exact closing evidence across
a bounded chain of adjacent retained run segments.

## Contract

- Require a valid independently selected `CheckpointReceipt` and exact cursor
  adjacency from its cursor through a causal chain of retained observation
  captures. Every segment after the first must use the exact prior successor
  capture as its predecessor; gaps, reordered segments, and forks fail closed.
- Bound the chain to 64 segments and 32,768 total retained observations/fills
  with checked aggregate sizing before replay.
- For repeated offline restart qualification, require N+1 independently selected
  strategy checkpoints for N ledger segments. Every checkpoint has a fresh active
  and candidate strategy pair, a stable strategy identity/source pin, exact
  increasing cursor, and cursor equality with the corresponding capture boundary.
  Verify and restore each checkpoint separately, requiring exact re-encoding,
  then replay its matching ledger segment before moving to the next checkpoint.
  Return only the final strategy and ledger, with the complete receipt sequence.
- If the strategy is source-pinned, require the same independently selected
  source digest on both active and candidate strategy instances; reject missing
  or inconsistent source pins.
- Verify the checkpoint envelope and receipt digest before invoking restore.
- Restore only into caller-supplied isolated strategy candidates. Re-encode the
  restored candidate and require byte-for-byte equality with the selected
  checkpoint before attempting ledger reconstruction.
- Restore each segment's complete bounded Spot ledger from its retained opening
  snapshot, replay observations and fills in retained prefix order, and require
  exact closing evidence equality before advancing to the next segment. Nonflat
  opening positions and pre-existing fee decision history must be preserved;
  legacy captures without an opening snapshot retain only the old flat-start path.
- Expose a prepared candidate that owns the restored strategy and final
  reconstructed ledger together, with immutable accessors and one consuming
  `into_parts` operation. The inspector-only API continues to discard it. No
  callback state, durable claim, startup gate, or order authority is returned.

## Failure behavior

Refuse receipt/cursor mismatch, invalid checkpoint bytes, schema/config/source
mismatch, failed strategy restore, non-round-tripping strategy state, empty or
oversized chains, segment gaps/forks/reordering, missing or incomplete ledger
evidence, invalid instrument scope, fill-prefix mismatch, and any closing ledger
difference. A strategy candidate that restores successfully is dropped if any
ledger segment fails; no partially prepared chain is returned.

## Trust boundary

This is joint offline candidate preparation, not an atomic live commit or proof
of a repeatable process restart. The repeated-checkpoint API demonstrates that
independently selected strategy snapshots can each be restored exactly in fresh
instances while matching ledger handoff segments replay, but it does not replay
strategy callbacks between checkpoints or establish why each later strategy
snapshot is the correct consequence of the preceding run. It returns both final
validated in-memory components together only after every segment succeeds; it
does not coordinate a durable transaction or install either component into a
live runner. Opening positions are locally retained state and
require adjacent-run ledger handoff qualification before they can be treated as
continuous across runs. It does not restore OMS/EMS callback watermarks,
prove external account/funding/deposit/withdrawal completeness, or authorize
risk progression, startup claims, or live orders. A later milestone must define
and test the durable atomic commit boundary across strategy, ledger, OMS/EMS and
runtime state before any startup authority can be expanded.


## Shared event-loop ledger application

- The shared event loop may be invoked with a `LedgerRestoreSnapshot`. It must
  restore the snapshot against the exact configured instrument set before
  processing any market event, and reject a simultaneous `initial_balances` or
  `initial_positions` seed rather than silently merging two state sources.
- The restored balances become the loop's starting-balance baseline and the
  restored ledger itself is used for all subsequent event accounting, equity,
  and observation paths. Missing fee-decision history or a mismatched scope
  fails before event processing.
- This applies only the local portfolio accounting projection for one loop
  invocation. The caller remains responsible for independently reconciling
  and initializing the executor, OMS, EMS, risk state, callback watermarks and
  external account state. The API does not publish or consume a durable claim,
  and is not wired into live startup.


## Shared event-loop ledger application

- The shared event loop may be invoked with a `LedgerRestoreSnapshot`. It must
  restore the snapshot against the exact configured instrument set before
  processing any market event, and reject a simultaneous `initial_balances` or
  `initial_positions` seed rather than silently merging two state sources.
- The restored balances become the loop's starting-balance baseline and the
  restored ledger itself is used for all subsequent event accounting, equity,
  and observation paths. Missing fee-decision history or a mismatched scope
  fails before event processing.
- This applies only the local portfolio accounting projection for one loop
  invocation. The caller remains responsible for independently reconciling
  and initializing the executor, OMS, EMS, risk state, callback watermarks and
  external account state. The API does not publish or consume a durable claim,
  and is not wired into live startup.


## Repeated shared-loop restart qualification

- A test executor may publish the loop's strategy checkpoint envelope and
  complete durable observation capture at each acknowledged boundary. A fresh
  strategy candidate must restore from the exact envelope/receipt pair, and a
  new loop invocation must restore its Spot ledger from the prior capture's
  validated closing ledger.
- Each next invocation's actual opening ledger evidence must equal the prior
  invocation's closing ledger evidence. The test sequence spans three fresh
  strategy/executor/loop instances, executes one Spot fill per invocation,
  preserves fee decisions and BTC/USDT balances, advances observation cursors,
  and round-trips the exact retained capture bytes.
- `LedgerRestoreSnapshot::from_captured_observations` validates the complete
  retained capture before promoting its closing ledger, and refuses a modified
  observation receipt, missing closing evidence or incomplete fee-decision
  history. A modified strategy checkpoint also refuses restoration. This is
  repeatable in-process isolation evidence, not an OS-process crash test or
  proof of strategy callback progression between independently supplied snapshots.
