# F04.05 joint isolated strategy and ledger recovery qualification

## Goal

Verify that one independently selected strategy checkpoint and one adjacent
retained Spot-ledger handoff can both be reconstructed in isolated candidates.
Return success only after the strategy reproduces the exact checkpoint bytes
and the ledger replay reproduces the exact closing ledger evidence.

## Contract

- Require a valid independently selected `CheckpointReceipt` and exact cursor
  adjacency across predecessor/successor observation captures.
- If the strategy is source-pinned, require the same independently selected
  source digest on both active and candidate strategy instances; reject missing
  or inconsistent source pins.
- Verify the checkpoint envelope and receipt digest before invoking restore.
- Restore only into caller-supplied isolated strategy candidates. Re-encode the
  restored candidate and require byte-for-byte equality with the selected
  checkpoint before attempting ledger reconstruction.
- Restore the complete bounded Spot ledger from the retained opening snapshot,
  require its balances to match independently selected opening wallet allocation,
  replay observations and fills in retained prefix order, and require exact
  closing evidence equality. Nonflat opening positions and pre-existing fee
  decision history must be preserved; legacy captures without an opening snapshot
  retain only the old flat-start replay path.
- Consume and drop both strategy candidates and the reconstructed ledger. No
  mutable state, callback state, or runtime authority is returned.

## Failure behavior

Refuse receipt/cursor mismatch, invalid checkpoint bytes, schema/config/source
mismatch, failed strategy restore, non-round-tripping strategy state, missing or
incomplete ledger evidence, invalid instrument scope, fill-prefix mismatch, and
any closing ledger difference. A strategy candidate that restores successfully
must still be discarded if the ledger leg fails.

## Trust boundary

This is joint offline candidate qualification, not an atomic live commit or a
repeatable process restart. Opening positions are locally retained state and
require adjacent-run ledger handoff qualification before they can be treated as
continuous across runs. It does not restore OMS/EMS callback watermarks,
prove external account/funding/deposit/withdrawal completeness, or authorize
risk progression, startup claims, or live orders. A later milestone must define
and test the durable atomic commit boundary across strategy, ledger, OMS/EMS and
runtime state before any startup authority can be expanded.
