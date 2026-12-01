# F04.02 execution-free recovery turnover qualification

The existing fresh-start claim is single-use. Do not expose repeatable live
admission until the original owner lease, exchange reconciliation, recovered
ledger/risk state, and exact callback prefix can be qualified together.

First qualify the actual database transition with mandatory rollback. An
independent versioned receipt selects the original startup claim, full committed
boundary, owner digest, distinct next run scope, next checkpoint and exact
retained continuation attachment digest. Both generations must have no intent
attempts or execution rows. Require strict cursor advancement and unchanged
strategy identity. Preserve the selected prior journal hash.

Under the existing dedicated owner-bound connection, use READ COMMITTED,
bounded waits, and the established claim/boundary/head/journal/batch lock order.
Verify the old claim, exact head, attachment and journal; refuse any batch.
Stage the replacement claim, next head and coherent boundary; read back exact
new bytes and journal under the same locks. Always roll back, including on
validation or database errors. Do not return a committed receipt or a reusable
authorization. Do not change existing startup or publication paths.

The live diagnostic caller must first qualify the retained committed attachment
and independently selected continued capture, re-execute the isolated strategy
through both segments, compare the next checkpoint and pending schedule,
and require a matching execution-free basic ledger with no risk state.
Retain the lineage receipt separately using exclusive private synced creation.
Neither a detached proposal nor successful rollback establishes live recovery
authority. Next steps require a design for committed generation lineage,
concurrent ownership, real exchange reconciliation and risk/ledger recovery.

Implementation status: only detached receipt, retained proposal and read-only
replay qualification are implemented in this batch. Transactional turnover
qualification described above remains prospective.
