# Native terminal journal reconciliation (#825)

The existing read-only recovery audit remains unchanged in authority. This
increment adds an explicit, single-use native library operation for an
original unresolved owner with a durable startup baseline and exactly one
pending order. It is not connected to any CLI, launcher or automatic recovery
path. No exchange writes, owner release or strategy resumption are provided.

The caller must independently select the original database, owner, epoch
and session before acquiring the canonical exclusive lock. The gateway
performs its fresh authenticated bounded order, trade, income and settled
account audit using the same connection-bound guard. Offline rehearsal
receipts are not admissible inputs to that operation.

The journal writer independently checks the selected unresolved snapshot,
terminal order and strict missing suffix, global trade ordering, original
baseline, storage precision, inventory direction and checked position,
PnL, fee and wallet arithmetic. Existing terminal rows and their fills
must remain unchanged. A zero-fill cancellation can attach a terminal
exchange identity without creating any fill. A terminal order with a
nonflat projected account does not authorize any new order.

The existing live OMS execution transaction and the new recovery transaction
share the same validated SQL mutation primitive. The recovery transaction
locks the original owner row without updating it, uses SERIALIZABLE
isolation, re-reads the complete original journal, writes the terminal
order and exact missing suffix, and reconstructs the complete journal
before commit. It checks the same full state again after commit. The
immutable startup baseline and unresolved marker remain unchanged. Normal
PostgreSQL sequence gaps can occur on a rolled-back terminal assignment;
the sequence is never reset or interpreted as evidence of an order.

Any error prior to COMMIT is a refusal; a commit/readback error or bounded
write timeout is treated conservatively as an uncertain outcome. The
single-use guard is consumed, and the operator must inspect the original
owner and durable journal before considering another attempt. A successful
commit does not imply atomic exchange completeness; a dedicated account
and fresh authenticated observations are required. There is no automatic
retry or release.

Synthetic isolated PostgreSQL tests cover partial-fill suffix commit and
prefix preservation, flat projection without release, zero-fill cancellation,
refusal of wrong projection/marker and nonterminal state, replay refusal,
and absence of new fills after marker drift. The remote method is a
library-only integration: authenticated venue qualification, operator
selection, retained write evidence and ownership finalization remain open.
