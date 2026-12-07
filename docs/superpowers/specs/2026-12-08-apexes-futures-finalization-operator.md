# Explicit original-owner finalization operator (#825)

The native operator now exposes two separate actions. Finalization is
a privileged local transaction, not trading or an automatic recovery
path. No real demo account or production database has been used in
this qualification. Before any actual use, independently qualify the
dedicated demo environment and verify all previously retained evidence.

## Offline selection

Retain the original plan, original unresolved inspection, archive
preservation and archive-backed paired audit as private exact stdout
files. Record each SHA-256 and observed process exit status separately.
Use review_futures_demo_finalization.py select with the same identity
and four pinned input arguments as review_futures_demo_archived_audit.py.
It emits the selected archive digest, exact byte count, order/fill counts,
original inspection digest, stable history selection digest, and last
complete prior history end. The stable selection excludes only the four
observation end bounds; all other prior and fresh evidence must match.
It is not authorization or an exchange attestation.

## Native admission

The finalize-archived-flat action requires the explicit original product,
owner, plan, runtime/migration database, epoch and session confirmations.
It additionally requires all of the following independently selected flags:

- --confirm-archive-sha256
- --confirm-archive-bytes
- --confirm-order-count
- --confirm-fill-count
- --confirm-inspection-sha256
- --confirm-history-selection-sha256
- --confirm-history-not-before-ms
- --confirm-dedicated-account exclusive-demo-account
- --confirm-finalization-write finalize-original-flat-only

Dedicated account confirmation is an operator assertion, not inferred
from the history API. Never confirm it for an account shared with
external traders or other automation. The action receives only the
migration database credential and dedicated demo credentials, and
never the runtime URL. The local archive and live journal must match
before exchange credentials are accessed. Fresh paired history and
an additional settled-account observation are required on the original
guard. Both fresh history selections must equal the independently
selected stable digest, and the first observation must follow the
previous complete history. Oversize paired evidence refuses before
commit. The original transactional release boundary checks freshness,
exact archive bytes, scope and delivery sequences before commit.

The transaction clears only the archived active journal and original
baseline and leaves the same epoch idle. It does not claim a replacement
epoch, submit orders, or resume the strategy. Output failure after commit
is an uncertain delivery of the receipt; do not retry automatically.

## Separate readback

Use inspect-finalized-archive with the common original confirmations
and archive SHA, byte count, order and fill counts. This action accepts
no finalization-write flag, no exchange credentials and no runtime URL.
It independently inspects the exact original idle epoch and retained
archive. If another session has claimed the owner, it refuses; it does
not adopt a later epoch.

Retain exact finalization and separate readback stdout, their SHA-256
pins and observed exit statuses. The offline review tool's verify
subcommand takes the original four pinned inputs and the additional
--finalization/--finalization-sha256/--finalization-exit-code and
--readback/--readback-sha256/--readback-exit-code arguments.
It reconstructs the original selection, checks the fresh nested history,
counts, original epoch and exact matching readback. This only verifies
consistency of the pinned receipts, not actual database state, commit,
exchange provenance, or permission to restart. A missing/nonzero
finalization receipt requires independent readback and human review
rather than passing this success verifier or reattempting the mutation.

Authenticated demo end-to-end qualification remains outstanding.
