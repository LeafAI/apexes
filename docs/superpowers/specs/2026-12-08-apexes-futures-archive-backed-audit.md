# Original-owner archive-backed flat history (#825)

The local archive is necessary but insufficient for finalization. This
increment exposes explicit inspect/preserve commands and a separate
read-only authenticated audit. It never deletes the active journal,
changes the marker, claims ownership, submits or cancels orders, or
authorizes automatic retry, release, or restart.

Use an independently retained exact plan, runtime inspection, migration
database identity, original epoch and session. The source launcher
requires every applicable flag once. The installed native route additionally
requires the selected binary digest. Only the migration database environment
variable is passed to local archive actions, and only that variable plus
the dedicated demo credentials to the archive-backed audit. The existing
runtime-only reconciliation and execution routes cannot receive the
migration database credential.

## Inspect and preserve

    umask 077
    run-testnet.sh --product binance-usdm-demo --source inspect-local-archive CONFIG.json \
      --confirm-product binance-usdm-demo --confirm-owner-sha256 OWNER_SHA \
      --confirm-runtime-db-sha256 RUNTIME_SHA --confirm-plan-sha256 PLAN_SHA \
      --confirm-migration-db-sha256 MIGRATION_SHA --confirm-epoch EPOCH \
      --confirm-session-id SESSION > /private/archive-candidate.stdout

Independently select the candidate's archive_sha256. Review the original
local inspection and the archive candidate before explicitly selecting
preserve-local-archive with the same flags plus
--confirm-archive-sha256 ARCHIVE_SHA --confirm-archive-write preserve-local-only.
Retain exact preservation stdout, its SHA-256, and observed exit status.
The writer refuses a preexisting row, an independently selected digest
mismatch, nonflat or pending journal, and changed original identity.
An ambiguous outcome requires independent inspection, never automatic retry.

## Read-only archive-backed history

Use audit-archived-flat with the same original confirmations and
--confirm-archive-sha256 ARCHIVE_SHA --confirm-inspection-sha256 INSPECTION_SHA.
The original runtime inspection bytes (including the native final newline)
must match the journal reconstructed from the migration-principal connection.
The original local archive must already exist and exactly match the current
complete journal. No exchange credentials are read before local admission.

A read-only audit guard holds the canonical exclusive advisory lock
throughout the paired history observations. At every guard checkpoint it
revalidates migration identity, exact schema and private archive privileges,
the stored archive bytes, exact current journal, and original owner marker.
The ordinary runtime role is not broadened, and a migration-backed audit
guard cannot enter terminal reconciliation. Failed or interrupted guard
verification permanently poisons that guard. The paired audit and final
settled-account validation retain their bounded scope. A successful report
contains the archive readback and nested paired audit; it is capped at 256 KiB.

## Offline review

Retain each exact private input and independent digest, plus observed exit
status for the inspection, preservation and archive-backed audit:

    python3 -B review_futures_demo_archived_audit.py \
      --product binance-usdm-demo --owner-sha256 OWNER_SHA \
      --runtime-database-sha256 RUNTIME_SHA --epoch EPOCH --session-id SESSION \
      --plan /private/plan.stdout --plan-sha256 PLAN_SHA \
      --inspection /private/inspection.stdout --inspection-sha256 INSPECTION_SHA \
      --inspection-exit-code 0 --archive-sha256 ARCHIVE_SHA \
      --preservation /private/preservation.stdout --preservation-sha256 PRESERVATION_SHA \
      --preservation-exit-code 0 --archived-audit /private/archived.stdout \
      --archived-audit-sha256 AUDIT_SHA --archived-audit-exit-code 0

The verifier reconstructs exact archive identity/counts, compares the
independently pinned preservation receipt with the later readback and
checks all nested paired-audit evidence, original inspection, and authority
denials. It cannot independently establish a database commit, actual
same-guard observation, exchange provenance, exclusive account use,
all-symbol conditional history completeness, or release eligibility.
A fresh, separately qualified finalization transaction and explicit
operator authorization remain necessary. No live account or production
database was used in tests.
