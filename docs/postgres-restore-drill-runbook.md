# PostgreSQL restore-and-restart drill

Operator checklist for the deployment drill still open on
[issue #268](https://github.com/LeafAI/apexes/issues/268). It prepares
the drill so it can run when an isolated restore environment exists.
Completing this page does not qualify production recovery, does not
authorize deletion, and does not close #268.

The blank fields live in
[the evidence template](postgres-restore-drill-evidence-template.md).
The field rules and the read-only checker are already specified under
[operator-set recovery objectives](relational-storage.md). Do not copy
those examples into a receipt. Their numbers are illustrative.

## What this drill is not

These commands create or review **synthetic** evidence. Their output
must not be transcribed into the deployment receipt, and it must not
be labeled production qualification:

- `scripts/qualify_postgres_pitr.py` and
  `scripts/verify_postgres_pitr_receipt.py` (disposable PITR)
- `scripts/qualify_postgres_backup.py` (synthetic OMS/EMS rows)
- `scripts/qualify_paired_recovery_evidence.py` and the CI receipt in
  [independent recovery evidence](independent-recovery-evidence.md)

`scripts/verify_postgres_recovery_objectives.py` only reviews pinned
files. It does not restore a database. Even a signed pass reports
`production_qualified=false`, `retention_authorized=false` and
`deletion_authorized=false`. If any copy of the result sets those
flags true, discard it.

Do not restore onto a production primary, a database that is still
serving orders, or any cluster whose connection string is the live
runtime URL.

## Environment and operator inputs

| Input | Rule |
|---|---|
| Restore target | A new, isolated PostgreSQL cluster. No shared volume with the writer that produced the backup. |
| Runtime principal | The restricted runtime role from [relational storage](relational-storage.md). Not a superuser and not the migration owner. |
| Deployment id | The identifier already used by the backup policy. One deployment per packet. |
| Objectives | Operator-approved `max_rpo_seconds`, `max_rto_seconds` and `max_evidence_age_days`. This repository has no default. |
| People | `policy.reviewer` is the approver. `receipt.reviewer` is the person who ran the drill. They may differ. |
| Exchange evidence | The same venue account that owns the journal being restored. Spot open-order and trade-history procedures are linked below. |
| Clock | One trusted UTC source for every timestamp. The checker's `--as-of` is that review instant, and it must be >= every receipt timestamp. |
| Files | Private directory, mode `0600`, outside Git and CI. Flat ASCII filenames only. |

Record the database identity digest from the restored cluster and pin
it independently before writing the receipt. The checker validates
digest syntax only. It does not prove the digest belongs to that
cluster.

## Backup selection

Select the base backup and WAL archive from the deployment's real
inventory, not from a CI artifact.

1. Review the private inventory with
   [backup retention review](backup-retention-review.md)
   (`scripts/backup_inventory.py`). Exit 2 refuses the packet. Exit 1
   means it is not ready; do not pick a pair from a not-ready plan.
2. Choose one fresh pair that the review retained. Do not choose a
   `manual_review_candidate`.
3. Recompute SHA-256 and byte size of that pair's PostgreSQL base
   backup and WAL archive on the isolated host. They must match the
   inventory. A mismatch is an abort, not a prompt to edit the
   inventory.
4. If the deployment policy also requires off-site retention, review
   that pair with the S3 Object Lock checker in
   [relational storage](relational-storage.md) before restore. A pass
   there still leaves `production_qualified` and `deletion_authorized`
   false and is not this drill.

ClickHouse capture is a separate qualifier
([ClickHouse recovery](clickhouse-recovery.md)). Do not put a
ClickHouse archive in the PostgreSQL receipt's `base_backup` or
`wal_archive` slots.

## Restore

On the isolated cluster only:

1. Record `recovery_started_at` when restore begins, before the base
   backup is extracted.
2. Restore that selected base backup and replay WAL to a named target
   that is inside the archived range. Do not promote early to make the
   clock look better.
3. Record `recovery_point_at` from the restored cluster: the commit
   time of the last transaction included at the chosen target. This is
   not `synthetic_restore_startup_ms` and not the time PostgreSQL
   began startup.
4. Confirm the cluster is not the production writer (different data
   directory, port, and role URL). Then stop. A running postmaster is
   not application recovery.

`incident_at` is the UTC instant the operator declared the incident
that this drill represents. For a planned drill, declare it explicitly
before restore and write it down; do not set it equal to
`recovery_started_at` in order to report a zero RTO.

RPO seconds are `incident_at - recovery_point_at`. RTO seconds are
`service_restored_at - incident_at`. Both are computed by the checker.
Do not pre-write "within policy" into the receipt. Timestamps must be
monotonic: `recovery_point_at <= incident_at <= recovery_started_at <= service_restored_at`.

## Application restart and verification

`service_restored_at` is the instant the engine is ready **and** the
account evidence below matched. PostgreSQL accepting connections is
earlier and does not count.

1. Start the supervisor and engine against the isolated runtime URL
   and the restricted role only. Record supervisor `started_at`,
   `engine_ready_at` and, when the session is stopped,
   `stopped_at`. The existing startup gates still apply
   ([RUNBOOK](RUNBOOK.md)): unknown or manual open orders refuse
   startup. Do not delete journal rows to get past a refusal.
2. Take a read-only coherent OMS/EMS/checkpoint snapshot of the
   restored database. The inspection rules and the refusal cases are
   in [coherent recovery](ems-coherent-recovery.md). The snapshot is
   not a restart token. Pending dispatch, a child with no OMS row, or
   a child with no exchange terminal evidence refuses the drill.
3. Bind that snapshot to venue evidence for the same account and
   instrument scope:
   [open-order reconciliation](account-open-order-reconciliation.md)
   and
   [trade-history reconciliation](account-trade-history-reconciliation.md).
   `is_exact()` on both is required before `account_reconciliation.matched`
   may be true. A timeout, a partial page, or a symbol that was not
   queried is not a match. Missing venue evidence stays unknown; do
   not mark the child terminal.
4. Fill the schema-v2 application-recovery attestation from those
   outputs. Each component `evidence` file is the retained report,
   hashed independently. `account_reconciliation.receipt_sha256` must
   equal that component file's `sha256`.
5. Stop the session. Do not leave the isolated engine trading.

`service_restored_at` has to fall inside the recorded supervisor
start and stop. If the checker disagrees with the timestamps, fix the
clock record. Do not edit a journal digest to force a pass.

## Review

Assemble the private artifact root exactly as
[relational storage](relational-storage.md) describes: base backup,
WAL archive, application-recovery JSON, and the four component
evidence files. Pin policy and receipt SHA-256 out of band, then run
`scripts/verify_postgres_recovery_objectives.py`. Optional Ed25519
approval uses a key that is not stored in the evidence directory.

| Exit | Meaning | Next step |
|---|---|---|
| 0 | Pinned evidence is inside the approved RPO, RTO and freshness limits. Flags stay false. | File the packet. Do not mark #268 done. |
| 1 | Well-formed evidence missed a limit. | Keep it as a failed measurement. Do not rewrite timestamps. |
| 2 | Evidence refused. | Stop. Do not publish a partial plan. |

Copy `measured` RPO and RTO from the checker output into the operator
record. Do not replace them with the policy maxima.

## Abort

Stop, keep the files already retained, and do not retry automatically
when any of these are true:

- The target is production, or the restore would replace a live data
  directory.
- The backup digest does not match the inventory, or the pair was
  synthetic or a `manual_review_candidate`.
- The runtime role is a superuser, the migration owner, or a generic
  `DATABASE_URL`.
- Startup was made to succeed by deleting orders, clearing a marker,
  or skipping account reconciliation.
- Venue evidence is from a different account, is incomplete, or
  `is_exact()` is false, and someone proposes to set `matched` true
  anyway.
- A timestamp was changed after the drill to meet `max_rpo_seconds`
  or `max_rto_seconds`.
- The result JSON has `production_qualified`, `retention_authorized`
  or `deletion_authorized` set true.

## After the drill

Store the packet with the deployment owner. Comment on #268 with the
drill id and the checker exit code, not with secrets, URLs, or the
receipt body. Leave #268 open until production recovery is actually
qualified under that issue's acceptance criteria. This runbook is not
that qualification.
