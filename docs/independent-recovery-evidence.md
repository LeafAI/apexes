# Independent synthetic database recovery evidence

Issue #443 extends the synthetic qualification in #421 and #434 and the
retention-policy work in #417. The required CI Checks job now binds the
independently produced PostgreSQL and ClickHouse receipts after lint, test
and Docker have all succeeded. It downloads named artifacts from the
same workflow run; it never downloads artifacts from another run or
uses production credentials, databases, or backup files.

Both receipts must have the exact expected fields, table row counts,
positive qualification flags and schema digests recomputed from the
checked-out source. The gate validates SHA-256 syntax for backup/archive
and row digests, checks ClickHouse archive limits and version, rejects
unknown fields, duplicate JSON keys, missing or oversized files and
symlinks, and hashes the exact receipt bytes. The combined receipt records
both receipt digests, backup/archive digests, CI run ID and checkout SHA.
The artifact is retained for 30 days. On a partial CI rerun, a successful
upstream job may supply its receipt from an earlier attempt of the same
run and commit; a rerun of a producer replaces its run-scoped artifact.

For local validation with actual synthetic receipts from the same run:

```sh
python3 -m unittest discover -s scripts -p test_qualify_paired_recovery_evidence.py -v
python3 scripts/qualify_paired_recovery_evidence.py \
  --postgres /private/synthetic-postgres-recovery.json \
  --clickhouse /private/synthetic-clickhouse-recovery.json \
  --run-id "$GITHUB_RUN_ID" --commit "$GITHUB_SHA"
```

The input directory and ancestors must be protected against untrusted
writers. The caller-provided run ID and SHA are labels locally; in CI,
the current-run artifact download and checked-out source establish the
scope. The output is not a signature, independent verification of backup
bytes, a synchronized capture, an application-consistent paired restore,
production qualification, or a retention/deletion authorization. It does
not use the passing receipt schema accepted by `backup_inventory.py`.
Actual paired restore and application reconciliation, encrypted offsite
storage, RPO/RTO and production signoff remain open.

## Receipt file identity hardening (#551)

The combiner opens each receipt relative to a pinned parent descriptor,
refuses nonregular and multiply linked leaves, and compares the opened
file and named file identities before and after bounded reads. It also
refuses observed parent directory replacement and noninteger/nonfinite
JSON numbers. Trusted, immutable input directories and ancestors remain
required throughout the review. These checks are not an atomic snapshot
across both receipts, authentication or a defense against privileged
writers. The same-workflow-run CI binding remains unchanged.

## Combined review lifetime (#567)

The two distinct receipt paths, opened leaves and immediate parents remain
pinned until both validations and combined receipt construction finish.
The final identity checks detect observed late mutation and replacement,
including a replacement with identical bytes. The same-run CI provenance
and receipt fields remain unchanged. Keep inputs and ancestors trusted
and immutable: this is not an atomic snapshot or proof of authenticity,
physical recovery or retention authority.
