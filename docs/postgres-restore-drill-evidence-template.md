# Restore-and-restart evidence template

Blank form for the drill in
[postgres-restore-drill-runbook.md](postgres-restore-drill-runbook.md).
Copy this page into the private evidence directory and replace every
`<...>` field from the isolated drill. Do not commit the filled copy.

This template is not a receipt. The placeholders are not valid
digests, and `outcome` is not `passed`. Do not run
`scripts/verify_postgres_recovery_objectives.py` on an unfilled copy.

Do not paste output from `qualify_postgres_pitr.py`,
`qualify_postgres_backup.py`, `qualify_paired_recovery_evidence.py`,
or the illustrative JSON in
[relational storage](relational-storage.md). Those records are
synthetic or examples. They cannot become production qualification
by changing `outcome` to `passed`.

Do not add `production_qualified`, `retention_authorized` or
`deletion_authorized` to either JSON object. The checker forces all
three false on its own result. A packet that sets any of them true
is rejected for this drill and is not a sign-off.

## Policy

`schema_version` stays `1`. Limits are the approved deployment
objectives, not a hope that the drill was fast enough. `reviewer` is
the approver named in the external trust record.

```json
{
  "schema_version": 1,
  "policy_id": "<approved policy id>",
  "deployment": "<deployment id>",
  "reviewer": "<policy approver>",
  "max_rpo_seconds": "<approved max RPO seconds>",
  "max_rto_seconds": "<approved max RTO seconds>",
  "max_evidence_age_days": "<approved max evidence age days>"
}
```

The three limits are JSON numbers in the filled file, not strings.
They are quoted here so this skeleton cannot be mistaken for a policy.

## Receipt

Use schema version `2` for this drill. Version 1 leaves
`application_recovery_verified=false` and does not satisfy the
application restart.

`reviewer` is the operator who ran the drill. Timestamps are UTC Unix
seconds from the trusted clock:

| Field | When it is recorded |
|---|---|
| `recovery_point_at` | Commit time of the last transaction included at the WAL target. |
| `incident_at` | Instant the incident or planned drill was declared. |
| `recovery_started_at` | Instant isolated restore began, before extract. |
| `service_restored_at` | Instant the engine was ready and venue reconciliation matched. |

RPO is `incident_at - recovery_point_at`. RTO is
`service_restored_at - incident_at`. Leave both unstated in the
receipt; the checker computes them.

```json
{
  "schema_version": 2,
  "deployment": "<same deployment id as the policy>",
  "drill_id": "<drill id>",
  "reviewer": "<drill operator>",
  "outcome": "<passed only after every step below succeeded>",
  "incident_at": "<utc unix seconds>",
  "recovery_point_at": "<utc unix seconds>",
  "recovery_started_at": "<utc unix seconds>",
  "service_restored_at": "<utc unix seconds>",
  "database_identity_sha256": "<sha256 of the restored database identity evidence>",
  "artifacts": {
    "base_backup": {
      "file": "<flat filename>",
      "bytes": "<size>",
      "sha256": "<sha256 recomputed on the isolated host>"
    },
    "wal_archive": {
      "file": "<flat filename>",
      "bytes": "<size>",
      "sha256": "<sha256 recomputed on the isolated host>"
    },
    "application_recovery": {
      "file": "<flat filename of the attestation below>",
      "bytes": "<size>",
      "sha256": "<sha256 of that file>"
    }
  }
}
```

## Application-recovery attestation

This file is schema version `1`, inside the receipt's
`application_recovery` artifact. `outcome` on every component is
`passed` only when that component's evidence file says so. Hashes are
64 lowercase hex characters computed from the retained files.
`account_reconciliation.receipt_sha256` equals that component's
`evidence.sha256`.

```json
{
  "schema_version": 1,
  "deployment": "<same deployment id>",
  "drill_id": "<same drill id>",
  "database_identity_sha256": "<same database identity digest>",
  "outcome": "<passed only if supervisor, oms, ems, checkpoint and account all passed>",
  "supervisor": {
    "session_id": "<session id>",
    "started_at": "<utc unix seconds>",
    "engine_ready_at": "<utc unix seconds>",
    "stopped_at": "<utc unix seconds>",
    "outcome": "<passed or refused>"
  },
  "oms": {
    "journal_sequence": "<sequence from the coherent snapshot>",
    "journal_sha256": "<digest from the coherent snapshot>",
    "replay_outcome": "<passed or refused>",
    "evidence": {
      "file": "<flat filename>",
      "bytes": "<size>",
      "sha256": "<sha256>"
    }
  },
  "ems": {
    "journal_sequence": "<sequence from the coherent snapshot>",
    "journal_sha256": "<digest from the coherent snapshot>",
    "replay_outcome": "<passed or refused>",
    "evidence": {
      "file": "<flat filename>",
      "bytes": "<size>",
      "sha256": "<sha256>"
    }
  },
  "checkpoint": {
    "owner": "<checkpoint owner>",
    "epoch": "<epoch>",
    "sequence": "<sequence>",
    "sha256": "<checkpoint digest>",
    "restore_outcome": "<passed or refused>",
    "evidence": {
      "file": "<flat filename>",
      "bytes": "<size>",
      "sha256": "<sha256>"
    }
  },
  "account_reconciliation": {
    "account": "<venue account label, not a secret>",
    "sequence": "<reconciliation sequence>",
    "receipt_sha256": "<same digest as evidence.sha256 below>",
    "complete": "<true only for a complete venue read>",
    "matched": "<true only when open-order and trade-history is_exact>",
    "outcome": "<passed or refused>",
    "evidence": {
      "file": "<flat filename>",
      "bytes": "<size>",
      "sha256": "<sha256>"
    }
  }
}
```

Boolean and numeric fields are real JSON booleans and numbers in the
filled file. They are quoted here on purpose.

## Operator attestation (kept beside the packet, not inside it)

The checker rejects unknown JSON fields, so this list stays in the
operator note. It is not fed to the verifier.

- The restore target was an isolated cluster, not production.
- Backup bytes were recomputed and matched the inventory.
- No synthetic qualifier output was copied into the receipt.
- Venue reconciliation used the journal's own account.
- Checker exit code: `<0, 1 or 2>`.
- Checker `production_qualified`: `false`.
- Checker `deletion_authorized`: `false`.
- Measured RPO seconds: `<from checker>`.
- Measured RTO seconds: `<from checker>`.

If the checker output does not show those two flags false, do not
file the packet.
