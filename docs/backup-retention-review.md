# Offline paired backup retention review

This is a read-only planning aid for the PostgreSQL and ClickHouse
backup/retention gap tracked in #8 and #417. It does not perform backups,
restore a database, establish atomic consistency between databases,
enforce legal retention requirements, or authorize or execute deletion.
Use qualified operators and independently retained evidence.

## Input contract

The caller supplies a private, immutable directory containing actual
full backup artifacts and independently retained recovery receipts.
All artifact paths are flat ASCII filenames, not paths or URLs. The
caller must isolate this directory and its ancestors from untrusted
writers, and retain trusted policy and inventory SHA-256 digests
independently. Hashes are integrity bindings, not signatures or proof of
authenticity. Do not place real database backups or receipts in Git or CI.

Policy JSON has exactly the following fields:

| Field | Value |
|---|---|
| schema_version | Integer 1 |
| policy_id, deployment, reviewer | Opaque ASCII identifiers |
| min_pairs | 2–1000 distinct fresh restored pairs |
| min_age_days | 1–3650 days |
| max_latest_age_hours | 1–8760 hours |
| max_restore_age_days | 1–3650 days |
| max_pair_skew_seconds | 0–86400 seconds |
| holds | Explicit list of pair IDs to retain |

No production defaults are supplied. Establish these values with storage,
recovery, security and compliance owners. Legal holds and independent
retention obligations must be reflected before reviewing candidates.

Inventory JSON has exactly schema_version (integer 1), deployment (the
same identifier as the policy) and pairs (1–1000 entries). Each pair has
exactly id, postgres, clickhouse and restore_evidence. Both engine
entries have exactly kind ("full"), captured_at (UTC Unix seconds), file,
bytes and sha256. The restore_evidence entry has exactly file, bytes and
sha256. Each receipt file is a JSON object with exactly schema_version
(integer 1), deployment, pair_id, artifacts (map of postgres/clickhouse
to the exact artifact digests), restored_at (UTC Unix seconds), reviewer
and result ("passed"). Supply actual retained recovery evidence, not
invented passing records. A reviewer label is not authenticated.

The checker refuses malformed or duplicate JSON fields, repeated IDs,
paths, content digests or capture times, future or inconsistent
timestamps, excessive pair skew, unknown holds, missing files, wrong
sizes, symlinks and digest mismatches. It hashes files in bounded chunks,
rejects files changing during reads, and never extracts or executes
artifact content. The upper bounds are 4 MiB per metadata object and
1 TiB per artifact, not a recommended backup size or runtime SLA.

## Run

```sh
python3 scripts/backup_inventory.py \
  --policy private/policy.json --policy-sha256 "$EXPECTED_POLICY_SHA256" \
  --inventory private/inventory.json --inventory-sha256 "$EXPECTED_INVENTORY_SHA256" \
  --artifact-root private/backup-artifacts --as-of "$REVIEW_UTC_EPOCH"
```

The explicit as-of timestamp is the trusted review instant; the program
does not fetch a clock, discover inventory, or write files. Results are
deterministic for identical inputs. Keep the output private, since
identifiers and backup timing are included.

A fresh pair is one with an in-policy restore receipt. Readiness requires
at least min_pairs fresh pairs and a newest fresh pair whose oldest
component capture is within the freshness limit. On insufficient
readiness every pair is retained. Otherwise retain the newest min_pairs
fresh pairs, every explicit hold, every pair younger than the minimum
age, and every pair with stale restore evidence. Older remaining pairs
are manual_review_candidate only, never deletion instructions. All
results explicitly deny deletion authority and production qualification.
The exit codes are 0 for inventory ready, 1 for well-formed but not ready,
and 2 for refused evidence. Exit 2 does not emit a candidate plan.

## Qualification and remaining work

```sh
python3 -m unittest discover -s scripts -p test_backup_inventory.py -v
```

Synthetic tests cover deterministic decisions, holds, insufficient and
stale evidence, invalid metadata, duplicate generations, tampering,
symlinks, pinned hashes, sanitized errors and no writes. Production
backup capture and encryption, offsite/immutable storage, point-in-time
recovery, actual paired restore/reconciliation, capacity, RPO/RTO,
retention signoff and any deletion workflow remain separate open
qualification tasks. A captured-at skew check does not establish an
application-consistent recovery point.

## Evidence file identity hardening (#526)

The review pins the artifact directory descriptor and reads all flat names
relative to it. Artifacts, receipts and policy/inventory metadata must be
singly linked regular files. Symlink and nonblocking opens refuse unsafe
leaves before wrapping descriptors. Observed file metadata, named inode
and directory identity changes invalidate the review. The caller still
must keep the directory, its ancestors and all inputs immutable throughout
review: these checks do not constitute an atomic filesystem snapshot or
prevent a privileged writer changing a previously checked file. No
retention or deletion authority is introduced.

### Review-wide identity checks (#564)

Policy and inventory are separate UTF-8 JSON files. Both remain pinned
through the artifact scan and decision calculation. Observed metadata or
parent replacement/mutation refuses the review. Each reviewed artifact
and restore receipt is also checked again by named identity at the end of
the inventory scan, without a second full hash pass. Duplicate capture
timestamps for either individual engine cannot count as separate backup
generations, even when the pair minima differ. This is intentionally
conservative when capture timestamps are only second-resolution.
The directory and all inputs must still remain trusted and immutable;
there is no atomic cross-file snapshot, authenticated review or deletion
authority. Existing per-file bounds and manual review semantics remain.
