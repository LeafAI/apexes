# 10.3 — Selected paired recovery capture coverage

Refs #273. The offline backup inventory and retention review verifies
selected paired PostgreSQL/ClickHouse full backup bytes, declared
capture times and digest-bound restore receipts. This separate,
read-only review adds explicit recovery-point capture-age coverage.
It does not change retention decisions or operate a database.

## Select the review

Use the existing policy, inventory and private immutable artifact
directory described in docs/backup-retention-review.md. Independently
retain their trusted metadata digests. Select the review instant and
window start as UTC Unix seconds, and an explicit maximum capture age
in seconds. No production threshold is supplied by default. The
window is nonempty and at most 3650 days; the age limit is positive
and at most 3650 days. Existing inventory bounds and regular-file,
digest, unique capture, skew and receipt checks apply.

```sh
python3 -B scripts/review_recovery_coverage.py \
  --policy private/policy.json --policy-sha256 SELECTED_POLICY_SHA256 \
  --inventory private/inventory.json --inventory-sha256 SELECTED_INVENTORY_SHA256 \
  --artifact-root private/backup-artifacts --as-of REVIEW_EPOCH \
  --window-start START_EPOCH --maximum-capture-age-seconds AGE_LIMIT
```

Inputs must remain immutable in a trusted private directory, including
its ancestors. The program only reads selected metadata and files.
A malformed or changed artifact, excessive capture skew or invalid
receipt refuses the entire review. It never extracts or executes a
backup. Existing file-size bounds are not a runtime or throughput SLA.

## Coverage calculation

Use the earlier declared capture time of each validated full pair.
The closest pair at or before window start is the anchor; a missing
anchor creates unknown coverage until the first subsequent capture.
For each segment ending at the next capture or the review instant,
measure age from the previous capture. Time after the selected age
limit is overdue. Exactly meeting the limit is permitted, but a
capture at review time cannot retroactively repair an earlier gap.
Durations measure elapsed seconds, and the maximum known age includes
the left limit before the next capture. Covered, missing predecessor,
and overdue durations sum to the window length.

Evaluate all validated pairs and, separately, pairs whose declared
restore receipts are fresh **at the review instant** under the
existing policy. The latter is not evidence that a restore was
available or completed at the historical capture instant. Distinguish
the two evaluations; do not impute unknown age as zero. Report latest
age, missing predecessor duration, maximum known age, exact aggregate
violation counts, first 64 violating segments and the worst uncovered
segment (earliest on ties). The omitted count is explicit. Coverage
thresholds require an anchor and no missing or overdue duration.

Combined review thresholds require the existing retention inventory
readiness and fresh-restore capture coverage. The supplied threshold
is a review assumption, not a policy amendment or an actual RPO.
Exit 0 indicates selected thresholds met, exit 1 a valid report with
thresholds unmet, and exit 2 a refusal without a positive receipt.

## Verification

```sh
python3 -B -W error::ResourceWarning -m unittest discover -s scripts -p test_review_recovery_coverage.py -v
python3 -B -W error::ResourceWarning -m unittest discover -s scripts -p test_backup_inventory.py -v
```

Sixteen new synthetic regressions include exact boundary arithmetic,
unknown and overdue duration separation, a per-second independent
oracle, maximum inventory cardinality, stale restore filtering,
selected artifact and receipt mismatch refusal, and deterministic CLI
exit behavior. Existing inventory tests remain unchanged.

Capture timestamps are proxies, not atomic cross-engine recovery
positions or evidence of transaction-level recovery. No point-in-time
restore, RPO/RTO, failover, actual production availability or deletion
authority is established. Issue #273 remains in progress.
