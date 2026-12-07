# Independent flat-journal readiness candidate (#825)

This offline review selects a **candidate for further authenticated
finalization**, never an ownership-release authorization. It works on an
original unresolved owner whose complete durable journal already has no
pending order and projects zero position. Neither terminal journal
reconciliation nor a flat projection permits claiming another epoch.
No credentials, exchange requests, database writes, lease acquisition,
new orders or automated retries are performed by this tool.

## Collect two original-owner observations

Use the same independently selected product, plan, owner, runtime
database, epoch and session for both inspect-recovery and
audit-recovery-history observations. Retain exact native stdout, exit
status and independently calculated SHA-256 of each file. Both
history audits cover the same immutable startup baseline; the second
audit's first income observation end must be strictly later than the
first audit's final order-history observation end. Do not reuse or
artificially extend an old receipt. The journal must be byte-identical
between the two independent inspections.

The candidate requires full bounded history (not just known-order or
income evidence), exact arithmetic and journal storage precision,
no pending order or missing fill suffix, all journal orders terminal,
flat position and zero isolated wallet, and available USDT equal to
expected and observed wallet. The original startup wallet must also
have been fully available. All nested evidence must agree exactly
except the four observation end bounds. Any change requires a fresh
review rather than approximation. The empty-journal case is reported
separately; it does not establish that no external trading occurred.

## Offline review

    umask 077
    python3 -B review_futures_demo_flat_readiness.py review \
      --product binance-usdm-demo --owner-sha256 OWNER_SHA \
      --runtime-database-sha256 RUNTIME_SHA --epoch EPOCH --session-id SESSION \
      --plan /private/plan.stdout --plan-sha256 PLAN_SHA \
      --inspection /private/inspection.stdout --inspection-sha256 INSPECTION_SHA \
      --audit /private/history.stdout --audit-sha256 HISTORY_SHA \
      --inspection-exit-code 0 --audit-exit-code 0 \
      --repeat-inspection /private/repeat-inspection.stdout \
      --repeat-inspection-sha256 REPEAT_INSPECTION_SHA --repeat-inspection-exit-code 0 \
      --repeat-audit /private/repeat-history.stdout \
      --repeat-audit-sha256 REPEAT_HISTORY_SHA --repeat-audit-exit-code 0 \
      > /private/readiness.json

Retain the exact readiness SHA independently. Use the same selections
with the verify action and add --readiness /private/readiness.json
--readiness-sha256 READINESS_SHA. Verification reconstructs the entire
report and compares exact bytes. Reported projections and hashes are
sensitive and should be retained privately.

To retain a private bundle instead, use capture with the same inputs
and --output /private/NEW_BUNDLE. The tool refuses an existing output
directory, writes exact input bytes and canonical readiness.json,
and writes a manifest last. Keep the returned readiness and manifest
hashes independently. Use verify-bundle with --bundle /private/NEW_BUNDLE,
--readiness-sha256 and --manifest-sha256 plus all original selection
hashes, exit codes and identity confirmations (omit the five input
path flags). The exact member set, file permissions, input hashes
and reconstructed report and manifest must all match. Never overwrite
or adopt an incomplete bundle.

## Remaining limitations

A passing result only establishes consistency of selected local
evidence. It does not independently verify exchange provenance, actual
database state, atomic snapshots, exclusive account use or all-symbol
conditional history. Bounded history windows cannot prove completeness
beyond their scope. The owner must remain execution_unresolved. Fresh
authenticated evidence under the original exclusive lock and a separately
qualified transactional release protocol are required before finalization.
No release protocol is provided by this increment. Never retry an
uncertain reconciliation automatically.
