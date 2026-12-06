# Retain independently pinned Futures demo recovery evidence (#825)

Use the original plan, original owner, runtime database, epoch and session
from the unresolved run. Preserve the separately selected inspection and
audit stdout, including empty or unusable files, together with the actually
observed exit status of each action. Do not make another exchange request
merely to obtain a successful receipt. Keep any original evidence private.

The recovery bundle tool is an offline companion to the
[recovery reviewer](2026-12-07-apexes-futures-demo-recovery-review.md). From
the trusted source checkout or the matching, pinned native installation:

    python3 -B bundle_futures_demo_recovery.py capture \
      --output /private/new-recovery-bundle \
      --product binance-usdm-demo \
      --plan /private/plan.stdout --plan-sha256 PLAN_SHA256 \
      --owner-sha256 ORIGINAL_OWNER_SHA256 \
      --runtime-database-sha256 ORIGINAL_RUNTIME_SHA256 \
      --epoch ORIGINAL_EPOCH --session-id ORIGINAL_SESSION_UUID \
      --inspection /private/inspection.stdout --inspection-sha256 INSPECTION_SHA256 \
      --inspection-exit-code INSPECTION_STATUS \
      --audit /private/audit.stdout --audit-sha256 AUDIT_SHA256 \
      --audit-exit-code AUDIT_STATUS

When no stdout file exists for one of the actions, use the corresponding
`--inspection-missing` or `--audit-missing` instead of its path and digest.
Still supply its independently recorded exit status. An empty file is not
missing: retain and pin its exact bytes. Files must be owned by the operator,
private, regular, unlinked and within the 256 KiB bound.

Capture refuses an existing destination. A new private directory retains
the original plan and all selected receipts before the canonical manifest
is written as a completion marker. Record the resulting manifest SHA-256
outside the bundle. An interrupted directory must not be adopted or
treated as a completed bundle.

Independently verify using the same original identity, plan and receipt
digests, receipt-presence selections and observed exit statuses:

    python3 -B bundle_futures_demo_recovery.py verify \
      --bundle /private/new-recovery-bundle --manifest-sha256 MANIFEST_SHA256 \
      --product binance-usdm-demo --plan-sha256 PLAN_SHA256 \
      --owner-sha256 ORIGINAL_OWNER_SHA256 \
      --runtime-database-sha256 ORIGINAL_RUNTIME_SHA256 \
      --epoch ORIGINAL_EPOCH --session-id ORIGINAL_SESSION_UUID \
      --inspection-sha256 INSPECTION_SHA256 --inspection-exit-code INSPECTION_STATUS \
      --audit-sha256 AUDIT_SHA256 --audit-exit-code AUDIT_STATUS

Verification reconstructs the canonical manifest from those independent
pins, not from claims in the retained manifest. It rejects missing or
additional members, digest drift, private-file violations, changed run
selection and inconsistent manifest claims. The output distinguishes missing,
failed, unusable and locally consistent evidence. A successful capture or
verify means only that the selected evidence was retained or rechecked.

Both recovery tools are included in the candidate-specific native support
allowlist and macOS archive. Use the trusted installer from the same
candidate as the archive; older allowlists intentionally refuse the expanded
member set. The synthetic offline tests do not establish authenticated
exchange provenance, completeness, owner release, finalization or restart
authority. An authorized operator must inspect the original owner before
any further action; automatic retries and strategy resume remain refused.
