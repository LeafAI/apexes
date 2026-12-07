# Private terminal reconciliation attempt custody (#825)

The terminal reconciliation operator can commit a journal-only transition
before its stdout is safely retained. An interrupted process, lost receipt,
nonzero exit, or matching subsequent snapshot does not prove that retrying
or releasing the original owner is safe. Preserve independent evidence.

## Retain the exact attempt

Preserve the independently selected original plan, inspection and full
history audit with their original SHA-256 values and observed zero exit
statuses. The custody tool replays their offline selection and refuses
ineligible original evidence before creating a bundle.

Independently retain the exact reconciliation stdout (even if empty, partial,
or malformed), its SHA-256 and the observed exit status. Use
`--receipt-missing` only when there is no file, and
`--receipt-exit-unknown` if the process outcome was not observed. Never
invent a zero exit status. After the process has ended, inspect the original
owner independently with the same pinned plan and runtime identity. Retain
that exact stdout, SHA-256 and observed status as well, even when unusable.

    umask 077
    python3 -B bundle_futures_demo_terminal.py capture \
      --product binance-usdm-demo --plan /private/plan.stdout --plan-sha256 PLAN_SHA \
      --inspection /private/inspection.stdout --inspection-sha256 INSPECTION_SHA \
      --audit /private/history.stdout --audit-sha256 HISTORY_SHA \
      --owner-sha256 OWNER_SHA --runtime-database-sha256 RUNTIME_SHA \
      --epoch EPOCH --session-id SESSION --inspection-exit-code 0 --audit-exit-code 0 \
      --receipt /private/reconciliation.stdout --receipt-sha256 RECEIPT_SHA \
      --receipt-exit-code OBSERVED_CODE \
      --post-inspection /private/post-inspection.stdout --post-inspection-sha256 POST_SHA \
      --post-inspection-exit-code POST_CODE --output /private/new-custody-directory

For missing post-inspection stdout use `--post-inspection-missing` and
supply either its observed exit code or `--post-inspection-exit-unknown`.
The optional receipt and post-inspection presence/status selections are
independent. A zero-byte output is a present file with its own digest.

The bundle uses a new private directory and exclusive private files; the
canonical manifest is written last. An interrupted capture is incomplete
and must not be adopted or overwritten. Independently retain the resulting
manifest SHA. To verify, use `verify --bundle DIRECTORY --manifest-sha256
MANIFEST_SHA` with the same independent input digests, observed statuses,
presence flags, and owner/epoch/session confirmations, omitting input paths
and output. Verification reconstructs the manifest and rejects extra,
missing, nonprivate, hard-linked or symbolic-link members.

## Interpret conservatively

- Consistent receipt and exact matching post-inspection: local agreement,
  not independent proof of database commit or exchange provenance.
- Consistent receipt but missing or unusable post-inspection: further
  original-owner inspection required.
- Consistent receipt and a different post-inspection: disagreement,
  including a differing generated fill identity even if amounts agree.
- Missing, interrupted, failed or unusable receipt with the selected
  terminal projection observed: receipt unverified; no commit claim.
- Original snapshot observed with an unverified receipt: no proof that an
  attempt did not commit or that retrying is authorized.
- Otherwise the outcome remains unresolved.

Every classification forbids automatic retry, ownership release and
strategy resumption. This tool only reads local files and never contacts
a database or exchange. Both native distribution architectures include it.
Authenticated venue qualification, operational custody and explicit
ownership finalization remain separate outstanding milestones.
