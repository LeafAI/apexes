# F04.04 — Selected completed-replay intent window

Refs #254. The existing lifecycle archive reviewer summarizes final
local associations for a completed replay. An optional ordinal window
now makes those associations inspectable per selected intent without
exporting row-level order or fill IDs or financial values.

## Selection

```sh
review-lifecycle-archive report.json REPORT_SHA256 archive.json ARCHIVE_SHA256 \
  --intent-window 1 32
```

The four-argument aggregate review remains unchanged. Both modes
require independently selected SHA-256 digests of the exact files,
using the existing 64 MiB limit per file, initial regular-file checks
and canonical report/archive verification. Inputs must be immutable
in a trusted controlled directory. The new Rust API is
lifecycle_archive::review_intent_window.

The inclusive ordinal range must begin at one or later, end no
later than the archive's last ordinal, and include at most 128
ordinals. The range is explicit, never inferred from report fills.
Each selected ordinal has one row even when no final association
is recorded. A missing final record does not establish a refusal,
a failed attempt, a dropped callback or a missing execution.

## Counts

Each row counts known direct order records, parent records and child
order records linked through the recorded parent intent. Distinct
direct/child orders with at least one report fill are counted
separately from the number of report executions. Multiple executions
for the same order count once as a filled order and once per fill
as executions. A record without a reported fill is not necessarily
a working order or an unfilled terminal order.

Each report fill is classified exactly once: selected direct intent,
selected child intent, known intent outside the window, direct
unavailable intent, child unavailable intent, child unavailable
owner, or unrecorded order. Child records take precedence, including
unknown child ownership. Unknown associations are not assigned to a
selected ordinal. The full report fill counts reconcile even when
only part of the ordinal space is selected.

Parent progress is independently classified as available, recorded
unavailable, unrecorded or ambiguous. These counts reconcile to the
parent records for each row. No quantities are inferred from absent
progress. The selected report is not sorted or replayed to fabricate
earlier transitions. Rows are ordered by increasing ordinal; grouping
uses sorted archive lookups and a set of selected filled order IDs.
Memory scales with validated evidence and selected filled orders,
not the largest intent ordinal. Output cardinality is bounded by the
window. The existing file bounds are not a latency or memory SLA.

## Verification

```sh
cargo test --locked -p apexes-backtest --lib lifecycle_archive::review::intent
cargo test --locked -p apexes-backtest --test risk_integration
```

Eight unit tests cover direct and parent attribution, repeated fills,
unknown child precedence, unavailable parent progress, empty reports,
bounded windows near u64::MAX, independent selection refusal and
limited receipt disclosure. The completed replay integration test
also invokes the actual CLI on its retained archive, checks two
window selections and refusal cases, deterministic output and
unchanged inputs.

The receipt proves only the selected bytes and the validated final
local associations. It does not reconstruct submission or callback
history, establish durable callback delivery, independently verify
provenance, or authorize recovery/deployment. #254 remains in
progress.
