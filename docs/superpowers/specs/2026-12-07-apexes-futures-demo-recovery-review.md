# Independently review native Futures demo recovery evidence (#825)

The native read-only inspection and authenticated audit are separate actions.
A successful audit is not permission to recover a session, and the embedded
local snapshot alone is not an independently selected original inspection.

This source-side offline reviewer accepts the original reviewed plan stdout,
the separately retained successful original inspect-recovery stdout and the
successful audit-recovery stdout. Retain each exact file and record its
SHA-256 and both actual process exit statuses independently. Select the original
product, owner, runtime database, positive epoch and nonnil session before
review. All three input files must be private regular files owned by the
operator, without symlinks or additional hard links, and at most 256 KiB each.
Do not truncate large reports: retain them privately and stop if the local
review cannot admit the complete artifact.

For example, from the trusted source checkout, after the explicit read-only
actions documented in [authenticated recovery audit](2026-12-07-apexes-futures-demo-native-authenticated-audit.md):

    python3 -B scripts/review_futures_demo_recovery.py \
      --product binance-usdm-demo \
      --plan /private/original-plan.stdout --plan-sha256 ORIGINAL_PLAN_SHA256 \
      --inspection /private/original-inspection.stdout --inspection-sha256 INSPECTION_SHA256 \
      --audit /private/audit.stdout --audit-sha256 AUDIT_SHA256 \
      --owner-sha256 ORIGINAL_OWNER_SHA256 \
      --runtime-database-sha256 ORIGINAL_RUNTIME_SHA256 \
      --epoch ORIGINAL_EPOCH --session-id ORIGINAL_SESSION_UUID \
      --inspection-exit-code OBSERVED_INSPECTION_EXIT \
      --audit-exit-code OBSERVED_AUDIT_EXIT

The reviewer rejects different or stale identities, any change to the embedded
local snapshot (including JSON types), nonzero observed status, duplicate JSON
keys, unsupported versions or fields, unexpected authority flags, out-of-bound
history and nonterminal known remote orders. It independently projects the
ordered durable prefix and uncommitted suffix using exact decimal arithmetic,
checks side and reduce-only scope, known order identity, fill chronology and
quantities, reported totals and the observed position. When the original
startup baseline exists, it checks the wallet arithmetic; a missing baseline
never becomes wallet verification. The output binds the selected input digests
without duplicating sensitive orders or balances.

This tool does not contact the venue or database, read credentials, verify
exchange provenance or independently prove complete account history, write a
fill, reserve or release ownership, or authorize resume. Synthetic regression
tests establish local consistency only. Positive authenticated demo
qualification and a separately qualified finalization procedure remain
outstanding. A refusal requires preserving the original evidence; never retry
the authenticated action automatically. Keep all original evidence and review
results private.
