# Independently confirmed terminal journal operator (#825)

The explicit `reconcile-terminal` action writes the original pending order's
terminal state and exact missing durable fills only. It never places or
cancels exchange orders, releases ownership, claims another epoch, or resumes
a strategy. Existing read-only audit commands retain their original authority.
Do not invoke this action on an account used by another trader or process.

## Independent selection

Retain the original canonical native plan, unresolved inspection and full
authenticated history audit stdout in private files; independently retain each
exact SHA-256 and observed process exit status. Run the offline rehearsal
and then the installed or trusted-source review tool:

    umask 077
    python3 -B review_futures_demo_terminal.py select \
      --product binance-usdm-demo --plan /private/plan.stdout --plan-sha256 PLAN_SHA \
      --inspection /private/inspection.stdout --inspection-sha256 INSPECTION_SHA \
      --audit /private/history.stdout --audit-sha256 HISTORY_SHA \
      --owner-sha256 OWNER_SHA --runtime-database-sha256 RUNTIME_SHA \
      --epoch EPOCH --session-id SESSION --inspection-exit-code 0 --audit-exit-code 0

The selector checks the exact original bytes and reconstructs the rehearsal,
refusing missing baseline, absent pending order or narrower audit. Review its
hypothetical projection. Retain the original inspection SHA, pending client
UUID, history selection SHA and latest original history end bound independently.
This offline result is **not** a write authorization.

The stable history selection covers the complete outer history receipt,
excluding only first and second end bounds from its income and order-history
observations. Canonical UTF-8 JSON uses recursively sorted keys, compact
separators, and no trailing newline; the domain/version is
`apexes-futures-demo-terminal-selection-v1`. All other fields, including
available wallet, exact local prefix and decimal strings, must agree. A
legitimate change (including available wallet) requires a new selection.
No numeric or textual approximation is allowed.

## Explicit journal-only write

After independent review, use the exact selected product/configuration,
owner, runtime and plan digests and original epoch/session:

    run-testnet.sh --product binance-usdm-demo --source reconcile-terminal CONFIG.json \
      --confirm-product binance-usdm-demo --confirm-owner-sha256 OWNER_SHA \
      --confirm-runtime-db-sha256 RUNTIME_SHA --confirm-plan-sha256 PLAN_SHA \
      --confirm-epoch EPOCH --confirm-session-id SESSION \
      --confirm-pending-order CLIENT_UUID --confirm-inspection-sha256 INSPECTION_SHA \
      --confirm-history-selection-sha256 SELECTION_SHA \
      --confirm-history-not-before-ms LATEST_HISTORY_END_MS \
      --confirm-journal-write reconcile-terminal-only > /private/reconciliation.stdout

Alternatively select the private native installation and independent binary
SHA via the existing native launcher. Only the dedicated demo runtime URL
and demo credentials are forwarded; no Spot, migration or mainnet fallback.
The operator checks the original journal hash before reading credentials,
runs the fresh full authenticated audit under the same canonical exclusive
lock, compares the selected evidence before mutation, and requires the fresh
audit to start no earlier than the original history end. The single-use
transaction then rechecks the original journal and committed readback.
The owner remains unresolved, even if flat.

## Receipt and failures

A successful native receipt embeds the fresh read-only history and committed
inspection. Retain its exact SHA and exit status independently. Run the same
offline selection command with `verify` instead of `select` and add
`--receipt /private/reconciliation.stdout --receipt-sha256 RECEIPT_SHA
--receipt-exit-code 0`. It verifies the fresh selection, original baseline
and historical rows, pending terminal transition, exact prefix and appended
trade evidence, uniqueness of new fill identities and final arithmetic.
It cannot independently establish database commit, authentic provenance,
atomic exchange completeness or permission to release/restart.

On a failed or interrupted process, missing output, uncertain commit or
receipt failure, do not automatically retry; inspect the original owner
and journal independently. A report may be lost after a successful commit.
A subsequent invocation cannot reuse the old pending journal selection.
Authenticated venue qualification, operational receipt retention and
ownership release/finalization remain separate outstanding milestones.
