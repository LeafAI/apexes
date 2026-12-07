# Same-guard paired flat recovery audit (#825)

This read-only operator qualifies an unresolved, already-flat terminal
journal as a candidate for further recovery. It is not a finalization
operation. The original owner, epoch, session, baseline, durable orders
and fills remain unchanged. No exchange order writes, lease claim,
owner release, strategy restart or automatic retry are permitted.

## Admission and authenticated observation

Select the original plan and unresolved inspection independently.
Use the dedicated Futures demo runtime and credentials, never a migration
role, Spot credentials or mainnet fallback:

    umask 077
    run-testnet.sh --product binance-usdm-demo --source audit-recovery-flat CONFIG.json \
      --confirm-product binance-usdm-demo --confirm-owner-sha256 OWNER_SHA \
      --confirm-runtime-db-sha256 RUNTIME_SHA --confirm-plan-sha256 PLAN_SHA \
      --confirm-epoch EPOCH --confirm-session-id SESSION > /private/paired.stdout

The canonical read-only exclusive guard first admits the original
unresolved marker, fully available immutable baseline, zero inventory,
no pending order, accepted terminal orders, and bounded journal size.
The account and configuration identity are verified before the first
authenticated observation. Two complete bounded history audits execute
under the same guard, including income, order, trade and settled account
observations. The second income observation must be strictly later than
the first full history observation. All observations other than end bounds
must agree. The final settled account must still be flat, with no isolated
wallet and all expected USDT available. The complete durable journal
is rechecked before output; any refusal or timeout yields no success
receipt. The whole operation is bounded to 510 seconds after admission.

The installed native route uses the same explicit action and confirmation
flags, with the existing independently selected binary hash. A successful
report is capped at 256 KiB. Larger evidence is refused rather than truncated.

## Offline review

Independently retain the original inspection and exact paired stdout SHA-256,
along with the two observed process exit statuses. From a trusted matching
installation run:

    python3 -B review_futures_demo_paired_audit.py \
      --product binance-usdm-demo --owner-sha256 OWNER_SHA \
      --runtime-database-sha256 RUNTIME_SHA --epoch EPOCH --session-id SESSION \
      --plan /private/plan.stdout --plan-sha256 PLAN_SHA \
      --inspection /private/inspection.stdout --inspection-sha256 INSPECTION_SHA \
      --inspection-exit-code 0 --paired-audit /private/paired.stdout \
      --paired-audit-sha256 PAIRED_SHA --paired-audit-exit-code 0

The reviewer reconstructs the two nested bounded history observations,
exact flat journal and wallet projection, chronology, and final account.
The nested hashes are derived from one outer stdout; they are **not**
independent process or post-attempt inspection evidence. The offline report
cannot prove the same lock was actually held or that stdout came from a
trusted native binary. Retain the original independent inputs privately.

The paired audit still has bounded ordinary history, selected-symbol
conditional history, and selected-symbol trade scope. It cannot establish
atomic exchange completeness, exclusive account use, other-symbol
conditional history completeness, or actual release eligibility. A dedicated
account and independently qualified fresh transactional finalization
remain required. Even flat empty-journal evidence does not establish
absence of external activity.
