# Offline review of bounded Futures demo recovery receipts (#825)

The original recovery reviewer understands the known-order audit. The
income and order-history actions now emit nested, versioned receipts.
Review those receipts using the same independent selection and exact
private artifact bytes, without contacting the exchange or database.

## Inputs and selection

Use the original selected plan, original owner and runtime database
identity, epoch and session UUID. Supply an independently recorded
SHA-256 for the exact plan, inspection and complete audit stdout, and
the observed exit status of each native process. Keep these files
private. The audit may be one of three exact versions:

* `audit-recovery`: original known-order and account receipt, unchanged.
* `audit-recovery-income`: bounded account-wide income receipt embedding
  that known-order receipt.
* `audit-recovery-history`: bounded account-wide regular-order and
  selected-symbol trade/conditional-order receipt embedding the income
  and known-order receipts.

The outer digest is the audit selection for every scope. A nested
receipt digest is never substituted, and successful nested validation
does not override a refused outer receipt. No action is executed.

```sh
python3 -B scripts/review_futures_demo_recovery.py \
  --product binance-usdm-demo \
  --owner-sha256 REVIEWED_OWNER \
  --runtime-database-sha256 REVIEWED_RUNTIME \
  --epoch ORIGINAL_EPOCH --session-id ORIGINAL_UUID \
  --plan plan.stdout --plan-sha256 REVIEWED_PLAN \
  --inspection inspection.stdout --inspection-sha256 REVIEWED_INSPECTION \
  --inspection-exit-code 0 \
  --audit audit.stdout --audit-sha256 REVIEWED_OUTER_AUDIT \
  --audit-exit-code 0
```

The original known-order result remains v1. The nested scopes return
`apexes-futures-demo-recovery-review-v2`, with the exact action and a
`bounded_receipt_consistency` summary. The existing recovery bundle
capture and verification commands retain the outer bytes and
independently recompute this summary. Failed, missing or unusable
receipts do not produce a positive review.

## Income checks

Require the original durable startup wallet baseline and the embedded
known-order review, including its independently reconstructed remote
projection. Both reported read endpoints must be at or after the
baseline, in increasing (or equal) order and less than seven days
from that baseline. All retained trades and income rows must fit the
first interval, as the two observations were reported equal.

Construct the expected trade-and-income-type set from the committed
prefix and proposed suffix. Require a matching nonzero row for every
commission or realized PnL amount, while allowing the venue to omit
zero amounts. Reject foreign zero amounts, duplicate transactions
within their income type, duplicate trade/type pairs, unsupported
flows, invalid ordering, malformed values and full pages. Recompute
the totals in exact decimal arithmetic and match both the income
receipt and the original known-order projection.

## Order-history checks

Require the embedded income review and all three scope flags with
their exact documented values. Require the original baseline and
ordered observations no earlier than the completed income observation,
with a total window strictly less than 48 hours.

Reconcile every projected history order against its original durable
order and known-order receipt, preserving order and exact identities.
Require a terminal state, matching execution quantity and update time,
bounded creation and fill times, and exact ordered trade IDs for
both the committed prefix and proposed suffix. Reject foreign,
duplicate or missing orders/trades, inconsistent quantities and
full trade pages. A zero-fill cancellation remains representable.

## Authority boundary

All authority and completeness flags must remain false at every
nested level. These checks establish internal consistency of the
independently pinned artifacts, not their origin or the truth of the
reported repeated exchange observations. The retained receipt cannot
independently establish absence of foreign conditional orders on
other symbols, atomicity, or full venue history.

Neither a successful review nor a successful evidence bundle
authorizes writing the proposed suffix, changing the unresolved
marker, releasing ownership, executing orders, or restarting a
strategy. Authenticated demo qualification remains outstanding.
Do not use this workflow with mainnet credentials.

## Qualification

The existing recovery review and bundle CI suites run the new
fixtures. They exercise nested selection, strict types and schemas,
identity and authority mismatches, bounded observations, income
completeness per owned trade, order and trade reconciliation,
zero-fill cancellation, failed receipt retention and independent
bundle verification. No network, credentials or database are used
in the offline tests.
