# Exact read-only reservation observations

F04.03 local capital previously used the admission sum of recorded
transit, EMS parent and resting holds. Decimal checked addition can
round low-order digits without returning an error. The observation
would then report unreserved capital calculated from a rounded sum.

Use the shared bounded nonnegative exact accumulator for the read-only
observation, with normalization after the complete sum. This permits
an unrepresentable partial sum when the final amount is representable.
An invalid, negative, leveraged or unrepresentable hold leaves that
asset's local row unavailable; other valid assets remain independent.
A bounded intermediate overflow is conservatively unavailable.
An empty hold set with a known valid ledger balance is known zero.
Mixed/ambiguous scopes and missing balances retain prior refusal.

Native local_capital and pair-scoped capital use the same ledger-bound
row qualification. Drift freezes only qualified rows in its existing
capital.get lookup. Managed empty maps and unmanaged null remain
distinct; absent rows are null, never a synthesized zero.

Admission uses the identical legacy iterator order and checked-add
arithmetic as before. No changes to hold creation, release, reserve
accounting, matching, fills, settlement or admission. Exactness applies
to stored hold amounts, not a claim that their original calculation
was exact or that the venue allocated these funds. External actual
exchange qualification remains outstanding.
