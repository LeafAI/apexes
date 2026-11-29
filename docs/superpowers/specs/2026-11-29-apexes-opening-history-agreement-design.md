# F04.05 — Mutual opening-history agreement

## Contract

A successor opening history may independently qualify its seed
and exactly reproduce the prior acknowledged capture yet contradict
an earlier supplied opening history outside that capture. Fresh
qualification must also compare the two independently qualified
opening histories. Reuse the exact cursor/record intersection
comparator, comparing the maximal common ordinal range, including
exclusive anchor and every canonical serialized observation. Bound
the inputs by the existing opening-history receipt limits. Require
exact boundary-only anchors and consistent chronology for disjoint
ranges. Do not infer observations in gaps or claim history completeness.

Return an optional detached OpeningHistoryAgreement for the adjacent
pair when it shares nonempty observations, binding both independently
selected opening-history, opening-mark and execution digests, exact
exclusive predecessor and inclusive through cursors, count and
canonical observation commitment. A boundary-only or genuinely
disjoint pair yields no observation agreement row. Keep these rows
separate from OpeningHistoryOverlap, whose source is an acknowledged
coherent capture. Agreement of supplied histories does not establish
authoritative market source provenance.

For a sequence of 3–16 independently preserved flat Spot runs,
freshly qualify each original selected adjacent link, then compare
each earlier opening history with every later opening history.
Return nonempty agreements in deterministic earlier-run then
later-run order. Preserve the existing independently inspected
capture-overlap and global execution identity checks. Existing
durable receipt formats remain unchanged; fresh qualification
strengthens their continuity gate. No runtime restoration or
new startup claim is authorized.

## Evidence

Extend the managed three-run fixture with an obsolete BTC mark at
ordinal 8, superseded before opening valuation. The middle opening
history starts at cursor 8 and excludes that mark; the third
independently selected opening history includes it. Positive
qualification returns three agreement rows with counts 2, 3 and 7,
while the three acknowledged capture overlap rows remain five
observations each. Verify both independently selected mark and
execution references and exact earlier through cursors.

An alternate adjacent successor includes a changed obsolete mark
while maintaining opening valuation and independently qualified
complete risk witnesses. Refuse the successor and its receipt.
An alternate third run changes the omitted mark; both adjacent links
qualify independently but complete sequence inspection and receipt
issuance refuse the nonadjacent contradiction. The old negative
first-capture substitution is now detected even by the adjacent
middle-to-third history agreement check; retain that regression.
Other prior risk, wallet, identity, capture-overlap and durable
receipt tests remain enabled. No runtime or global test-stack
settings are changed.

## Verification and limits

360 risk/OMS/EMS/live-trading tests with disposable PostgreSQL,
zero failures or ignored; strict workspace Clippy, formatting
and diff checks with Rust 1.99.0 locked. Managed positive coverage
is two and three registered-only flat Spot executions with mocked
market and exchange sources. Exact agreement of independently
retained supplied histories is not proof of external provenance,
actual cold causal equity, source completeness, absence of unseen
activity or runtime restoration. Full workspace build/test,
remote CI, independent review and real-exchange qualification remain
outstanding.

## Next

Seal bounded canonical durable agreement evidence binding the
independently selected retained-overlap receipt and original
successor/sequence and run selections, all declared opening-history
ranges, both history/mark/execution references and every expected
ordered agreement row. Require independent digest selection,
create-new persistence and fresh full qualification including
nonadjacent agreement. Keep supplied-history agreement distinct
from acknowledged capture equality and authoritative provenance.
Preserve all existing authority gates.
