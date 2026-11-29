# F04.05 — Bounded multi-run seeded-risk continuity

## Contract

Qualify 3–16 ordered independently preserved executed flat Spot
boundaries with exactly one independently selected canonical durable
successor receipt per adjacent pair. Each run is selected once for
the entire sequence and carries its original selected evidence,
complete remaining/aggregate/component risk witnesses and store.
Require fresh isolated strategy candidates from the supplied factory
for each use of a run, including both uses of an intermediate run.
Bound each boundary to 8192 orders and 8192 fills, never truncate.

Before replay, validate every selected successor digest and canonical
receipt. Require exact equality of the complete next-run reference
in a link and prior-run reference in the following link (checkpoint,
boundary, all eleven witness and collection digests and collection
chronology). Require common owner and configuration, ordered actual
capture chronology and globally distinct run scopes, source witness
digests and link digests, counting each intermediate run only once.
Reject missing, duplicate, reordered or substituted links.

Freshly requalify every adjacent successor receipt against the
single selected original run on each side. This independently
qualifies actual handoffs, exact wallet and allocation, flat
positions, and execution/equity/risk evidence without treating
counterfactual states as actual. Independently inspect the closing
collection for every selected run and require globally disjoint
client order IDs, venue/symbol-scoped exchange order and trade IDs,
and local fill IDs from the freshly qualified execution receipts.
Comparing adjacent pairs alone is insufficient for nonadjacent
overlap detection. Return ordered selected remaining and successor
digests and one detached combined projection per original run.
No live risk-state application or new startup claim is authorized.

## Evidence

Extend the managed independently preserved seeded successor fixture
with a third executed boundary. Use actual prior retained callback
inputs to reconstruct the configured registered checker in the test
only. Independently select and freshly qualify all three complete
risk witnesses and both reopened successor receipts. Require six
accepted BTC orders totaling 6.003 BTC, actual risk continuity and
separate counterfactual projections. Net quote advances from 100000
to 100009.79, 100019.58 and 100029.37 USDT with 1 BNB retained and
flat strategy positions. Repeat qualification and refuse missing,
reordered, duplicate and incorrect-digest links, too-short sequences
and reordered runs. Reseal a locally valid link with a substituted
middle remaining-risk digest: refuse before any strategy candidate
is constructed.

Independently execute an alternate third run with first-run exchange
trade identities, retaining its own full receipts and successful
second-to-third successor link. Both adjacent links qualify but the
sequence refuses the global overlap. Unit coverage additionally
checks nonadjacent client, exchange order and trade reuse. Existing
two-run actual, projected-opening refusal and adjacent trade-overlap
refusal remain enabled. The recursively nested multi-store test
uses a dedicated 16 MiB stack (previously 8 MiB); no production or
global test stack setting changes.

## Verification and limits

359 risk/OMS/EMS/live-trading tests with disposable PostgreSQL,
zero failures or ignored; strict workspace Clippy, formatting and
diff checks with Rust 1.99.0 locked. Managed exchange/market sources
mocked. Positive managed multi-run coverage is three registered-only
flat Spot executions, not all supported sequence sizes. Full
workspace build/test, remote CI, independent review, real-exchange
qualification, authoritative evidence acquisition, actual cold causal
equity, leveraged risk and runnable risk/ledger restoration remain
outstanding. No absence of unseen inter-run exchange activity is
inferred.

## Next

Seal a bounded canonical durable sequence witness binding ordered
original run and successor receipt selections, exact intermediate
reference contexts, common owner/configuration, actual handoff
chronology and globally disjoint execution identity evidence.
Require create-new retention, independent sequence digest selection
and fresh complete sequence qualification before comparison. Refuse
nonadjacent execution overlap and preserve separate counterfactual
projections, flat-only admission and all runtime authority gates.
