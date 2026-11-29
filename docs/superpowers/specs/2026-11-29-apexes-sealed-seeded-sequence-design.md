# F04.05 — Durable seeded-risk sequence witness

## Contract

Issue only after fresh complete bounded sequence qualification,
with one independently selected original run per boundary and
one independently selected durable successor link per adjacent
pair. Retain ordered complete canonical successor receipts,
which bind exact run references, original witness and collection
digests, common owner/configuration and actual handoff chronology.
Do not duplicate the full remaining, aggregate or component risk
witnesses or combine their separate counterfactual projections.

For each run, derive a canonical identity commitment from the
independently inspected closing terminal collection and the
freshly qualified local execution receipt's fill prefixes.
Sort client order identities, retaining venue and symbol scope,
optional remote exchange order ID and sorted associated trade IDs.
Sort local fill IDs independently. Domain-separate the SHA-256
identity digest; retain counts of client orders, remote exchange
orders, trades and local fills. The fresh sequence inspection
must still compare the complete union of identities across all
runs; distinct digests alone cannot establish set disjointness.

Use version 1, canonical JSON and domain-separated SHA-256.
Bound the outer receipt to 2 MiB, 3–16 runs and 2–15 links,
with 8192 orders and fills per boundary (underlying independent
collection limits remain in force). Validate nested canonical
link receipts, shared intermediate references, common owner/
configuration, actual chronology and global run/receipt digest
uniqueness. Require one ordered execution commitment per run,
exact coherent order/fill counts, positive remote order count
not exceeding client order count, matching trade/fill counts,
valid unique identity digests. No truncation.

Use existing create-new fsynced file and directory persistence
and bounded canonical read helpers. Reading proves only
structural integrity under the selected digest, not the original
identity set or qualification. Requalification requires independent
outer digest, original run and original link selections and a fresh
complete sequence inspection, including global overlap checks,
followed by exact entire receipt comparison. Embedded references
cannot replace independent selections. No startup or restoration
authority follows.

## Evidence

Extend the managed three-run flat Spot fixture. Issue, retain,
reopen and freshly requalify the sequence; compare all original
boundaries, link digests, identity commitments and two orders,
two remote orders, two trades and two fills per run. Repeat
issuance exactly. Refuse overwrite, wrong independent digest,
missing independently selected links, noncanonical and oversized
files. Reseal incorrect fill count, duplicate identity digest,
missing identity row, reordered and duplicated nested links;
structural validation refuses them. Reseal a plausible but false
identity digest and reopen under its own digest; fresh original
qualification refuses. The alternate third execution reusing
first-run trades cannot issue a sequence receipt despite valid
adjacent links. Preserve existing claims and coherent boundaries.

## Verification and limits

359 risk/OMS/EMS/live-trading tests with disposable PostgreSQL,
zero failures or ignored; strict workspace Clippy, formatting
and diff checks with Rust 1.99.0 locked. Managed positive coverage
is three registered-only flat Spot runs, not every allowed
sequence size. Exchange and market sources mocked. Full workspace
build/test, remote CI, independent review, real-exchange
qualification and authoritative evidence acquisition outstanding.
No proof of absence of unseen inter-run activity, actual causal
cold equity, hypothetical admission or runtime restoration.

## Next

Independently qualify exact overlap of successor opening-mark
histories and prior acknowledged observations across linked
executed boundaries. Reject missing, reordered and substituted
observations within required retained overlap, including otherwise
internally consistent opening-history witnesses. Bind exact
overlap to independently selected original history and execution
evidence. Do not claim completeness beyond retained overlap,
or change any startup or risk restoration gate.
