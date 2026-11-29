# F04.05 — Durable opening-history overlap witness

## Contract

Issue a single versioned reference witness for either a two-run
successor or a bounded 3–16-run sequence. Require an independently
selected original durable successor or sequence receipt, independently
selected original adjacent links for a sequence, and all original run
and risk evidence. Refactor the existing issuance helpers to return
the freshly derived overlap results alongside the original-format
receipt from the same complete inspection; preserve existing receipt
encodings. Compare fresh original receipt with independent selection
before issuing the new witness. No caller-supplied overlap qualifies.

Embed the original canonical successor or sequence receipt, one
declared opening-history predecessor, through cursor and history
digest for each later run, and all exact nonempty overlap rows in
prior-run then later-run order. Bind each row to the prior coherent
capture boundary, exclusive start and inclusive through cursor,
count, opening-history/mark and execution digest and canonical
observation commitment. Reuse original nested validation for common
owner, configuration, exact intermediate contexts and actual handoff
chronology. Require each later history to end at its original
predecessor and contain 1–8192 observations. Recompute the expected
maximal intersections from the declared ranges; require exact anchors,
counts and later selection references, nonempty adjacent intersections,
consistent chronology of disjoint ranges, no missing, duplicate,
extra or reordered rows. Each range is bounded to 8192 observations.
Structural validation cannot prove claimed history ranges or observation
commitments against original source bytes.

Use version 1, domain-separated SHA-256, canonical JSON and 4 MiB
outer bound. Use existing bounded read and fsynced create-new
persistence. Independently select the outer digest and requalify
with all original selections by fresh complete inspection, including
nonadjacent retained history and execution identity checks, followed
by exact whole receipt equality. Embedded references cannot substitute
for original independent selections. No runtime application follows.

## Evidence

Extend the managed two-run and three-run flat Spot fixtures. Issue,
retain, reopen and freshly requalify the original selected successor
and sequence overlap witnesses. Verify one adjacent row and three
ordered rows respectively, including the first-to-third retained
intersection. Refuse overwrite, wrong outer or source digest and
missing original links. Reseal missing nonadjacent row, reordered
rows, wrong count, wrong anchor and wrong mark digest; refuse
structural reads. A syntactically valid changed observation commitment
can reopen under its own digest but fails complete fresh qualification.
Refuse noncanonical and oversized files; confirm repeat issuance.
Existing negative altered adjacent and nonadjacent history fixtures
remain enabled and cannot issue the underlying source receipt.

## Verification and limits

360 risk/OMS/EMS/live-trading tests with disposable PostgreSQL,
zero failures or ignored; strict workspace Clippy, formatting
and diff checks with Rust 1.99.0 locked. Managed positive coverage
is two and three registered-only flat Spot executions, with mocked
exchange and market sources. Full workspace build/test, remote CI,
independent review and real-exchange qualification remain outstanding.
No completeness outside retained overlap, actual cold causal equity,
absence of unseen activity or restoration authority is inferred.

## Next

Qualify mutual agreement between independently selected opening
histories, including shared observations preceding the earliest
acknowledged run. Compare exact common ordinal anchors and canonical
observation bytes across all overlapping pairs, including nonadjacent
pairs. Refuse independently valid substituted prehistory. Distinguish
agreement of supplied witnesses from equality with an acknowledged
capture and authoritative source provenance. Preserve all existing
retained-overlap and runtime authority gates.
