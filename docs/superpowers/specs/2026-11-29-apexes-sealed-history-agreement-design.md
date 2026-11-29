# F04.05 — Durable opening-history agreement witness

## Contract

Issue only after fresh complete successor or sequence qualification,
including the independently selected original successor/sequence,
adjacent links for a sequence, retained capture-overlap receipt and
all original run and risk witnesses. Reproduce the selected
capture-overlap receipt exactly. Independently compare the supplied
opening histories again using the freshly qualified immutable
original selections; no caller-supplied agreement rows are accepted.

Retain the canonical original capture-overlap receipt, all supplied
history ranges including the earliest, and ordered nonempty pairwise
agreement rows. Require later ranges to exactly match the nested
capture-overlap receipt. Each declared history ends at the original
run predecessor and has 1–8192 records. Validate expected intersections
of every ordered pair, exact exclusive starting cursor and inclusive
through cursor, count and both history, mark and execution digests.
Require equal cursor anchors for boundary-only intersections and
consistent chronology for disjoint ranges. Refuse omitted, duplicate,
extra or reordered agreement rows. A pair with no shared observations
has no agreement row.

Use version 1, canonical JSON, domain-separated SHA-256, 8 MiB
outer limit and existing 2–16 run limits. Use existing bounded read
and fsynced create-new persistence. Embedded receipts cannot replace
the independent original selections. Fresh complete qualification
and exact entire receipt comparison are mandatory before using a
selected durable receipt. Keep supplied-history agreement separate
from acknowledged capture equality and authoritative provenance.
Existing receipt encodings are unchanged.

## Evidence

Managed two-run and three-run flat Spot cases retain and reopen
agreement receipts and require independent fresh qualification.
The first-to-third prehistory overlap is distinct from the shortened
middle history. Positive rows have counts 2 for two runs and 2, 3,
7 for three runs. Reject overwrite, wrong outer/source/overlap digest
and missing original links; verify repeat issuance. Reseal omitted
nonadjacent agreement, reordered rows, incorrect count and substituted
history/mark references and reject structural reads. A syntactically
valid alternate observation commitment can be read under its own
digest but fails fresh requalification. Refuse noncanonical and
oversized files. Existing adjacent and nonadjacent contradictory
prehistory tests continue to refuse original source qualification.

## Verification and limits

360 risk/OMS/EMS/live-trading tests with disposable PostgreSQL,
zero failures or ignored; strict workspace Clippy, formatting and
diff checks with Rust 1.99.0 locked. Managed positive coverage is
two and three registered-only flat Spot executions with mocked
market and exchange sources. Full workspace build/test, remote CI,
independent review and real-exchange qualification remain outstanding.
No gap-free source history, actual cold causal equity, absence of
unseen activity or runtime restoration is inferred.

## Next

Qualify every selected opening history and acknowledged execution
capture against a separately retained independently selected reference
observation history covering their entire union. Require bounded
exact ordinal/cursor coverage, canonical records, exact owner and
instrument scope and explicit observation-clock compatibility.
Reject contradictions and omissions even if the original mutually
agreeing histories and captures qualify. Bind results to the original
agreement and reference evidence; distinguish reference-only gaps
from actual executed observations and supplied reference equality
from authoritative provenance. Preserve existing runtime authority
gates.
