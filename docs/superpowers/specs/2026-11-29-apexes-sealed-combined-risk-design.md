# F04.05 — Durable combined seeded-risk witness

## Contract

Issue only after freshly qualifying both independently selected
durable component witnesses against the common execution receipt,
opening marks, actual opening/closing risk handoffs and coherent
boundary. Embed both complete original receipts once (including
their digests, projected and actual closing states, and circuit
callback evidence) without duplicating the snapshots. Retain
the exact four registration role counts and explicit unprojected
slot coverage from the independently verified closing handoff.
The detached projection accessor reconstructs the same inspection
view, including common owner, predecessor, boundary, opening
mark and both component digests.

Use version 1 and domain-separated SHA-256 on canonical bytes.
Require both nested encoders to verify full component structural
invariants, size and digest, and exact common owner, predecessor,
boundary (including scope and capture/journal digests), opening
mark, execution/transition and opening/closing risk digests and
through cursor. The aggregate has a 16 MiB bound; reject larger
evidence rather than truncate, even if each component individually
fits its own 16 MiB bound.

Validate at most 128 slots in each of the four original roles.
The union of covered market/circuit and unprojected slot identities
must exactly fill the declared registration counts once without
overlap, gap or out-of-range index. Enforce canonical ordered
unprojected rows, role-compatible kinds, no aliases for static/limit
checks, required margin aliases, and dense first-encounter alias
numbering across all roles. No cross-kind shared alias can occur.
Nested component encoders validate state equality within each
covered alias. Unprojected margin aliases identify topology only,
not qualified margin state or progression.

Use existing bounded canonical reads and create-new fsynced
persistence. Reopening establishes integrity and structural
consistency, not provenance. Require the independently selected
aggregate digest AND independently selected original component
receipts and digests before fresh combined requalification
and complete equality. Embedded components do not replace external
selection. No hypothetical order execution, risk-state restoration,
live trip changes or de-risking authority.

## Evidence

Both managed multi-asset executed cases, including the separate
loop-local market monitor, retain, reopen and freshly requalify
the aggregate. Compare the detached projection to the independently
qualified combined projection, including counts [4,1,1,1].
Refuse overwrite and wrong independently selected aggregate digest.
Reseal missing or overlapping slot coverage and cross-kind shared
aliases; structural validation refuses them. Substitute an
internally consistent unprojected static check kind, reseal,
and reopen under its own digest; fresh requalification refuses
the false coverage. Embed a structurally valid resealed circuit
component with a false closing state, reseal aggregate and reopen;
fresh qualification refuses with either original or substituted
external component selection. Reject oversized and noncanonical
files. Fresh issuance reproduces the exact original witness.
Existing individual and combined qualification, cold-risk refusal,
claim and boundary assertions remain unchanged.

The initial full-suite run exposed a stack overflow in an existing
four-fill successor fixture due to the enlarged shared test future.
The aggregate assertions were moved into a separately boxed async
helper; the original successor case and both aggregate cases passed
again without changing production behavior or test stack settings.

## Verification and limits

356 risk/OMS/EMS/live-trading tests with disposable PostgreSQL,
zero failures or ignored; strict workspace Clippy, formatting
and diff checks with Rust 1.99.0 locked. Managed exchange and
market evidence mocked. Full workspace build/test, remote CI,
independent review and real-exchange qualification outstanding.
Limit/margin progression and hypothetical execution remain
unqualified by this aggregate.

## Next

Independently qualify actual limit/margin callback progression
and unchanged static checks alongside the selected, freshly
requalified aggregate. Reuse exact retained acceptance/fill/
position tick evidence, independent opening and closing handoffs,
and supported isolated ledger replay without asserting unsupported
cold-run causal equity. Distinguish actual remaining-risk
progression from counterfactual market/circuit projections.
Refuse incomplete/altered evidence or unsupported scope and
configuration; preserve flat-only successor admission and all
runtime authority gates.
