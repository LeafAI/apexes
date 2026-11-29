# F04.05 — Durable reference-coverage witness

## Contract

Issue only after complete original reference qualification of two
flat Spot runs or a bounded sequence of 3–16 runs. Require independently
selected original agreement, capture-overlap, successor or sequence
receipts, all original runs and adjacent links for a sequence, and the
independently selected reference receipt and records. Do not accept
caller-supplied coverage as issuance evidence.

Embed the original agreement and reference receipts and detached
coverage results, retaining the original formats. Validate both nested
canonical receipts, common owner, exact selected digests and clock.
Match each ordered row to the original coherent boundary, opening
history range and digest, opening-mark and execution digests. Require
capture endpoints to match its original predecessor and checkpoint.
Every opening/capture receipt must validate and lie within the bounded
reference range with matching clock.

Recompute the union of all intervals over the reference's bounded
8192 ordinal slots. Count each covered ordinal once. Require equal
cursor values at shared endpoints, nondecreasing times across all
known anchors, and exact maximal contiguous complement ranges with
known exclusive/inclusive endpoints and counts. Refuse omitted,
extra, reordered or substituted coverage and inconsistent arithmetic.
Structural validation cannot prove actual interior cursor values,
observation digests or market-source authenticity.

Use version 1, canonical JSON, domain-separated SHA-256 and a 10 MiB
outer bound. Existing create-new and fsync helpers persist receipts.
Read only under the independently selected digest. Require a fresh
complete original qualification and exact whole-receipt comparison
before treating a selected receipt as qualified. Embedded evidence
does not replace independent original selections. No runtime
restoration authority follows.

## Evidence

Managed two-run case seals 13 covered observations with no complement;
three-run case seals 18 covered observations plus one trailing
reference-only observation. Persist, reopen and requalify; verify
exact qualification, repeat issuance, overwrite refusal and wrong
outer/reference selection and missing link refusal. Reseal missing
or reordered run rows, false union count, omitted complement,
substituted complement anchor and opening-history digest; refuse
structural reads. A plausible resealed capture observation digest
can reopen but fails fresh qualification. Refuse noncanonical and
oversized files. Focused interval test verifies overlapping coverage,
prefix/interior/suffix complement, mismatched anchors and clock,
out-of-range intervals and chronology refusal.

## Verification and limits

361 risk/OMS/EMS/live-trading tests with disposable PostgreSQL,
zero failures or ignored; strict workspace Clippy, formatting
and diff checks with Rust 1.99.0 locked. Managed positive coverage
uses two and three flat Spot runs with mocked exchange and supplied
reference observations. The reference remains bounded to 8192
observations; no truncation. Full workspace build/test, hosted CI,
independent review and real-exchange qualification remain outstanding.
Reference equality does not establish authoritative provenance,
gap-free source acquisition, actual cold causal equity, absence
of unseen activity or runtime restoration.

## Next

Inspect existing retained collector/source receipt contracts and
qualify separately acquired source evidence against the selected
reference and coverage witness, starting with an explicitly supported
market-event family whose exact payload and clock semantics can be
reconstructed. Require exact scope, source/event identities, payload
and availability mapping; refuse missing, ambiguous, substituted or
unsupported events. Keep supported ranges distinct from reference-only
and unsupported ranges. Do not fabricate authentication, source
completeness or consumer timestamps. Preserve existing authority gates.
