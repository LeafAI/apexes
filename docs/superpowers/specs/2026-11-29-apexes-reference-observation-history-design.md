# F04.05 — Independent reference observation qualification

## Contract

Retain a separate canonical reference receipt, version 1,
domain-separated SHA-256, bounded to 64 KiB, with independently
selected digest, owner fingerprint, exact canonical instrument
scope and observation receipt. Verify independently supplied
records against the receipt (existing 8192-record, per-record
and total-byte limits). Refuse duplicate, missing or extra
scope members and unknown fields. Canonical create-new retention
uses existing fsynced receipt helpers. Reading does not prove
record equality or independently authenticated source provenance.

For two flat runs or a bounded 3–16-run sequence, require the
independently selected original successor/sequence, retained
capture-overlap and mutual opening-history agreement receipts,
original run and risk selections and all adjacent links for a
sequence. Freshly requalify the original agreement witness.
Read each acknowledged capture from its selected durable store.
Compare every selected opening history and acknowledged capture
against its complete reference subrange, requiring exact exclusive
cursor anchor and inclusive through cursor, count, canonical
serialized records and original observation receipt verification.
Require exact owner, venue/symbol scope and clock equality, not
conversion between source availability and consumer UTC. Reject
reference omissions, changed records or selection even when the
original histories and captures are mutually consistent.

Return detached qualification bound to original agreement and
reference digests, clock, ordered run coverage rows including
coherent boundaries, original opening-history/mark/execution
digests and original opening and capture observation receipts.
Count each covered reference ordinal exactly once regardless of
overlap. Report contiguous reference-only ranges with exclusive
anchor, through cursor and count; do not treat these as executed
observations. A reference may cover extra records. The entire
reference is bounded to 8192 records, so refuse larger unions
rather than silently truncate or chunk without proof.

## Evidence

Managed two-run case covers 13 distinct observations. Three-run
case covers 18 distinct observations and one trailing reference-only
observation. Persist and reopen the independent reference receipt,
verify ordered captures, opening counts (3, 7, 13), union count
and exact complement range. Reproduce qualification. Refuse
overwrite, wrong selected digest, independently constructed altered
obsolete prehistory and altered acknowledged trade quantity, truncated
opening and closing coverage, mismatched owner, extra scope member
and different clock. Original mutually agreeing witnesses remain
unchanged during reference negative tests. Mocked reference records
are assembled from fixture observations; these do not constitute
independent real-world acquisition.

## Verification and limits

360 risk/OMS/EMS/live-trading tests with disposable PostgreSQL,
zero failures or ignored; strict workspace Clippy, formatting
and diff checks with Rust 1.99.0 locked. Managed positive coverage
is two and three registered-only flat Spot executions. Full workspace
build/test, remote CI, independent review and real-exchange qualification
remain outstanding. Reference equality is not authoritative provenance,
gap-free source history, actual cold causal equity, proof of no unseen
activity or runtime restoration authority.

## Next

Seal bounded canonical durable reference-coverage evidence with
independent original agreement, overlap, successor/sequence, run
and reference selections, exact ordered opening/capture coverage,
distinct union count and reference-only complement. Require structural
coverage arithmetic and fresh complete qualification. Then qualify
separately acquired source evidence against the reference without
confusing agreement of supplied evidence with authoritative provenance.
Preserve all runtime authority gates.
