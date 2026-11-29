# F04.05 — Durable reference-depth source comparison witness

## Contract

Issue only after fresh full source qualification, with the original
independently selected successor/sequence, agreement, overlap,
coverage and reference evidence, all original runs and adjacent
links where applicable, and each complete selected collector journal,
manifest and original ordered events. Do not accept caller-supplied
qualification as issuance evidence.

Embed the original canonical coverage receipt (including its reference
and agreement receipts), selected collector reports, journal/manifest
and replay commitments, ordered reference cursor to collector event
index mappings with native sequence/range, snapshot and invalidation
flags, and complete maximal classification ranges. Match the original
reference/coverage digests and SourceAvailability clock.

Require a canonical unique source per scoped Binance Spot depth symbol,
bounded to 128 sources and 8192 total collector events. Validate
complete collector segment/gap partition, batch and invalidation counts,
segment chronology, advancing native sequences, gap boundary anchors,
and false independent-attestation/completeness flags. Require consecutive
source event indices in each mapped window, advancing reference ordinals,
nondecreasing timestamps, exact known segment/gap endpoint timestamps,
valid native identity and links for adjacent matched increments.
Known collector segment/gap endpoints inside the reference time window
cannot be omitted. Interior payloads and exact membership still require
original evidence. No claim that unobserved upstream events are absent.

Reconstruct the reference-only mask from selected coverage and the
source-supported mask from mapped unique reference ordinals. Require
the exact complete ordered maximal partition into covered/reference-only
and depth-supported/unsupported intervals, matching shared cursor
anchors and nondecreasing times across known anchors. Do not treat
invalidations as valid synchronized order-book observations.

Use version 1, canonical JSON, domain-separated SHA-256, 16 MiB
outer limit and existing fsynced create-new retention. Reopen under
an independently selected outer digest; require fresh full qualification
and exact whole-receipt equality. Embedded commitments never replace
independent original selections. Existing receipt formats are unchanged.

## Evidence

Managed two-run fixture extends the original reference with two
reference-only depth events; 13 original covered observations remain
unsupported by the depth source family. Three-run fixture has 18
covered unsupported, one reference-only unsupported and two
reference-only depth-supported observations. Seal, retain, reopen
and freshly requalify the original mocked collector selections.
Refuse overwrite, wrong outer/source digest and missing links/source
selections. Reseal omitted/reordered mappings, duplicate event index,
wrong native identity, omitted classification range, wrong classification
and unsupported attestation claim; refuse structural reads.
A plausible resealed alternative manifest digest reads structurally but
fails fresh qualification. Refuse noncanonical and oversized files;
verify deterministic repeat issuance.

## Verification and limits

362 risk/OMS/EMS/live-trading tests with disposable PostgreSQL,
zero failures or ignored; strict workspace Clippy, formatting and
diff checks with Rust 1.99.0 locked. Positive managed sources are
mocked and depth-supported observations are reference-only. Actual
independently acquired matching collector/reference data and managed
acknowledged execution-depth qualification remain outstanding.
No full workspace test, hosted CI, real-exchange qualification,
independent review, authenticated provenance, gap-free acquisition,
actual cold causal equity or runtime restoration is implied.

## Next

Inspect available retained collector capture stores and original
receipts for actual separately acquired exports and independently
selected matching reference observations. Exercise durable source
qualification when suitable evidence exists; otherwise document the
specific acquisition blocker. Do not manufacture apparent independent
source evidence from reference records. Preserve existing authority gates.
