# F04.05 — Reference depth source qualification

## Contract

Start with the existing F03.03 Binance Spot raw-depth collector
contract. Require complete separately retained collector JSONL
journal and exact ordered exported events, independently selected
journal digest, manifest digest and source ID. Verify the manifest
and original journal, including committed batches, canonical
payload hashes, native snapshot/advancing increment ranges,
invalidation and resynchronization segmentation. The manifest
digest uses the domain apexes-reference-depth-manifest-v1:.
No new storage dependency or collector receipt format.

Freshly requalify the selected durable reference-coverage receipt
with all its original independent selections before comparing
source evidence. Require exactly one selected complete collector
run per depth stream in the reference, unique source IDs, exact
Binance Spot venue/instrument scope, and SourceAvailability
clock. ConsumerUtc is unsupported; never manufacture consumer
availability from a source timestamp. For each source compare
the entire ordered depth subsequence whose stored timestamps
are strictly after the reference predecessor timestamp and at
or before its through timestamp, including ties and explicit
invalidations. Match exact canonical payload and reference cursor
time. Refuse missing or extra in-window rows, reordered or changed
payloads, inconsistent identities, ambiguous extra selections,
legacy unsupported depth and empty qualification. Events outside
the selected window establish no additional reference coverage.

Bind output to independent coverage/reference digests, verified
collector report, selected manifest/replay digests and exact
reference cursor to complete collector event-index mappings,
including original sequence, native range, snapshot and invalidation.
Partition reference ordinals into maximal contiguous ranges by
the two independent dimensions: covered vs reference-only and
depth-supported vs unsupported. Trades, marks and all other
event families remain explicitly unsupported by this contract.
An invalidation match is evidence of the invalidation, not
synchronized book validity. No full-source or execution claim.

Bound all selected source runs collectively to 8192 events,
128 sources and 64 MiB serialized journal/manifest/event payload,
with existing reference and collector limits. Oversized input is
refused rather than truncated. Canonical comparison uses original
stored timestamps; it does not establish actual live arrival
or upstream authentication. The collector report retains false
independent-attestation and upstream-completeness flags.

## Evidence

Managed three-run sequence retains 18 original covered observations
and three reference-only records (one mark and two depth records).
Separately construct a mocked collector journal and ordered
export, retain the journal file and independently select its
digest and manifest. Freshly requalify original coverage; verify
exact two depth mappings, native increment identity, 18 covered
unsupported, one reference-only unsupported and two reference-only
depth-supported observations. Refuse missing/duplicated selections,
wrong journal/manifest or coverage digest and a fully resealed
alternative source with changed depth quantity. Repeat qualification.
Focused comparator tests exercise covered/reference-only
classification, native sequence identity, timestamp ties,
invalidations, missing/extra/reordered and changed records.
The managed supported observations are reference-only; no
managed retained execution-depth coverage or actual exchange
acquisition is established by this fixture.

## Verification and limits

362 risk/OMS/EMS/live-trading tests with disposable PostgreSQL,
zero failures or ignored; strict workspace Clippy, formatting
and diff checks with Rust 1.99.0 locked. Managed sources are
mocked; real independently acquired matching collector data,
upstream authentication, full workspace build/test, hosted CI,
independent review and real-exchange qualification remain
outstanding. No completeness, actual cold causal equity, absence
of unseen activity, hypothetical admission or runtime restoration
authority follows.

## Next

Seal bounded canonical durable source comparison evidence
binding original independently selected coverage/reference
and complete journal/manifest selections, event-index/native
identity mappings and exact classification partition. Require
fresh complete original qualification, independent outer digest
and create-new persistence. Then exercise on actual separately
acquired collector exports and matching reference observations
if available; record blockers explicitly. Preserve authority gates.
