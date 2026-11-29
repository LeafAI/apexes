# F04.05 — Durable seeded execution equity receipt

## Contract

Issue only after fresh independent qualification of the actual
receipt-bound transition, selected opening mark receipt and
complete isolated execution replay. Share the same private
qualification path with the non-durable execution preview.
Extract fill identities and application observation prefixes
from the exact journal-bound capture used for that replay;
do not accept caller-constructed histories or a second capture.

The versioned canonical body binds owner, predecessor and
acknowledged coherent boundary (including journal/capture
digests), opening collection completion and common quote,
the independently selected opening mark and freshly qualified
actual transition digests, every retained fill prefix and
every exact cursor, projected input row, mark source row,
equity total and corresponding separate actual equity sample.
Actual sample fill counts are the retained applied prefixes,
including same-observation ordering and any final suffix.
Seal using domain-separated SHA-256. Bound the canonical file
to 16 MiB, fills and samples to 8192 each, and sample input
and mark rows to 128 each. Refuse rather than truncate.

Validate positive executed boundary counts, exact fill count,
unique fill identities, nondecreasing bounded prefixes,
complete contiguous cursor coverage, source availability and
freshness, exact sample ordinals, fill counts within the
retained application interval, exact funding buckets, sorted
unique asset rows, exact retained balance equality, common
unmarked quote and positive marks for nonquote rows, exact
mark/source row correspondence and checked projected arithmetic.
Preserve actual unavailable valuations and verify their
dispatched semantics; if actual valuation is present, validate
its local arithmetic. Require exact closing cursor.

Use existing create-new fsynced receipt persistence and bounded
read, selected external digest, canonical encoding comparison,
version and structural validation. Reading establishes integrity
only, not historical provenance. Requalification requires the
selected original opening evidence, original actual transition
inputs, coherent selection and independently chosen receipt
digest. Re-run the complete execution qualification and compare
the entire freshly issued receipt, never promote a checksum
or numeric equality to actual mark consumption or risk state.

## Managed evidence

Extend the two-fill multi-asset managed fixture from PR #189.
Issue the receipt and compare complete history and fill
prefixes to the independent expected samples and retained
application evidence. Refuse overwrite and wrong selected
digest. Reopen canonical bytes and independently requalify.
Change BNB source time within its freshness window and
recompute the domain digest: structural integrity succeeds
under that different digest but fresh qualification refuses.
Substituting another valid-shaped transition digest also
refuses on fresh qualification. Rehashed duplicate fill IDs,
out-of-range application prefix, wrong sample equity and
wrong observation ordinal fail structural validation. Refuse
noncanonical and oversized files. Fresh issuance reproduces
the original receipt after all negative cases; requalify
the actual transition and verify the acknowledged boundary
and one-time claim are unchanged. Actual cold progression
remains refused.

## Verification and limits

271 OMS/EMS/live-trading tests with disposable PostgreSQL,
zero failures or ignored; strict workspace Clippy, formatting
and diff checks with Rust 1.99.0 locked. Managed exchange
and market evidence mocked. Full workspace build/test, remote
CI, independent review and real-exchange qualification remain
outstanding. This receipt is an inspection-only counterfactual,
not an actual risk progression witness, authenticated exchange
history, runnable state or startup authorization.

## Next

Specify and qualify an isolated registered market-risk
projection from the freshly requalified seeded receipt,
independently selected opening risk handoff and exact retained
market events. Preserve actual closing risk separately and
refuse unsupported monitor slots. Maintain flat-only successor
admission and all startup authority gates.
