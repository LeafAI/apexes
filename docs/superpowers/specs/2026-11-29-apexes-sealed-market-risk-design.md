# F04.05 — Durable seeded market-risk witness

## Contract

Issue a receipt only from fresh inspection of the selected
seeded execution receipt, opening mark evidence, actual
receipt-bound transition and independently selected actual
opening/closing risk handoffs. Reuse the private market
projection and its separate actual callback qualification.
Do not accept a caller-supplied projection as qualified evidence.

Bind the version, owner, exact predecessor and acknowledged
coherent checkpoint boundary including journal/capture digests,
opening mark digest, execution/transition and opening/closing
risk digests, closing cursor, complete registered slot identity
(role, original index, shared alias) and complete distinct
projected/actual closing snapshots, including the optional
separate loop-local monitor and its independent configuration.

Seal a domain-separated SHA-256 digest of canonical bytes.
Require a positive executed boundary and advancing cursor, exact
closing cursor, canonical valid digests and known receipt version.
Bound the file to 16 MiB and registered rows to at most 128 per
role, 256 total, with alias IDs below 512 (the four bounded
registration roles). Preserve sparse original alias identities,
do not renumber selected market slots. Reject repeated or
unordered role/index rows, mismatched slot identities, mismatched
configuration or price windows, unequal equity sample counts,
invalid monitor snapshots and inconsistent shared alias state.
Require matching optional local presence and at least one
market event monitor. Price windows must agree because the
same retained market events are replayed; only equity differs.

Persist through existing create-new fsynced receipt helpers.
Read only an explicitly selected digest and canonical bounded
file. Reopening establishes integrity and structural consistency,
not provenance. Fresh requalification reruns the entire market
inspection and compares the entire receipt against the selected
digest. No runnable checker, restoration or de-risking authority.

## Managed evidence

Extend both existing managed two-fill seeded execution cases:
registered-only and combined registered/local (different price
sources and windows). Compare the issued receipt to the exact
independently scripted reference snapshots. Check persistence,
overwrite and wrong digest refusals, reopen and freshly
requalify. Replace the projected registered snapshots with
the actual snapshots and recompute the digest: reading under
the new selected digest succeeds but requalification refuses.
Substitute the actual closing handoff digest and repeat.
Reject structurally mismatched aliases even after resealing.
For the combined case, reject missing projected local state
and requalification of resealed actual-for-projected local state.
Reject noncanonical and oversized files. Fresh issuance
reproduces the original witness. Preserve the existing cold-risk
refusal, actual transition requalification and claim/boundary
immutability assertions.

An initial test variable shadowed the existing execution receipt
path. Isolating the market witness test variables restores the
existing execution tampering regression; no production behavior
was changed to accommodate it.

## Verification and limits

356 risk/OMS/EMS/live-trading tests with disposable PostgreSQL,
zero failures or ignored; strict workspace Clippy, formatting
and diff checks with Rust 1.99.0 locked. Managed exchange and
market evidence mocked. Full workspace build/test, remote CI,
independent review and real-exchange qualification outstanding.
Market snapshots are read-only counterfactual evidence, not
actual causal equity, non-market risk progression or executable
restoration authority.

## Next

Specify and qualify isolated counterfactual circuit-breaker
progression with independently selected execution and actual
risk receipts, exact retained fill/position callback evidence
and seeded equity values. Retain actual circuit snapshots
separately; refuse unsupported chronology/configuration.
Do not infer hypothetical order changes or clear live trips.
Maintain flat-only successor admission and startup gates.
