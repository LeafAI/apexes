# F04.05 — Durable detached periodic candidate receipts

## Contract

PR #216 supplies an independently selected candidate commitment and
exact historical journal-row/callback extension checks. Preserve the
existing commitment domain and digest, canonical observation/strategy
payloads, bounded row metadata and original owner/head/claim identity.
This slice adds an offline persistence format, not another committed
checkpoint or a recovery-selection type.

Use the binary magic APXPC001, then three unsigned big-endian 32-bit
lengths (header, strategy envelope, observation capture), then the
canonical JSON header and the two original byte strings. The version-1
header contains the predecessor, cursor, complete execution prefix and
existing candidate commitment digest. No alternate byte encodings,
extra fields, trailing data, ambiguous section lengths or unsupported
version are accepted. The complete file is at most 32 MiB and the
header at most 4 MiB; the existing candidate validation further bounds
the combined payload/commitment and the number of row commitments.
The exact canonical bytes are not base64- or JSON-array-expanded.
This format is explicitly selected by its version; no legacy fallback.

Seal only against a separately selected candidate commitment. Reopen
only a bounded regular file, exact framing, canonical header and
canonical payloads, with the independently selected digest matching
a fresh recomputation of the existing complete candidate commitment.
The header stores a digest, but it is not the selection source.
Persist via the existing create-new helper (0600 on Unix), fsync the
file and parent directory, refuse overwrite. A write error does not
authorize use of a partial file; only strict reopen qualifies bytes.

Compare two independently selected receipts using the existing exact
historical row and observation/fee/risk callback extension checks.
For fresh execution qualification, additionally require the original
still-running manager's rollback-only locked inspection to reproduce
the selected later execution prefix exactly within the existing
deadline. Neither seal nor read proves collection time, independent
exchange provenance, strategy replay or market-source completeness.
No file I/O is added to the trading loop; callers explicitly persist
detached candidates, and this slice provides no automatic crash-safe
in-loop publication or restored-state application.

## Verification

The actual managed two-fill periodic fixture tests exact round-trip
of all candidate fields, independent digest, and successful extension
of the reopened pair after normal publication and after terminal
failure. Refuse overwrite, wrong selected digest, truncated frames,
oversized file, inconsistent lengths, wrong magic and header version,
unknown fields, noncanonical header, trailing data, changed strategy
and observation bytes. Reopening a resealed changed earlier row under
its own digest succeeds structurally but exact extension refuses it.

The manager-level fixture (real PostgreSQL execution callbacks,
test-only constructed observation attachments) persists the earlier
empty receipt before submitting an order, qualifies an empty extension,
then persists and freshly qualifies the fully acknowledged executed
extension. A stale selected receipt, wrong digest, forged newly added
row under a recomputed digest, and contended startup claim all refuse
fresh qualification. Release the lease and freshly qualify again.
Inject a deferred terminal commit failure after both receipts are
durable. Reopen and compare both, assert their bytes unchanged, the
manager gate faulted, original single claim/head intact and no
committed boundary. Fresh qualification now refuses; neither receipt
is a fallback recovery permit.

Rust 1.99.0 locked: 365 risk/OMS/EMS/live-trading tests passed with
disposable PostgreSQL, zero failures or ignored. Strict workspace
Clippy, formatting and diff checks passed. The 632 backtest/strategy
tests from PR #216 (two ClickHouse-dependent tests ignored) were not
rerun for this live-trading-only slice. Full workspace build/test,
independent review, hosted CI and real exchange/source qualification
remain outstanding.

## Next

Design atomic multi-boundary acknowledgement with the exact original
owner/head/claim and a bounded, separately selected durable candidate
chain plus the final quiescent checkpoint. Specify transaction/schema
state, ordered cursors, exact journal-row and callback-prefix extension,
attachment digests, immutable acknowledgements, head selection,
idempotence and conflict/rollback/crash behavior. Qualify the design
first through read-only or isolated transactional tests. Do not enable
intermediate authoritative publication, repeated startup, restoration or
de-risking until independently proven.
