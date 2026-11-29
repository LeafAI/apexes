# F04.05 — Historical periodic journal row commitments

## Contract

Retain the existing coherent v1 journal digest unchanged. Only the
opt-in periodic path obtains additional per-row commitments, under the
same transaction and table locks as the v1 witness and the exact
original claimed predecessor/head inspection. Do not reconstruct old
row contents from current rows or change stop publication.

Capture UUID-sorted order IDs, whole canonical JSONB row SHA-256,
exact intent ordinal and optional terminal delivery sequence; fill
IDs, whole row hash, parent order ID and positive delivery sequence.
Use the existing UTC database row encoding. Require at most 8192
order and fill rows combined; the original v1 digest and row counts
must agree with the commitments, identities and ordinals are unique
and valid, fill rows refer to accepted terminal orders, and maximum
terminal and fill sequences match the completed watermarks. Refuse
unsupported metadata and capacity, never truncate the history.
Keep the existing 250 ms managed inspection timeout.

A domain-separated v1 detached candidate commitment binds owner
fingerprint (from the actual bound owner), original predecessor
receipt (also the original claimed head), run scope, cursor, all
execution watermarks, row commitments and SHA-256 of the exact
strategy envelope and canonical observation attachment. The attachment
must validate against the predecessor/cursor and include explicit
modern callback coverage and exact applied fill IDs in delivery order.
The total retained candidate bytes plus canonical commitment body
remain bounded by the existing 32 MiB aggregate limit and 16 attempts.

Independent selection means a caller retains the digest separately.
A recomputed digest establishes structural integrity, not collection
time, historical provenance or authority. Compare selected earlier
and later commitments only for the same original owner/head and
scope and advancing cursor. Require nonregressing watermarks, exact
containment of earlier order/fill identities, metadata and hashes,
new orders belonging to strictly later intents, new terminal/fill
sequences beyond the older watermark, and no new fill on a previously
terminal order. UUID order is not execution order. A no-order
observation-only extension is valid. Compare the retained observation,
fill, fee decision, equity, acceptance, risk-fill and margin callback
prefixes exactly, together with the original opening risk and scope/
clock/configuration coverage. Refuse legacy missing callback histories.

The public live qualification helper first compares the separately
selected candidates, then freshly inspects the selected later
execution against the still-running original manager, with the
same 250 ms deadline and rollback-only read path, and requires exact
row commitment and execution metadata equality. It refuses if the
later selection is stale, busy, or otherwise unavailable. This fresh
check verifies the database execution evidence, not strategy replay,
source completeness, independent exchange truth, or the provenance
of caller-selected historical observation bytes. It cannot independently
prove an earlier capture's collection time; an independent earlier
digest remains mandatory. No durable candidate file, intermediate
head write, new startup claim, runtime restore, or de-risking
authority is added.

## Verification

Extend the managed continued two-fill fixture, including the deferred
terminal commit failure case. Independently retain both candidate
digests; compare exact extension, reject reversed or substituted
digest/owner, resealed changed earlier order or fill hashes, and
a new fill assigned to an already terminal order. Reject altered
strategy envelope under the original digest and noncanonical capture.
Check the actual bound owner and exact intent/row counts.

Add a manager-level fixture with the actual claim and durable order/
fill callbacks, using separately constructed test-only observation
attachments (not live observation provenance). Qualify unchanged
empty prefixes, refuse stale/working-order prefixes, apply and
acknowledge a real durable fill, then freshly qualify the extension.
A structurally valid new-row reseal passes offline containment but
fails fresh locked qualification; a contended claim refuses without
faulting the gate. Release the lease and requalify, verify no boundary
was published and the original single claim/head remain intact.

Unit checks include missing historical rows with recomputed digest,
mutations, late fills to old orders, retroactive intents, duplicate
identities, different run and exact row capacity/overflow refusal.

Rust 1.99.0 locked: 365 risk/OMS/EMS/live-trading tests passed with
disposable PostgreSQL, zero failures or ignored; 632 backtest/strategy
tests passed, zero failures, two ClickHouse-dependent tests ignored.
Strict workspace Clippy, formatting and diff checks passed. No
real-exchange, live external source or full workspace build/test
qualification; independent review and hosted CI outstanding.

## Next

Seal a bounded canonical durable detached periodic candidate receipt
using create-new persistence, independent selected digest and strict
canonical reopen. Demonstrate fresh later-execution qualification and
exact historical callback/row extension with reopened evidence, reject
substitution, truncation, overwrite and capacity, and prove earlier
receipts remain detached through terminal publication failure. Then
design atomic multi-boundary acknowledgement, without enabling
intermediate publication or repeatable recovery prematurely.
