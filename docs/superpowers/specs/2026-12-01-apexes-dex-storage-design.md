# Exact finalized DEX journal archive (1.1.2, #230)

The existing historical `trades` table rounds to Decimal(38,10) and has
no unique insertion identity. Do not alter its contract or insert
finalized DEX batches through it. Add an opt-in `finalized_dex_batches`
ClickHouse table preserving the complete serialized journal batch,
including headers, empty finalized blocks, trade identity and exact
Decimal precision. Storage does not independently validate chain data:
records are prepared only from a recovered, validated journal when using
the chain export API.

The versioned source identity serializes protocol, exact pool/token
configuration (including orientation and symbol), and initial anchor.
Batch identity is that source plus the zero-based ordinal. It does not
use a new random run ID on restart. A different payload for an existing
identity is an integrity error, including differently segmented batches.
Use an exclusive journal owner and serialize publication to the same
ClickHouse endpoint; no multiwriter or cross-replica guarantees.

`archive_finalized_dex` prepares at most 16 records at a caller-selected
offset (zero for a new destination). It checks committed journal state,
refuses invalid budgets or offsets, and publishes sequentially, using a
60-second per-record timeout. The store bounds source/record size and
per-query results. Before inserting, read by identity: exact visible
replay returns `AlreadyPresent` without another insert; conflicting
payloads fail. On successful insertion, read back and verify exact bytes.
Return the next offset only after all requested records are verified.
The export never changes or prunes the ingestion journal. An offset is a
caller-owned hint, not a durable sink checkpoint or a prefix proof.
Restart from zero or the last independently verified offset after an
error. Do not skip a failed record.

ClickHouse MergeTree does not provide a permanent uniqueness constraint.
A failed or timed-out insert may commit later; the exporter does not
retry it automatically. Reconcile against the same endpoint before
explicit replay. The archive read path collapses byte-identical physical
rows via DISTINCT and refuses multiple distinct payloads; it never
claims that physical duplicates are impossible under ambiguous writes
or that arbitrary SQL queries have deduplicated semantics. No exactly-once
downstream side effects, automatic pruning, or storage replication claim.

Tests cover recovered source identity, offsets, exact high-precision
payload and empty blocks. The CI ClickHouse service runs two ignored
integration tests: physical row count on ordinary replay, duplicate and
conflicting physical-row handling, and an end-to-end retained real V2
fixture through the journal, archive, restart and read-back. The RPC
fixture is replayed via wiremock, not a live endpoint. Gateway wiring,
legacy trade-reader integration, and real endpoint outage/reconnect
qualification remain open. No existing ingestion default changes.
