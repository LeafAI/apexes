# Bounded acknowledged finalized V3 event delivery (1.1.2, issue #230)

Opt-in V3TradePoller::deliver uses the existing finalized poll operation
to emit complete MarketEvent::Trade batches to a caller-provided sink.
Each call accepts a caller-owned mutable header anchor, 1..=8 blocks per
batch, and 1..=16 batches. All bounds are checked before any request.
The sink receives the predecessor, all headers (even blocks without
trades), finalized tip and normalized events in existing canonical order.

The sink must return Ok only after durable, idempotent acceptance of the
entire batch, including its next anchor. The in-memory anchor advances only
after that acknowledgment; a source or sink failure leaves it at the last
acknowledged header. A retry may deliver identical trade IDs after an
ambiguous sink failure; the sink owns deduplication and durability.
No acknowledgment callback is invoked when there are no new headers.
The operation returns CaughtUp at the observed tip, or BatchLimit at the
finite budget, never spins on an empty range and never retries internally.
No sleep, background task, subscription default or trading integration.

Tests replay the existing real public RPC header/log and metadata fixtures
across separate batches, reject a sink acknowledgment and replay the
same identity, exercise empty blocks and a no-advance tip, and verify
invalid budgets do not contact the source. A source failure is also
tested after earlier acceptance. No new live acquisition is claimed.
This is not an exactly-once or durable-storage implementation, independent
RPC completeness proof, or continuous reconnect qualification.
