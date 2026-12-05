# 1.4.1 — Explicit fallible Alpaca trade-message batches

Part of #236. The existing explicit IEX adapter validates an entire
WebSocket text message before emitting normalized trades. Individual
trade consumers cannot distinguish the boundaries of those admitted
messages. This opt-in API exposes the same admitted boundaries without
creating another parser, transport, startup policy or background queue.

## Public interface

Use the existing explicit credential constructor and validated instrument
scope. The alpaca module exposes TradeBatchStream and TradeBatch:

```rust
let mut batches = provider.subscribe_trade_batches(&instruments).await?;
while let Some(item) = batches.next().await {
    let batch = item?;
    for trade in batch.trades() {
        // Consume an admitted normalized trade.
        // Handle application persistence separately.
    }
}
```

The example assumes a surrounding fallible async function and
futures::StreamExt in scope. Use subscribe_trade_batches_with_startup_trace
for the same admission result plus its redacted startup trace, including
failed admission.

Each successful batch has a one-based, checked u64 ordinal local to
this subscription and a nonempty owned vector of normalized TradeEvent
values. Read the slice with trades(), or consume it with into_trades().
The ordinal is not a source sequence, trade ID, replay cursor or
cross-subscription correlation. A new admission starts at one.

## Admission, order and bounds

A complete WebSocket text message is decoded with the existing
256-KiB message and 1024-row limits. Every row must normalize against
the selected IEX and listing scope. No valid prefix is returned when a
later row refuses, including a correction, cancellation, remote error
or malformed trade. No ordinal is consumed by an invalid message.
Ping/pong traffic is handled by the existing read path, not counted as
trade batches. Empty arrays, binary frames and unexpected controls
still terminate the stream.

The original exact decimal and nanosecond parsing, explicit source
exchange and tape restrictions, unknown aggressor side, source trade
IDs, in-message order and duplicates are preserved. Batch boundaries
are normalized transport observations, not raw wire bytes, venue
transactions, time buckets or proof of exchange sequencing.

The stream is pull-driven. It retains at most the admitted current
message and the existing socket buffers, not an unbounded history.
Consumers own their returned batches and must bound any retained
application history themselves. The individual-trade API now
flattens the same admitted batches in order without a second trade
vector. It drains the pending batch before requesting another one.
The legacy MarketDataProvider adapter and observation/reconnect report
schemas remain unchanged. A bounded individual-trade observation may
still stop partway through an already validated batch.

## Connection lifecycle

Both APIs use the same one-connection semaphore across provider clones.
The existing admission timeout, bounded transient startup retries,
redacted failure classification and idle timeout are unchanged.
Dropping a pending startup future or stream releases its resources.

A terminal failure is emitted exactly once and releases the socket
and connection permit before the error is returned. An explicit new
subscription may therefore be attempted even if the failed stream has
not been polled again or dropped. The old stream remains fused at EOF.
A new admission is not automatic reconnect or proof of service-side
connection release; upstream can still refuse or rate-limit it.

Cancelling a pending next() future without dropping its stream retains
the in-flight read and the connection permit. Resuming that stream
continues the same read, including its original idle deadline.
No independent stream can acquire the permit during that period.

## Validation and limits

Loopback tests exercise admitted message boundaries, interleaved
listing scopes, duplicate IDs, exact message row bounds, atomic
refusal, terminal permit release, shared admission across APIs,
cancelled startup, cancellation/resumption and drop of pending reads.
The unchanged single-observation and reconnect suites continue to
exercise the original report contracts.

No live provider was accessed. Normalized message admission does not
prove source completeness, correction-free history, exact upstream
rate-limit semantics, independently attested provenance, continuous
reconnection or execution authorization. Genuine authorized market
data and qualification evidence remain necessary to close #236.
