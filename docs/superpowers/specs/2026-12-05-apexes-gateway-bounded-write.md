# 8.4 — Bounded market WebSocket writes

Refs #269. The depth cache and its snapshot/subscription critical section
do not await network writes. A client that stops consuming can nevertheless
leave its socket handler stuck in a pending sink operation indefinitely,
preventing it from observing a wrapped broadcast ring or source closure.
This change bounds that handler's outbound operations without introducing
a per-client queue, new wire envelope or cache semantics.

## Contract

A five-second monotonic deadline covers each asynchronous WebSocket send
(including sink readiness and flush together) and each explicit Pong
flush. It applies to cached snapshot frames, historical replay frames,
live events, and best-effort Close frames. The deadline is not renewed
when the sink transitions from readiness to flushing. Healthy operations
retain their order and existing bare JSON serialization.

An ordinary sink error or deadline expiry ends the data forwarding
session with the existing send_failed audit reason. The sink is poisoned
before the first await and remains unusable after error or cancellation.
A partially written frame may have reached the peer; do not retry it,
send a second frame or claim a clean close on that connection. Reconnect
and re-establish the existing snapshot or replay contract.

When the broadcast receiver reports lag, the existing lagged reason and
skipped count are retained. The attempt to send a Close frame is also
bounded, and failure of that attempt does not replace the original
lagged, source_closed, replay_unavailable or replay_failed reason.

## Observability

The protected metrics endpoint adds the label-free counter
apexes_gateway_client_write_timeouts_total. It counts outbound
operations whose configured deadline expired, including a close
attempt. It does not count ordinary I/O failures or externally cancelled
futures. It is not an estimate of the number of skipped market events.
The existing audit schema and receiver lag counters are unchanged.

## Qualification

```sh
cargo test --locked -p apexes-market-data-gateway --lib server::write_deadline
cargo test --locked -p apexes-market-data-gateway --test cache_network_load
```

Ten new deterministic virtual-clock tests use controllable sinks to
exercise readiness and flush stalls, a combined operation deadline,
successful backpressure recovery, ordinary failure, cancellation,
bounded close and Pong, and simultaneous healthy and stalled live
forwarding through the actual broadcast forwarding loop. The healthy
consumer receives every synthetic frame while the stalled connection
cannot forward a suffix after timing out. Receiver-reported lag retains
its original reason even when the close operation stalls.

The existing loopback WebSocket suite remains the actual transport
regression boundary. This slice does not establish kernel TCP buffer
saturation behavior on a production network or a real-time failover
SLA. A per-operation timeout is not an overall session, replay query,
serialization, audit sync or scheduler latency bound. No production
data, external services or exchange connectivity are used.
Issue #269 remains in progress.
