# Bounded finalized DEX archive WebSocket following (1.1.2, #230)

Extend the existing `--dex-history-config` JSON with `live_poll_ms`
(100–60000); omit it to preserve the immutable history-only behavior.
The same explicit source identity, ClickHouse endpoint, bearer token and
access audit are required. The initial `batch_count` is verified before
startup; with following enabled zero is permitted for an empty prefix
(the first database read then occurs in the following worker).
The immutable HTTP history pages remain fixed at that initial count.

One shared reader queries the next ordinal only, with a ten-second read
timeout. A missing next row is idle, not proof of upstream completeness.
New records undergo the complete existing archive prefix validator before
any publication. Already accepted records are retained locally and assumed
immutable; no cross-replica or malicious-store proof is provided. Use the
same endpoint as the capture writer. The reader bounds retained canonical
payloads to 8 MiB and 1024 batches; encoded stream frames to 32 MiB. Prefix
revalidation is deliberately finite and not a high-throughput design.

`GET /dex/live?from=N` upgrades with the gateway bearer token. `N` is the
next ordinal the client needs, from zero through the current accepted
count. A future ordinal is rejected with HTTP 400; a stopped reader or
32 occupied connections yields HTTP 503. Each text frame is JSON
`{source_id,batch_index,batch}`. Clients must check the expected exact
source identity and ordinal, and persist their own acknowledgement before
resuming. A single retained prefix and shared watch notification provide
ordered replay and subsequent appends without a broadcast lag gap. No
new data means no batch frames; periodic WebSocket pings maintain the
connection. Per-frame sends have a five-second limit; clients must resume
from their own last committed ordinal after interruption. An invalid row,
store failure, timeout or capacity exhaustion stops following and closes
connected clients with code 1011 after the accepted prefix; restart after
reconciliation is explicit. No automatic writer repair or archive pruning.

The existing CI ClickHouse capture fixture gate checks the original
retained V2 batch, then a synthetic empty successor, two clients including
resume from the current tail, invalid cursor/authentication, and closure
on malformed next record. This is finalized archive following, not direct
RPC streaming or proof of live RPC reconnect. Binance `/market` and its
network header are unchanged. Legacy reader wiring remains outstanding.
