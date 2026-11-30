# 1.1.2 — Bounded finalized RPC range acquisition

The opt-in `EthRpcProvider::fetch_finalized_log_batch` method reads
up to eight consecutive Ethereum mainnet blocks after an explicit
caller-supplied header anchor. It checks chain ID and the provider's
finalized tip, re-fetches the anchor, checks every successor's
number, parent hash and timestamp, and binds each log query to the
block hash, never a moving latest range. The batch retains the
header for each height, including empty blocks, and log block hash.
It validates addresses, topics, hex quantities, transaction hashes,
data encoding and removed=false, and rejects duplicate log indices.
Logs are returned in block/log-index order. A malformed response
or failed request discards the entire batch. No cursor is advanced
internally, and no event is emitted. The caller is responsible for
durable acknowledgment and advancing its anchor.

Each HTTP request has a ten-second deadline, with a 2 MiB response
cap enforced while reading chunks. The batch accepts at most
4096 logs. JSON-RPC version, response ID, and error status are
checked. A finalized tip behind the anchor or inconsistent with
an observed header is refused. A tip at the anchor returns an
empty batch. The legacy RPC and subscription APIs are unchanged.

## Retained evidence

On 2026-11-30 UTC, the racknerd runner queried
https://ethereum-rpc.publicnode.com for chain ID, finalized tip,
anchor 0x194c5cb and two consecutive block headers, and obtained
one Uniswap V3 swap per block via blockHash-filtered eth_getLogs.
Both logs were nonremoved, with matching block hashes, addresses
and topics; the headers' parent links matched. The retained JSON
fixture records the source, retrieval time, header projections,
and returned log values. The fixture is replayed via wiremock,
alongside tests for no advance, bounds, ordering, inconsistent
headers, wrong chain, and malformed logs.

This is single-provider evidence, not independent attestation
or a proof that the RPC provider returned every matching log.
When the tip is beyond the bounded range, the unqueried suffix
is not independently linked to the returned batch. No claim
is made about arbitrary chain forks, provider omissions,
durable cursor storage, reconnect, polling cadence or live
trade emission. The opt-in V3 normalization work is separate.
No trading or existing subscription defaults changed.

Verification: pinned Rust 1.99.0 formatting and diff checks
passed locally; hosted compilation, tests and Clippy pending.
