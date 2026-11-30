# Bounded DEX capture gateway companion (1.1.2, #230)

`apexes-dex-capture` is a separate executable in the market-data gateway
crate. Do not change Binance gateway defaults, instrument routing,
`/market` protocol, PID handling, or the existing lossy trade table.
The companion is a read-only on-chain capture process that archives
normalized finalized V2/V3 batches; it does not place orders or broadcast.

One explicit JSON config (64 KiB maximum) supplies protocol, exact token
configuration, independently selected initial anchor, absolute existing
journal directory, 1–1024 rounds, 1–8 blocks per round, 0–8 consecutive
transport retries, and 1–60,000 ms delay between rounds. Lowercase
canonical header hashes and whole-second nonnegative timestamps are
required. Endpoints come from `APEXES_DEX_RPC_URL` and
`APEXES_DEX_CLICKHOUSE_URL`; no default provider, secret on CLI, or
endpoint URL in capture errors. HTTP/HTTPS only; no WebSocket required.

Before journal open, hold an OS exclusive advisory lock on
`.capture.lock` in the caller-owned local Unix directory. Other processes
using the companion cannot share that journal. Keep the lock file in
place; never unlink it while another process might hold it. Other
writers bypassing this protocol and network filesystems are unsupported.
Open/recover the exact source-bound journal. Connect to the configured
ClickHouse endpoint with a bounded initialization timeout and verify all
retained records from offset zero before doing any RPC polling. Each
round runs one validated journal cycle (with bounded transport retries,
1–30 second backoff), then exports and verifies all pending records.
The in-memory offset is merely a hint within this invocation; restart
always rechecks the archive. Stop on any validation, journal or archive
failure; do not automatically retry ambiguous writes. Pacing occurs
between all rounds, including caught-up rounds. Journal caps remain
8 MiB and 1024 batches; no automatic deletion or unbounded service.

A normal exit means all selected rounds and retained batches were
verified. Nonzero exit or interruption means inspect the journal and
reconcile the same ClickHouse endpoint before explicitly rerunning.
An OS signal can interrupt a request; an ambiguous archive outcome
must not be interpreted as a negative acknowledgment. No physical
uniqueness, multiwriter, multi-replica, or general exactly-once claim.

## Example configuration

Use the retained finalized V2 fixture as a reproducible starting point.
Replace the directory with an existing exclusively owned local path.
Do not reuse a directory with another initial anchor or pool.

```json
{
  "protocol": "v2",
  "trade": {
    "symbol": "WETH-USDC",
    "pool_address": "0xb4e16d0168e52d35cacd2c6185b44281ec28c9dc",
    "base": {
      "address": "0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2",
      "decimals": 18
    },
    "quote": {
      "address": "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48",
      "decimals": 6
    },
    "base_token": "Token1"
  },
  "initial_anchor": {
    "block_number": 26529236,
    "block_hash": "0xcaea0ae10f93a2336fcf7826af82c236e0a424d3a51c1d00e97d2f3031cf143c",
    "parent_hash": "0x5388daf5d5fc3ee29c9c65673c0a9478006c1216c7ed41e6dc18307e94dc5686",
    "timestamp": "2026-11-30T16:17:35Z"
  },
  "journal_dir": "/absolute/path/to/exclusive-dex-journal",
  "rounds": 1,
  "blocks_per_poll": 1,
  "max_consecutive_retries": 2,
  "poll_delay_ms": 1000
}
```

```sh
mkdir -p /absolute/path/to/exclusive-dex-journal
# Set both environment variables using your local configuration.
cargo run --locked -p apexes-market-data-gateway --bin apexes-dex-capture -- --config /absolute/path/to/capture.json
```

## Verification

- Public RPC read-only probe from runner-racknerd at
  2026-11-30T21:24:14.016832Z: chain ID 1, finalized height 26530698
  (hash 0x1aa32e66b5e26e4788b3164e443360afd0026af31b8d69dbe85d9794aeda4ab9),
  historical parent 26529236 and block 26529237 matched all four
  header fields from `uniswap-v2-finalized-swap.json`; `eth_getLogs`
  by the retained block hash, pool and topic returned the identical
  single log. These calls verify endpoint data, not Rust transport
  recovery or storage execution.
- Unit regressions validate explicit config bounds and exclusive locking.
- The ignored ClickHouse regression runs in hosted CI with the retained
  RPC fixture through wiremock; it recovers an unarchived committed
  batch, avoids repolling historical logs and fails before RPC on an
  archive conflict. Local compilation still requires a C linker.
- Full shared `/market` routing, historical trade-reader integration,
  Rust real endpoint reconnect qualification and retention remain open.
