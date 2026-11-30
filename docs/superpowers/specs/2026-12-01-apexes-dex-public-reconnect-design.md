# Opt-in public DEX RPC retry/restart qualification (1.1.2, #230)

Run from the repository root with a historical-state-capable Ethereum mainnet HTTP(S) endpoint:

```sh
APEXES_DEX_RPC_URL=https://ethereum-rpc.publicnode.com python3 scripts/qualify_dex_rpc_reconnect.py
```

The endpoint is explicit, never a production default. The script first builds the ignored Rust integration test, then binds a loopback read-only forwarding proxy. It limits request count and body sizes, rejects redirects and write RPC methods, and deliberately returns HTTP 503 once on the final hash-pinned quote-token decimals read in the retained Uniswap V2 fixture block. All other replies come from the selected real endpoint. The test uses the production V2 poller and durable journal: it requires the retained trade identity, side, exact quantity and expected price precision, then reconstructs the poller and reopens the journal before processing the actual next finalized block. It asserts continuity and unique trade IDs across both batches. The proxy independently requires exactly one injected failure, a retry beginning at chain ID, two reads of the fixture block logs and exactly one read of a different successor block. Both Rust assertions and the proxy evidence gate must pass for `qualified: true`.

This is a bounded HTTP retry and journal recovery test, not a demonstration of unfinalized subscription reconnect, arbitrary outage tolerance, endpoint trust or complete chain history. External availability, archive state retention, provider quotas and local build prerequisites can cause failure; ordinary CI compiles the ignored test without depending on the public endpoint. The deterministic proxy test runs with `python3 -m unittest discover -s scripts -p test_qualify_dex_rpc_reconnect.py`.

## Retained runner observation (not a Rust test pass)

At `2026-11-30T23:47:20.912829+00:00`, the runner directly queried `https://ethereum-rpc.publicnode.com` for chain ID (`0x1`), finalized tip (`0x194d647`), the fixture parent and block (all four header fields exact), the fixture logs (exact array), the successor (`0x66498fb62d632da6633ed7824a68e15223b0101580b8c86bcb100d28af040bf2`, parent `0x0c6080d74126ffea7292d1cd7e87c42ae503e367188e26866237382037ac5e9a`), and both pool token identities and both token decimal words via EIP-1898 hash-pinned calls (all matched). No RPC errors were observed. This verifies the endpoint prerequisites for the historical fixture, not execution of the Rust retry/restart test. Local compilation remains blocked by missing `cc`; full live qualification remains outstanding until a successful script run is retained.
