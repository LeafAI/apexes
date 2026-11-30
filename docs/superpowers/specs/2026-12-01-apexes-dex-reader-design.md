# Verified historical finalized DEX prefix (1.1.2, #230)

The archive stores exact normalized batch JSON rather than lossy legacy
trade-table rows. This increment exposes `finalized_dex_source_id` and
`read_finalized_dex_prefix` from `apexes-market-data-chain`. A consumer
supplies the exact original protocol (`SwapProtocol::V2` or `V3`),
`V3TradeConfig` and initial `ChainBlockHeader` to reconstruct the v1 source
identity; existing archived keys are unchanged. The caller must also
supply the expected committed prefix length, 1–1024 batches.

```rust,ignore
let key = finalized_dex_source_id(SwapProtocol::V2, &trade_config, &initial_anchor)?;
let batches = read_finalized_dex_prefix(&store, &key, expected_batches).await?;
```

The reader performs no journal access or inserts, uses the same
single-endpoint ClickHouse store as the writer, and reads ordinals from
zero in order. Every requested row must exist and have exactly one
logical payload (identical physical duplicates collapse). Aggregate
payload bytes are capped at 8 MiB and the operation at 120 seconds.
Before returning any data, re-decode exact canonical JSON and apply the
same journal snapshot validator: contiguous anchors and parent links,
finalized range bounds, normalized positive trade quantities/prices,
matching symbol and venue, valid IDs and no duplicate ID across batches.
Unknown/noncanonical payloads, missing rows, conflicting identities and
failed or timed-out reads yield an error without partial results.

The result is an ordered vector of typed batches, retaining original
Decimal values, headers, empty blocks and next anchors. It validates the
stored prefix structurally, not the authenticity of a malicious store or
the current RPC chain; a caller-supplied count is not evidence of the
latest archive tail or upstream completeness. Read from a stable archive
on the same endpoint; no multi-replica or concurrent mutation snapshot
claim. The reader is independent of the existing day-based storage
reader, and it does not enable live DEX subscriptions or route DEX data
through the Binance WebSocket gateway.

Tests exercise source-key compatibility, empty-block progression,
ordinal gaps, mismatched identity, discontinuity, repeated trade IDs and
noncanonical payload rejection. The retained real V2 RPC fixture's
existing ignored ClickHouse integration test now reads the typed prefix,
checks exact quantity/anchor, and refuses a missing next ordinal and
invalid arguments. Hosted CI runs the existing integration gate.
