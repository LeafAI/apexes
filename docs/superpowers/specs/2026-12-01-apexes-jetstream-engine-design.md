# Finite inbox capture and engine trade replay (8.3, #240)

Explicit Unix-local consumer capture and historical engine replay are separate operations. The capture binary binds a pre-provisioned pull consumer using the existing validated JetStream transport, opens or creates the exact local inbox, and commits every validated delivery before acknowledging it. A bounded JSON selection is shared with the engine:

```json
{
  "network": "testnet",
  "symbol": "BTCUSDT",
  "stream": "binance-testnet-market",
  "producer": "binance-testnet-feed",
  "durable": "engine-1",
  "inbox_dir": "/var/lib/apexes/engine-1",
  "prefix_count": 100
}
```

Provision the stream as described in the capture design; consumer must use exact subject filter, explicit ack, deliver-all, one outstanding ack, unlimited redeliveries, and durable file-backed state. Set `APEXES_INBOX_NATS_URL` and `APEXES_INBOX_NATS_TOKEN` through environment. Remote endpoints require TLS; plain NATS is limited to IPv4 loopback. The operator must use a unique durable and an empty private local directory on first capture, with stable broker identity and exclusive ownership. Run:

```sh
cargo run --locked -p apexes-engine --bin apexes-jetstream-inbox -- --config /path/to/inbox.json --create --max-deliveries 100 --timeout-seconds 5
```

Omit `--create` on reopen. Never recreate a lost inbox for an existing acknowledged consumer. At most 1024 delivery attempts per pass, including redeliveries; a 2–30 second pull/ack timeout is explicit. Empty pull ends the pass without claiming completeness. Any delivery, journal or acknowledgment error stops the pass. Committed events survive ack ambiguity, and exact redeliveries can be acknowledged on a subsequent pass. Prefix count is a replay selection, not a limit on capture; inbox capacity remains 1024 events / 8 MiB. The binary reports confirmed acknowledgments and local high-water only. No provisioning, retries of application effects, deletion, pruning or automatic failover.

For replay, stop the capture process and use `apexes-engine --launch-config /path/to/launch.json --inbox-backtest-config /path/to/inbox.json`. Before the session listener or PID marker, validate Backtest mode, one matching Binance crypto Spot instrument, and no depth, live observation or event latency policy. Reject missing or corrupt inbox, incomplete prefix, invalid selection, conflicting DEX/recovery CLI selection, and zero selected trades. Read the exact prefix under the exclusive inbox lock, select only Trade events in the configured half-open UTC date range, stable-sort by exchange timestamp (equal timestamps preserve producer sequence), and replay through the existing in-memory historical source. No NATS access or ClickHouse fallback occurs on this path. The local inbox open may clean uncommitted staging as usual; no new committed events or broker acks occur in replay. Default launch and source selection remain unchanged. Prefix can be replayed independently of any ambiguous broker ack because the application effect of receipt is durable local retention.

This is intentionally trade-only event-time replay of a finite captured sample, not a complete exchange-day archive, sealed provenance/SessionIdentity attestation, original live observation order, deduplicated exchange trade history or exactly-once strategy effect. Captured ticks, bars and depth remain in the inbox but are not replayed. The configured producer identity is not physical source attestation. Keep the selection and inbox as operator-managed provenance. Paper/live engine integration, external-effect atomicity, production backpressure, multi-host partitions and migration remain open. Unit tests exercise selection, incomplete prefix, mode/identity validation and trade time ordering; underlying real-server receipt recovery is already qualified in the message-bus tests. New end-to-end broker-to-engine replay and live exchange evidence remain outstanding. Local runner lacks cc; hosted CI must compile and execute the new tests.
