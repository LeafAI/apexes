# Opt-in finite JetStream capture (8.3, #240)

The gateway crate includes a separate Unix-only `apexes-jetstream-capture` binary, leaving the existing `/market` WebSocket gateway and its default run target unchanged. It consumes raw events from the existing Binance Spot provider for exactly one network and symbol. A bounded JSON config explicitly selects all settings; for example:

```json
{
  "network": "testnet",
  "symbol": "BTCUSDT",
  "stream": "binance-testnet-market",
  "producer": "binance-testnet-feed",
  "outbox_dir": "/var/lib/apexes/testnet-feed",
  "max_events": 100,
  "idle_seconds": 30,
  "publish_timeout_seconds": 5
}
```

Pre-provision the stream with the exact subject `apexes.market.v1.binance-testnet-feed`, file storage, limits retention, discard-new, positive byte/message/age limits, nonzero duplicate window and message capacity at least the envelope bound (256 KiB). Allow the client to inspect the stream and publish. Both stream and producer names must use `binance-mainnet-` or `binance-testnet-` consistently. Each producer namespace belongs to one outbox. The operator controls the NATS deployment, retention, credentials and access rights; names are not authentication. Provide `APEXES_CAPTURE_NATS_URL` (TLS for remote endpoints; plain NATS only on IPv4 loopback) and `APEXES_CAPTURE_NATS_TOKEN` through environment; no default endpoint, discovered server redirect, or automatic provisioning. Use `cargo run --locked -p apexes-market-data-gateway --bin apexes-jetstream-capture -- --config /path/to/capture.json --create` only for a new producer in an empty private existing directory. Omit `--create` on subsequent runs. If an ambiguous submission is pending, explicitly reconcile and authorize retry with `--retry-pending`; identical bytes and message ID are retained. Recovery precedes upstream subscription. A failed submission, invalid observation, deadline or early EOF stops the process; no fallback or implicit application retry. Successful completion counts only newly captured events, not recovered events.

The finite event bound is 1–1024, idle timeout 1–60 seconds, publish deadline 1–30 seconds. Outbox file operations remain synchronous. This is a bounded qualification/capture companion, NOT a production continuous lossless source: the existing Binance provider uses unbounded internal channels and its own reconnect behavior, and exchange observations before durable staging may be lost; a restart does not backfill missed exchange events. No engine integration, external effect atomicity, production queue bounds, exchange-source deduplication, or cross-host failover is claimed. Stream config is checked at startup, not continuously. Operator must ensure configuration stability and sufficient retention. The existing isolated broker tests qualify the underlying publisher/outbox, while the new synthetic provider tests qualify orchestration, fail-closed submission, explicit retry before subscription, network isolation and finite capture. No live exchange capture or new real-server end-to-end companion qualification has been performed. Hosted CI required for compilation/testing because local runner lacks cc.
