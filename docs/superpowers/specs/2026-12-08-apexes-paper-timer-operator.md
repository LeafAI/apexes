# Standalone fresh-paper timer operator (#252)

The dedicated `apexes-paper-timers` binary connects an explicitly
selected Spot testnet gateway to the fresh-paper timer API. It does not
replace the normal engine's monitored paper launch, enable live
execution, or reuse a checkpoint. No exchange credentials or order
gateway are consulted.

Build:

    cargo build --locked -p apexes-engine --bin apexes-paper-timers

Select an independently reviewed JSON configuration such as:

    {
      "version": 1,
      "gateway_url": "ws://127.0.0.1:9001/market",
      "network": "testnet",
      "instruments": [{
        "symbol": "BTCUSDT",
        "market_type": "Crypto",
        "venue": "Binance",
        "asset_class": "Spot",
        "base_currency": "BTC",
        "quote_currency": "USDT",
        "tick_size": "0.01",
        "lot_size": "0.0001",
        "multiplier": "1"
      }],
      "initial_balances": {"USDT": "10000"},
      "maker_bps": "1",
      "taker_bps": "2",
      "duration_secs": 60,
      "max_event_age_secs": 30
    }

The configuration, instrument metadata and exact trusted Drift source
must be independently reviewed. Select the two exact file digests.
The source must opt into fresh notification timers. Prepare an existing
private output directory and independently configure the dedicated
APEXES_PAPER_TIMER_GATEWAY_TOKEN environment variable.

    apexes-paper-timers --config paper.json --config-sha256 "$CONFIG_PIN" \
      --source timer.drift --source-sha256 "$SOURCE_PIN" \
      --output-dir /private/timer-run \
      --confirm run-fresh-paper-timers

Only literal loopback WebSocket endpoints with an explicit port and
exact /market path are admitted. There is no mainnet, Futures, remote
route, URL credential or query fallback. The gateway must announce a
single matching testnet network header. The token is used only for
gateway authentication. The trusted local peer's identity and actual
upstream product/source must be independently established; the network
header is not cryptographic attestation.

The direct terminal stream has no reconnect or broadcast buffering.
Selected malformed, stale, wrong-venue, mark-price or invalidated
depth observations, observed disconnection and heartbeat failures
terminate the session. Unrelated symbols on the shared gateway are
ignored. Closed-bar freshness uses the close, not the open timestamp.
Consumer UTC schedules timer notifications while the connection is
quiet; no synthetic market event or execution callback is invented.

The configured duration is 1–3600 seconds and begins after the gateway
handshake. It authorizes a separate explicit stop signal. A successful
stop captures only observations consumed by that boundary, not frames
still in flight or evidence of complete upstream coverage. Trusted
synchronous script callbacks are not preempted by the duration. A source
failure observed before stop or any callback/capture error refuses.

After acknowledged stop, retain the existing canonical pending capture,
receipt and scope with exclusive file creation and synchronization.
The manifest is written last and binds the independently pinned input
digests and exact output digests. The receipt file digest is available
in manifest.files for independently retaining the selection for the
ClickHouse archive workflow. No existing output is overwritten.
A filesystem failure may leave partial new files without a complete
manifest; do not treat them as a successful capture. This is not a
filesystem sandbox or external custody attestation.

Local tests exercise the actual terminal WebSocket transport and
paper/Drift runner against a disposable peer: quiet wake followed by a
selected closed bar, fully quiet wake, exact evidence revalidation,
no overwrite, stale bar, mark-price, malformed message, disconnect,
wrong/missing/duplicate network identity and pinned input refusal.
No authenticated exchange, production gateway, external storage or
managed recovery is qualified. Full hosted workspace CI is required.
