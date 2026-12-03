# Running Apexes on the Binance Spot testnet

A short guide to getting one real session running and testing it by hand. Testnet only: virtual funds, separate keys from your Binance account. Mainnet is out of scope here.

## 1. One-time setup

1. **Keys.** `~/.apexes/binance.yaml` (mode `600`) needs your testnet HMAC key:
   ```yaml
   testnet:
     hmac-sha256:
       api-key: <64 chars>
       secret-key: <64 chars>
   ```
   Generate it at <https://testnet.binance.vision/> (log in with GitHub). The launcher script reads it; you never type keys into the app.
2. **Docker** (for Postgres, the order store). On macOS with colima: `colima start`.
3. **Python 3 with `websockets` and `pyyaml`** (`pip3 install pyyaml websockets`), plus the PostgreSQL client (`psql`) on PATH. On macOS, the client is available via Homebrew libpq; on Debian/Ubuntu, install `postgresql-client`.

## 2. Start

```sh
scripts/run-testnet.sh --check   # verifies private key format, existing DB, public clock and rebuilds; provisions nothing
scripts/run-testnet.sh           # starts Postgres if needed, rebuilds the latest code, opens the app
```

The launcher now refuses unsafe credential permissions rather than warning:
the file must be caller-owned, mode 0600, singly linked and regular, with a
non-symlink immediate parent and leaf. The two selected HMAC values must be
64-character alphanumeric strings (quote YAML values if needed). Duplicate
keys and aliases are refused. The key pair is read once and no key fragment
is logged. Keep the credential directory and ancestors trusted and private.

`--check` checks the public Testnet clock, then authenticates **only to the
local default PostgreSQL endpoint**, verifying database `apexes_live` and role
`apexes`. It never starts PostgreSQL, creates a database or opens the app;
it does run the locked release build. If the database is absent, use the normal
launcher to provision the default managed Docker setup, or prepare the
database yourself for an externally managed local server. The normal launcher
creates only the missing named database; it never drops or replaces one.
The local default connection is checked, not a custom URL subsequently
entered in the GUI. This is not database identity attestation.

The unsigned Testnet clock probe uses the fixed HTTPS host, bounded response
size, certificate/hostname validation, address fallback and a 37-second
outer deadline. It refuses samples with RTT above one second, inconsistent
wall/monotonic elapsed time, or absolute offset plus half-RTT uncertainty
above four seconds. Sync the clock and retry if refused. The launcher never
submits an exchange order or validates the API key with an authenticated
exchange request. A successful preflight is not Spot Testnet acceptance
or permission to launch a strategy on mainnet.

For introductory testnet exercises, two example strategies are available, neither a profit machine: `deploy/strategy.example.drift` (a trend-following toy, trades rarely) and `deploy/strategy.mean_reversion.drift` (buys dips and sells the bounce, about 25 round trips a day on ETHUSDT, with a guard against the testnet's garbage prints; its header says what the replay did and did not show). Use the second to exercise orders, fills and the Recent orders panel.

For an opt-in multi-symbol SMA example, select `deploy/strategy.example.scoped.drift`. It uses independent 20-trade SMA windows per venue/symbol instead of the original example's shared window. Use distinct symbols in a single Binance Spot testnet session; position and working-order context remain symbol-keyed, and the engine's risk limits and available quote balance still apply. The existing default and Trend Guard V1 are unchanged. This is a migration demonstration, not a production-qualified strategy.

To start with a different strategy, pass it: `scripts/run-testnet.sh --strategy ~/Downloads/strategy.trend_guard.drift` (any readable file; a relative path is taken from where you run the script). It only pre-fills the Launcher's **Strategy file** box. You still press Launch, and can change the file there. Typos are caught before anything starts.

The window has a **Launcher** tab and one tab per open session. In **Launcher**: leave **Testnet** selected, keep `BTCUSDT` and `deploy/strategy.example.drift`, press **Launch on TESTNET**. It takes 10-20 s (the engine reconciles with the exchange first); the new session's console then opens by itself.

**Windows and tabs.** Open as many sessions as you like (**Open console** in the Launcher list); each keeps its own connection, and switching tabs loses nothing. A coloured dot on each tab shows its health, and a tab says `offline` or `HALTED` without you opening it; the active tab is the filled, underlined one. Closing a tab (the x, middle-click, or Cmd/Ctrl+W) only disconnects the console: the session keeps running.

| Keys (Ctrl instead of Cmd off macOS) | Does |
|---|---|
| Cmd+1 ... Cmd+9 | Go to tab N (1 is the Launcher) |
| Cmd+[ / Cmd+] | Previous / next tab, wrapping |
| Cmd+W | Close the console in front (never the Launcher) |
| Cmd+Shift+L | Cycle the theme: System, Light, Dark |

**The console's layout.** Top to bottom: the environment banner; one status line (connection, a TRADING / PAUSED / HALTED pill, how old the data is, and the controls, with **HALT TRADING** the one red button); the key figures as tiles (Equity, PnL, Drawdown, Exposure, Trades; with holdings from before the session, *Strategy PnL* leads and *From holdings* gets its own tile); the chart card, whose selector switches between **Equity**, each symbol's price, and **All** (every symbol as percent change since its first price, so BTC and BNB can share one axis); then **details** in the main column, with the strategy parameters under it in up to three columns. In a wide window the right-hand column holds, top to bottom, **Recent orders, Positions (with Open orders), Risk limits and Balances** (it scrolls if they do not all fit); in a narrow one there is no right-hand column, so Positions go under Details, Risk limits and Balances sit beside them, and Recent orders goes below; while an asset you hold has no price yet, Equity reads **pricing…** instead of a number; the page scrolls, and the top (banner, status line, HALT) never does.

**Recent orders.** Every order the strategy sends is listed, newest first, with its time, side, quantity, the price it filled at and its outcome: *Filled*, *Partially filled*, *Working*, *Rejected* (a risk limit or the exchange refused it; the reason is printed under the row) or *Closed* (it stopped working without filling). It sits in the empty space to the right of the tables when the window is wide, and under them when it is narrow; drag its left edge to resize. The last 100 are kept. The list is ten orders tall and scrolls for the rest (the column headings stay put), so a busy strategy does not push Positions, Risk limits and Balances off the screen.

**Theme.** The **Theme** menu at the top right (every window) picks System (follows your OS), Light or Dark; the choice is remembered in `~/.apexes/ui.json`. The environment banner stays loud in both: MAINNET red, TESTNET blue. The window remembers its size and position, and will not shrink below a readable size.

You should see a blue banner `TESTNET (virtual funds)`, equity of roughly 10 000 USDT plus the value of the base asset you trade (about 12 000 for ETHUSDT, about 75 000 for BTCUSDT), and the strategy's three parameters `notional`, `step` and `enabled`.

## 3. What to test

| Check | How | Expect |
|---|---|---|
| Banner | Look at the top of the console | Blue `TESTNET (virtual funds)`, never red or `UNKNOWN` |
| Evaluation | Wait a minute | Equity line draws; PnL near 0; fees `-` until a trade |
| Strategy trades | Wait 1-3 min (it needs 20 trades to warm up) | A BUY worth about 20 USDT (for example 0.011 ETH) appears and fills; `Trades` and `Turnover` in the evaluation move |
| Live tuning | Change `notional` to `40`, press **Set** | The table shows the new value; the position grows to about 40 USDT |
| Switch off | Set `enabled` to `0` | It sells down what it holds and stops buying |
| Pause / Resume | Use the buttons | Banner says `STRATEGY PAUSED`; equity keeps updating |
| Halt | **HALT TRADING** (one click) | Red `TRADING HALTED` banner; open orders cancelled; no new orders |
| Resume | **Resume trading** | Needs a second confirming click |
| Survives the window | Close the app, run the script again | The session is still in the Launcher list as `running`; **Open console** reconnects |
| Stop | **Stop** then **Yes, stop** | Session goes `stopped`; **Remove files** cleans it up |
| Risk limits | In the launcher set `Max position per symbol` to a very small value (for example `0.001`), relaunch | Orders are blocked (look for `order rejected by risk checker` in the log) |

The risk limits default to: order value ≤ 100 USDT, order and position size ≤ 1 base unit, 50 orders a day. The demo strategy holds about 20 USDT worth of the symbol (sized by value, so one setting works for BTC and ETH; Binance refuses orders worth less than 5 USDT). Only orders the exchange accepts count against the daily cap.

## 4. Where things are

| What | Where |
|---|---|
| Session log | `~/.apexes/sessions/<id>.log` (the first place to look when something fails) |
| Gateway logs | `~/.apexes/gateways/testnet-<id>.log`, one per gateway (a session on a symbol no running gateway carries starts its own; `ls ~/.apexes/gateways`). Gateways from an older build are in `~/.apexes/market-data-gateway-testnet.log` |
| Audit log (commands, logins) | `~/.apexes/sessions/<id>.audit.jsonl` |
| Per-session control token | `~/.apexes/sessions/<id>.token` (mode 600; generated for you) |
| Orders in Postgres | `docker exec apexes-postgres psql -U apexes -d apexes_live -c "select id,symbol,status from orders order by created_at desc limit 10;"` (live sessions use `apexes_live`; the test suites use and wipe `apexes`) |

Metrics and health are on the engine's port (shown in the launcher): `/healthz`, `/readyz`, `/metrics` (the latter needs the token).

## 5. Stopping everything

- A session: **Stop** in the Launcher (clean). Closing the window does **not** stop it.
- The gateways, once no session uses them: `pkill -f apexes-market-data-gateway`.
- Postgres: `docker compose stop postgres`.

## 6. If something goes wrong

| Symptom | Likely cause |
|---|---|
| `Missing credential variable` in the launcher | Start via `scripts/run-testnet.sh`, not by double-clicking the binary (it sets the variables) |
| `user-data subscription rejected ... -2015` | Wrong/expired testnet key, or a key from your real Binance account |
| `... -1021` / requests very slow | Clock off by more than ~5 s, or the testnet's dead DNS address (see `docs/RUNBOOK.md`); the script prints your offset |
| Launch fails with `live startup recovery failed` | Open orders on the account that this system didn't place (cancel them), or Postgres down |
| Reconcile warnings `-1100` in the log | An order row in the database with a non-Binance id. Live sessions use their own database (`apexes_live`) so test runs cannot cause this; if you see it, remove the row |
| `market data stale ... halted` | No market data for 90 s on testnet (30 s on mainnet). Check the gateway log; resume with **Resume trading** once data flows |
| Everything vanished | The testnet resets periodically: balances and orders are wiped; relaunch |

## 7. What has and has not been verified

Verified against the real testnet by automated tests: launch through the supervisor, authenticated console connection, TESTNET identity, sane equity, Halt acknowledged, clean stop, and real order updates. **Not yet verified, so these are what your testing is for:** clicking through the actual window, a strategy-driven trade, `SetParam` changing a running strategy's orders, the stale-feed halt, restart-and-reconcile, a testnet reset. Please report anything odd with the relevant log lines. Details: `docs/PLAN.md`.


### Retain completed observation timing (offline)

Given an existing canonical durable completed-observation capture, an independently retained `ObservationReceipt` JSON file, and a separately selected scope JSON array of `[venue, symbol]` pairs, run:

```sh
cargo run -p apexes-engine --bin apexes-observation-timing -- \
  --capture capture.json --receipt receipt.json \
  --scope scope.json --output timing.json
```

The command verifies bounded canonical capture bytes and the independently selected receipt/scope, preserves exact observation order and consumer-clock timestamps, and writes a new file without overwriting any existing output. It does not connect to an exchange or database, acquire observations, export account/risk state, or authorize recovery. A write or sync failure is not a successful retention acknowledgement; inspect any resulting file against the independent receipt before use.

Library callers already using the explicit acknowledged stop-capture path can opt into `apexes_live_trading::timing_retention::run_live_trading_with_timing_retention_on_stop` with a new output path. This retains only timing after the existing checkpoint acknowledges success, checking the capture digest, terminal cursor and configured scope. Inspect the returned `retention` result separately from the acknowledged boundary: a retention error does not undo the database commit. The returned capture can be retried with `retain_acknowledged_timing` at a new path, without trading again. Retain the boundary independently; this output is not independent exchange evidence or startup authority. Ordinary engine launch/stop is unchanged unless the following explicit CLI option is selected.

For an already qualified single-use restored live session with `live_observation: "consumer_utc"` in its pinned launch configuration, the engine accepts `--retain-stop-timing-dir <existing-local-directory>` in addition to `--strategy-recovery-receipt` and `--launch-config`. This explicitly selects the coherent checkpoint on graceful stop, not ordinary stop behavior. Choose a trusted local directory outside the database with neither `boundary.json` nor `timing.json` present. Preflight does not reserve names; both files use create-new and sync at stop. The boundary receipt is written with private permissions on Unix, separately even if timing retention fails. Successful stop and both acknowledgements return exit 0. Acknowledged checkpoint with incomplete local retention returns exit 2 and reports both outcomes; do not restart trading to retry. A partial file may remain after failed write/sync. Preserve any retained boundary and investigate before using evidence; these files do not authorize another startup. The database/receipt selection, credential, risk, quiescence and stop preconditions are unchanged. This integration has local binary and library fixture coverage, not a qualification of an actual exchange session.

For read-only public Spot timing qualification (no credentials, orders or database), run:

```sh
cargo test -p apexes-market-data --test public_observation_clock --locked \
  public_spot_trade_and_closed_bar_clock_consistency -- --ignored --nocapture --test-threads=1
```

This opt-in test requires public REST and market-data WebSocket connectivity, bounds each REST request to three seconds and the stream to 30 seconds / 100,000 events, checks local wall/monotonic consistency, and requires three distinct populated one-second bars with earlier observed trades. The exchange time endpoint provides only a coarse consistency comparison (one-second tolerance plus the request bracket), not an independent traceable UTC reference. Initial runner attempts passed REST but timed out on the stream; tracing showed TLS handshake EOF on the legacy Spot endpoint. The opt-in mainnet quiet-bar trade connector now uses the canonical public standard-TLS endpoint. Subsequent public probes passed twice (201 and 209 trades, three populated one-second bars each, both REST brackets passed on each run). Opt-in mainnet Spot ticker subscriptions now share the same public TLS connector. Expanded probes passed twice (29/385 trades, 158/1214 positive non-crossed ticks, three populated one-second bars each; both REST brackets per run). Opt-in mainnet Spot depth now uses the bounded raw synchronizer, preserving native source ranges and invalidating the symbol on terminal failure. Expanded probes passed twice (75/343 trades, 430/904 positive non-crossed ticks, one synchronized depth snapshot each, 24/36 advancing native-range deltas, three populated one-second bars each, both coarse REST brackets per run). These bounded full Spot provider samples do not establish sustained transport reliability, independently traceable UTC, actual quiet-only closure proof or live engine qualification. Legacy trade, ticker and depth modes, testnet and perpetual routes remain unchanged.

For an independent sampled clock consistency check, select a trusted NTP reference and run from the repository root:

```sh
python3 scripts/qualify_public_observation_clock.py --server time.nist.gov
```

This read-only wrapper uses the same resolved UDP endpoint before and after the public Spot probe. It rejects unmatched/unsynchronized replies, RTT over one second, wall/monotonic disagreement over 50 ms, and an offset interval outside ±500 ms after widening for advertised root distance and local sampling tolerance. The probe subprocess is bounded to 180 seconds; DNS resolution uses the system resolver. Retain the combined output and successful exit status together; a first sample alone is not qualification. Plain NTP is unauthenticated and samples do not prove continuous clock accuracy or metrological traceability. It does not change the host clock or authorize trading.

For real public Spot gateway-to-engine subscriber qualification, run:

```sh
cargo test -p apexes-engine --test public_gateway_observation --locked -- --ignored --nocapture --test-threads=1
```

This read-only probe uses the production public provider, authenticated local gateway router and network-checked guarded engine subscriber. After the first shared trade it compares every trade and one-second bar against an independent gateway broadcast receiver in exact order. It requires three distinct populated closed bars after the startup bucket with prior observed trades, bounded by 30 seconds and 100,000 events. No account, order execution, strategy or database is used; this is not a full live session or proof of upstream completeness.

To qualify managed runtime callback and timing retention using real public Spot observations, start the isolated local PostgreSQL test service (not a live trading database), then run:

```sh
cargo test -p apexes-engine --test public_runtime_observation --locked -- --ignored --nocapture --test-threads=1
```

The probe uses a unique PostgreSQL schema, mock execution gateway, zero-order checkpointable strategy, authenticated loopback market gateway and ConsumerUtc observation clock. It explicitly stops after three qualified populated one-second bars, independently reconstructs the receipt from strategy callbacks, verifies the durable checkpoint and timing-only export, and checks zero orders. The runtime is bounded to 35 seconds and 100,000 callbacks. A failed probe can leave its isolated schema or temporary files for inspection. No real account, private execution transport or production launch is qualified.

To qualify timer-only bar closure against the actual public Spot trade transport:

```sh
cargo test -p apexes-market-data --test public_quiet_close --locked -- --ignored --nocapture --test-threads=1
```

The read-only trade-task probe subscribes to LTCUSDC, LINKUSDC and BCHUSDC, requiring three distinct populated one-second bars for which every preceding observed trade for that symbol is earlier than the close. Since the trade-driven path sends the triggering trade first, these closures require the timer path. It checks the two-second grace, causal timestamps and duplicate closes, and bounds the sample to 45 seconds/100,000 events with bounded task shutdown. Sparse activity or unavailable connectivity may cause a failed qualification; the sample does not prove upstream exchange completeness or clock traceability.

### Finalized DEX capture (opt-in)

Run the separate bounded Ethereum DEX capture companion with `cargo run --locked -p apexes-market-data-gateway --bin apexes-dex-capture -- --config /absolute/path/to/capture.json`. Set `APEXES_DEX_RPC_URL` and `APEXES_DEX_CLICKHOUSE_URL` in the environment. See the [configuration and restart contract](docs/superpowers/specs/2026-12-01-apexes-dex-capture-design.md). This does not alter Binance `/market`, and does not provide a DEX WebSocket feed. Reconcile ambiguous storage failures before restarting.

### Finalized DEX historical gateway route (opt-in)

Set `APEXES_DEX_CLICKHOUSE_URL`, `APEXES_GATEWAY_TOKEN`, and `APEXES_GATEWAY_AUDIT_LOG` and add `--dex-history-config /absolute/path/to/history.json` to the existing market-data gateway invocation. See the [history route contract](docs/superpowers/specs/2026-12-01-apexes-dex-history-route-design.md). Authenticated `GET /dex/finalized/0` returns the first immutable verified batch; the response includes the source identity, ordinal and configured prefix count. This is historical replay, not a live DEX feed.

### Strategy timers (opt-in)

Native Rust strategies can opt in to notification-only timers via Strategy::timer_capacity (1–1024), initialize_timers, on_timer and update_timers. TimerRegistration exposes only the current watermark, schedule and cancel. The unified loop accepts this capability only with the live ConsumerUtc observation clock and without checkpoint/capture, control or latency policies. Due callbacks precede a market event at the same observed time; the independent wake does not need a market event. Timer callbacks do not return order intents. Historical replay, managed checkpoint integration and durable timer evidence are not yet supported.

Library callers may use run_unified_event_loop_with_timer_capture with a fresh output slot to retain actual completed timer/market turns. Capture requires the timer-enabled ConsumerUtc configuration, rejects supplemental callbacks, and produces a validated timing-only V1 receipt only after successful completion. The output is not a checkpoint or execution receipt; scope must be independently selected for verification. Limits: 8192 turns, 1 MiB encoded per turn and 64 MiB total encoded turns.

For opt-in finalized archive following, add `"live_poll_ms": 1000` to the DEX history configuration. Connect with the same bearer token to `ws://127.0.0.1:9741/dex/live?from=0`; reconnect from the next acknowledged ordinal. See the [live route contract](docs/superpowers/specs/2026-12-01-apexes-dex-live-route-design.md) for limits, source validation and failure handling. The separate capture process must publish finalized batches into the existing archive.

For explicit live Ethereum V2 retry and journal restart qualification, run `APEXES_DEX_RPC_URL=https://ethereum-rpc.publicnode.com python3 scripts/qualify_dex_rpc_reconnect.py` on a Rust build host. The bounded probe injects one late HTTP 503 and checks recovery against real finalized RPC data; see the [qualification contract and retained endpoint observation](docs/superpowers/specs/2026-12-01-apexes-dex-public-reconnect-design.md). It is not part of the ordinary network-independent test gate.

For historical DEX trades, use `apexes_market_data_chain::FinalizedDexTradeReader` with the explicit archive source ID and prefix count. `read_batch(start_day..end_day)` and `read_range(start..end)` refuse uncovered ranges and preserve exact Decimal precision. For programmatic historical replay, use `apexes_backtest::FinalizedDexMarketDataSource`; see the [trade-reader contract](docs/superpowers/specs/2026-12-01-apexes-dex-trade-reader-design.md). This is block-time history, not a live finality-observation clock.

To use a finalized DEX archive in the engine backtest CLI, add `--dex-backtest-config dex.json` to `apexes-engine --launch-config launch.json`. See the [selection format and restrictions](docs/superpowers/specs/2026-12-01-apexes-dex-backtest-cli-design.md). The archive must cover the entire requested UTC day range.

For timer timing evidence, library callers can encode a successful CapturedTimerTurns via encode_durable(scope) and retain it using retain_verified_new(path, expected_receipt, scope). Independently retain the TimerReceipt and configured scope for later verification. The offline engine utility verifies and retains exact canonical bytes in a new file:

```sh
cargo run --locked -p apexes-engine --bin apexes-timer-observation-timing -- --capture capture.json --receipt receipt.json --scope scope.json --output timing.json
```

The scope file is a JSON array of [venue, symbol] pairs. The utility refuses existing output, mismatched receipt/scope and noncanonical bytes, and syncs file and directory on success. A partial new file may remain after I/O failure; it is not acknowledged evidence. This timing export grants no managed checkpoint, execution or startup authority.

For live DEX retry/restart qualification, dispatch the `DEX public RPC qualification` Actions workflow or explicitly run `APEXES_DEX_RPC_URL=https://ethereum-rpc.publicnode.com python3 scripts/qualify_dex_rpc_reconnect.py --protocol v2` (or `--protocol v3`). The hosted workflow runs both protocols. Inspect the retained run log and require both a successful exit and `qualified: true`. Ordinary CI remains independent of public RPC availability.

For a timer capture that must finish on an explicit stop, use the separate library entry point `run_unified_event_loop_with_timer_capture_on_stop` with a fresh output and a stop receiver. Stream exhaustion or sender closure refuses publication rather than acknowledging a stop. Only successful captures may be retained via the durable timer evidence API above. This stop gate is not encoded as an authenticated stop receipt and does not make the capture a managed checkpoint. Restored live strategy startup currently rejects timer-enabled active or candidate strategies before claiming a checkpoint.

TimerSchedule::snapshot and TimerSchedule::from_snapshot support bounded, structurally validated logical schedule inspection/reconstruction. PendingTimerReceipt binds an independently selected closing schedule to the verified timing transcript, and qualify_pending_timer_replay compares the complete regenerated schedule, including the allocated-ID high watermark. The caller must use an isolated candidate and discard it on divergence. The separate library entry point `run_unified_event_loop_with_pending_timer_capture_on_stop` captures the actual closing pending schedule with completed timing turns and its receipt after an explicit stop. `CapturedPendingTimers::retain_verified_new` and `decode_verified` use an independently selected pending receipt and scope. Empty transcripts, sender closure and stream exhaustion cannot publish the combined evidence. The schedule watermark is the last completed observation, not the wall-clock stop time. No managed checkpoint authority or supplemental callback coverage is granted.

For bounded Eastmoney quote observations, construct `EastmoneyQuotePoller` with explicit venue, code, interval and source-age bound, then call `into_observation_stream(max_attempts, max_consecutive_retries)` and consume the fallible stream. See the [observation stream contract](docs/superpowers/specs/2026-12-01-apexes-eastmoney-observation-stream-design.md). This emits observed quote snapshots only, not executable bid/ask market events. To capture candidate source fields during trading hours, run `timeout 180s python3 scripts/probe_eastmoney_quotes.py --samples 3` or manually dispatch `Eastmoney candidate-field evidence` in Actions. A successful run is prerequisite evidence only, not live reconnect or bid/ask qualification. See the [probe contract](docs/superpowers/specs/2026-12-01-apexes-eastmoney-candidate-evidence-design.md).

The isolated supplemental notification replay API in `supplemental_timer_evidence` verifies an independently selected `SupplementalTimerReceipt` binding the exact supplemental callback rows to pending timer evidence. The `after_turn` anchor denotes completed timer/market turns, including zero before the first turn; callback delivery timestamps do not advance the logical timer watermark. The market closure must reproduce all callbacks internal to market turns. This is a contract for qualifying supplied evidence, not an actual supplemental capture, settlement or managed recovery API. Discard the isolated candidate on replay divergence.

The opt-in `run_unified_event_loop_with_supplemental_timer_capture_on_stop` API captures actual returned inter-turn supplemental callbacks with the closing pending schedule after acknowledged explicit stop. It requires a live consumer UTC clock, timer-capable strategy, fresh output slot, at least one completed timer/market turn and at least one supplemental callback. It does not change callback/acknowledgement order or authorize managed recovery. Capture errors are latched and refuse publication at completion; a dropped stop sender does not acknowledge completion. `CapturedSupplementalTimers::retain_verified_new` verifies the independently selected supplemental receipt and scope before exclusive private file creation and sync; `decode_verified` rejects altered or noncanonical bytes. Use `qualify_supplemental_timer_replay` on an isolated candidate. This evidence records returned notifications, not raw exchange batch completeness, no-op wakes, authenticated stop or durable execution acknowledgement. The caller must reproduce the complete market-turn path, and legacy timer-only capture still rejects supplemental wakes.

Detached direct-Spot timer replay comparison: `CoherentRecoverySelection::inspect_timer_checkpoint_replay` accepts a `timer_checkpoint_inspection::TimerReplaySelection` with an independently retained supplemental receipt, captured supplemental evidence and instrument scope. The selected database boundary must include consumer-UTC market capture and actual fill application prefixes. It compares market-only observations (quiet timer wakes do not advance the managed market cursor), exact direct callback payloads and delivery identities/intent ordinals, then checks the isolated candidate against the selected opening checkpoint and exact closing checkpoint bytes and pending timer state. The supplied market callback must reproduce the full market decision path without side effects. The database is reinspected after replay; the candidate is discarded. This read-only comparison does not publish timer-aware checkpoints or authorize recovery, and cannot establish that the original managed run executed timer callbacks. Existing managed timer startup refusal remains in effect.

The controlled `timer_checkpoint_attachment` library diagnostic encodes a bounded canonical APXTC001 combined market/timer attachment using independently selected checkpoint, execution-prefix and supplemental receipts. Retain `attachment_sha256` independently; `decode_attachment` refuses altered frames, selections and market/identity mismatches. `stage_attachment_rollback` verifies the selected closing checkpoint and attachment, then uses the real OMS atomic checkpoint write transaction with mandatory rollback and locked journal requalification. It never returns an acknowledged checkpoint or authorizes recovery. The 68 MiB combined bound is the existing database limit; callback payload equality and replayed strategy state still require detached inspection. Managed timer startup refusal and the ordinary publication path remain unchanged.

Controlled stop-only `timer_checkpoint_attachment::publish_verified_attachment` verifies separately selected attachment bytes and the actual locked candidate execution journal, replays an isolated strategy to the exact closing checkpoint/pending schedule, then attempts an atomic selected journal write. The caller must establish quiescence/explicit stop and reproduce the full market path without side effects; this API is not wired to managed live timer startup. Retain the independently derived `proposed_boundary` and attachment selection before the attempt; `inspect_verified_attachment` checks the exact committed boundary after reopening the bound store and repeats isolated replay. Failed/uncertain write attempts consume the manager claim; do not retry. No new restoration authority.

Library-only controlled fresh timer run: `managed_timer_stop::run_live_trading_with_fresh_timer_checkpoint_on_stop` requires an independently retained fresh seed matching both constructed timer-enabled strategies, the unused owner-bound empty-history claim, a managed Spot scope and registered ConsumerUtc live observation policy. It captures actual completed turns and quiescent supplemental callbacks at acknowledged explicit stop. The caller supplies isolated market-path replay, a new private proposal file path and an independent digest/receipt retention callback. The runtime syncs the APXTR001 proposal before selected atomic publication. Read it with `timer_attachment_retention::RetainedTimerAttachment::read_verified` using the independently retained digest, then `inspect_verified_attachment` against the bound database and proposed receipt. Proposal retention alone is not acknowledgement; never retry an uncertain write. No engine launch or pending timer restoration, no EMS or market-internal callback qualification, no zero-supplemental-callback publication; failures need normal reconciliation.

Execution-free fresh timer stop can retain explicit empty supplemental v2 evidence only when the independently selected journal confirms zero intent attempts, orders, fills and delivery sequences. The existing nonempty v1 format is unchanged. Offline `timer_continuation::TimerContinuationReceipt` links exact adjacent timer transcripts; replay uses the prior schedule watermark and pending IDs rather than initializing again. `timer_checkpoint_attachment::inspect_committed_timer_continuation` starts from an independently retained committed proposal, checks exact prior state and schedule, then replays a separately selected next segment and verifies its expected checkpoint. This is read-only qualification, not a resumed live session or a committed next checkpoint.

Controlled continuation: `continued_timer_diagnostic::capture_committed_timer_diagnostic` replays a selected committed execution-free checkpoint, verifies its basic ledger and absence of risk state, then captures a new segment through the shared loop with execution disabled. `ContinuedTimerCapture::retain_new` stores detached evidence; `inspect_committed_timer_history` verifies an independently selected ordered historical chain. These diagnostics do not authorize a live restart or publish a new database head.

Detached recovery proposal: use `RecoveryTurnoverReceipt` to select original and proposed execution-free generations, `recovery_lineage_retention::retain_recovery_lineage` for exclusive private retention, and `recovery_lineage_inspection::inspect_recovery_lineage` for read-only committed-boundary and continuation replay qualification. The next receipt is a proposal, not an acknowledgement, and does not grant startup authority.

Lineage account qualification: use `recovery_lineage_account::collect_lineage_account` with the independently selected original boundary, retained continuation, original instrument definitions, selected database identity and trusted read-only Spot source. `LineageAccountReceipt::write_new/read_verified` retain the historical account bracket; `recovery_lineage_account_retention::inspect_lineage_account` requalifies it against the original boundary and isolated replay. The historical bracket is not an atomic exchange snapshot or permission to restart trading.

Recent lineage evidence: `LineageEvidenceAge` selects a positive maximum age up to 60 seconds. `inspect_recent_lineage_account` checks original observation freshness before and after replay. `inspect_stable_lineage_account_pair` requires two independently retained, nonoverlapping recent observations and exact complete wallet equality. Neither operation grants recovery authority or proves continuous exchange quiescence.

Detached timer continuation requires an exact selected market input stream: stale or foreign observations now refuse the capture rather than being silently filtered. Unsupported configuration is checked before original committed-state replay. The committed diagnostic verifies unchanged basic execution-free ledger balances; it does not restore production risk or trading authority.

Offline fee reference qualification: `recovery_fee_reference::FeeReferenceReceipt` retains ordered direct conversion observations with consumer availability time against an independently selected source digest. `execution_rates` reconstructs exact third-asset rates, while `compare_execution_and_closing` compares retained decisions and closing marks to that selected history for the restricted non-external fee path. Source authenticity and completeness must be established separately; the reference receipt is not a restore or trading permit.

For source-bound offline fee qualification, encode a version-1 `FeeReferenceSource` canonical JSON artifact, independently retain its SHA-256 and use `FeeReferenceReceipt::from_source_bytes` and `verify_source_bytes`. `compare_source_with_ownership_and_closing` additionally checks independently supplied opening/closing wallets and allocation, exact fill decisions, realized P&L and closing marks. It is a diagnostic comparison, not proof of external provenance, journal completeness or a restore permit.

Read-only committed fee journal inspection: use `CoherentRecoverySelection::inspect_source_bound_fee_journal` with `recovery_fee_journal::SelectedFeeJournalEvidence` containing independently selected reference bytes and digests, opening/closing wallet and allocation, conversion scope, completed observation receipt, terminal/open-order evidence window and inspection time. It requires the selected committed ConsumerUtc capture and actual durable journal; legacy source-clock history is refused. A successful diagnostic is not proof of exchange provenance or a restore permit.
