# Native finite shadow workload under the fenced supervisor (#274)

The existing canary supervisor accepts a reviewed native executable and
configuration, verifies the selected artifact/configuration digests,
records a process identity and fence, and releases its startup gate.
The new `apexes-shadow-workload` binary implements that exact launch
contract. It does not change the policy coordinator or grant a live
release any execution authority.

Build:

    cargo build --locked -p apexes-engine --bin apexes-shadow-workload

Stage the executable as the selected release's artifact using the
existing artifact preparation process. Its selected configuration is a
JSON file with exactly these fields:

    {
      "version": 1,
      "health_port": 18765,
      "viewer_token_sha256": "INDEPENDENT_SHA256_OF_VIEWER_TOKEN",
      "strategy_source": "function on_market_event(event, ctx) { return []; }",
      "strategy_sha256": "SHA256_OF_EXACT_UTF8_STRATEGY_SOURCE",
      "instruments": [{
        "symbol": "BTCUSDT", "market_type": "Crypto", "venue": "Binance",
        "asset_class": "Spot", "base_currency": "BTC", "quote_currency": "USDT",
        "tick_size": "0.01", "lot_size": "0.0001", "multiplier": "1"
      }],
      "initial_balances": {"USDT": "10000"},
      "events": [{
        "Trade": {
          "symbol": "BTCUSDT", "venue": "Binance",
          "price": "42", "quantity": "1", "side": null, "trade_id": null,
          "timestamp": "2026-01-01T00:00:00Z"
        }
      }],
      "maker_bps": "1", "taker_bps": "2"
    }

Use a high-entropy dedicated viewer token held separately from the
selected configuration; only its SHA-256 is stored by the workload.
The source and input events are trusted reviewed bytes, not an
untrusted-script sandbox or an independently authenticated feed.
Use a fresh private work directory per evaluation and one independently
selected port per process. The same fixed port cannot be shared by
multiple concurrently running workloads; this is not a live cohort
routing implementation.

The native process requires both --shadow-only and --orders-disabled
and the corresponding three supervisor environment controls, exact
absolute config path, positive canonical fence and valid release/workload
identity. The environment binding is not an authentication mechanism
against arbitrary same-user process launches; trust the supervisor and
its selected artifact/configuration provenance.

Inputs are bounded to 8 MiB, 16 Spot instruments and 1024 selected
nondecreasing-time observations. Trades, BBO quotes and bounded
two-sided full depth snapshots are supported. Depth levels must be
strictly ordered, positive, noncrossed and bounded to 256 per side;
incrementals, invalidation, foreign instruments and unsupported
products refuse. The trusted Drift source is independently digest
checked and must not opt into consumer-time timers. The existing
finite paper runner uses historical event time and the real simulated
matching/EMS/risk stack; no exchange order adapter, live account or
market-data connector is constructed.

Before evaluating, bind literal IPv4 loopback at the selected port.
On successful evaluation exclusively retain shadow-report.json and
then shadow-receipt.json (0600, synced file and directory). The receipt
binds the consumed configuration digest, strategy source digest,
release/workload/fence, input count, simulated fills and exact retained
report digest. Existing outputs refuse. An interrupted write may leave
a partial file; an incomplete pair is not successful evidence.
The output does not claim byte-deterministic reports across executions.

The workload remains alive after successful completion for the
supervisor's normal process fencing/stop. GET /canary/shadow-receipt
returns the completed receipt to the configured bearer only.
GET /canary/healthz uses the existing health projection and always
returns 503 not_ready even after a successful shadow evaluation.
No managed readiness, reconciliation, live feed coverage, deployment
or real order authority is inferred from the offline workload.
Missing, invalid or ambiguous bearer credentials refuse. Responses
are no-store; no mutation or order route is provided.

## Actual native qualification

On Linux the engine integration test invokes the existing supervisor
with a disposable policy journal and real compiled native artifact:

    cargo test --locked -p apexes-engine --test native_shadow_workload

Or select an already built executable explicitly:

    python3 -B scripts/qualify_native_shadow_workload.py \
      --binary target/debug/apexes-shadow-workload

The test stages exact bytes, starts through the real supervisor,
feeds six selected observations including full depth, confirms
nonzero simulated fills and exact report/receipt binding, exercises
authenticated health and read-only receipt access, and fences the
actual native process on stop. Additional subprocess drills refuse
invalid launch/configuration/observation selection, a busy port and
existing output. Local verification rebuilt the changed binary and
six dependent workspace crates with compatible cached dependencies,
passed strict targeted Clippy and exercised the actual supervisor.
Hosted workspace CI remains required.

Live feed duplication, cohort routing, real deployment switching,
multi-host fencing and exchange/account reconciliation remain
unqualified and must not be inferred from this finite local drill.
