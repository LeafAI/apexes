# Source-pinned Futures demo operator plan (#825)

The dedicated futures-demo-operator binary and
scripts/run-futures-demo-operator.sh provide an explicit bridge from
operator-selected Drift source and limits to the combined canonical
Futures ownership/OMS schema. This does not change the existing Spot
engine or operator launch config. It does not invoke strategy callbacks,
dispatch an intent, or authorize resuming an unresolved session.

## Plan configuration

Create a local JSON file with all of the following fields. Substitute
the actual independently selected SHA-256 fingerprints, exact source
path, risk values and dedicated database identities.

    {
      "product": "binance-usdm-demo",
      "strategy_path": "strategy.drift",
      "source_sha256": "<64 lowercase hex characters>",
      "parameters": {},
      "symbol": "BTCUSDT",
      "leverage": 2,
      "margin_mode": "isolated",
      "minimum_available_usdt": "100",
      "max_order_notional_usdt": "50",
      "max_position_notional_usdt": "100",
      "fee_reserve_rate": "0.01",
      "credential_sha256": "<64 lowercase hex characters>",
      "migration_database_sha256": "<64 lowercase hex characters>",
      "runtime_database_sha256": "<64 lowercase hex characters>"
    }

The values are illustrative, not recommended trading parameters.
Use the source file SHA-256 and the credential fingerprint defined by
the gateway (SHA-256 of UTF-8 binance-usdm-demo: followed by the API key).
Do not log or put the API key/secret or database URLs in the plan.
The configuration uses exact decimal strings; duplicate parameter
names, unrecognized fields, numeric JSON parameters and unsupported
products are refused. Relative strategy paths are resolved relative to
the config file. Both the config and source reads have size bounds.
The independently pinned source is hashed on the exact bytes parsed by
the retained Drift instance. Parameters are sorted and canonicalized,
then combined with the source in a versioned strategy digest. Dispatch
limits are bound using the existing gateway digest; credential,
contract, leverage, margin mode and minimum collateral remain bound
by the canonical owner. The plan validates construction but does not
qualify strategy behavior, performance, callbacks or checkpoint state.

## Explicit commands

    scripts/run-futures-demo-operator.sh plan demo.json
    scripts/run-futures-demo-operator.sh inspect-db migration
    scripts/run-futures-demo-operator.sh inspect-db runtime
    scripts/run-futures-demo-operator.sh provision demo.json <COMMON_CONFIRMATIONS> --confirm-migration-db-sha256 REVIEWED_MIGRATION_DB_SHA256
    scripts/run-futures-demo-operator.sh observe demo.json <COMMON_CONFIRMATIONS>

COMMON_CONFIRMATIONS denotes all four explicit flags:
--confirm-product binance-usdm-demo, --confirm-owner-sha256,
--confirm-runtime-db-sha256 and --confirm-plan-sha256, using independently
reviewed digests. See the setup confirmation specification. Provision
also requires the independently reviewed migration database digest.

plan is entirely offline, with no database or exchange request.
inspect-db reads the selected dedicated connection fingerprint only;
verify the intended DB, schema, role and server independently before
pinning it. A fingerprint is not attestation against an impersonating
server. Use separate migration and runtime principals and URLs:
APEXES_FUTURES_DEMO_MIGRATION_DATABASE_URL and
APEXES_FUTURES_DEMO_DATABASE_URL. No generic database fallback.

provision requires a precreated empty canonical schema under the
independently pinned migration principal. It atomically creates the
ownership, existing OMS and immutable baseline relations. It cannot
adopt an existing schema or grant privileges automatically. The
administrator must grant the runtime principal only the following
schema-local privileges (with the actual schema and role):

* USAGE on the schema; SELECT on all its tables.
* UPDATE(epoch,phase,session_id) on futures_demo_owner.
* INSERT(id,symbol,venue,asset_class,side,order_type,quantity,price,
  leverage,margin_mode,filled_quantity,status,created_at,updated_at,
  submission_state,reduce_only) and UPDATE(exchange_order_id,status,
  filled_quantity,updated_at,submission_state,terminal_delivery_seq)
  on orders.
* INSERT(id,order_id,exchange_trade_id,symbol,venue,side,price,quantity,
  fee,fee_currency,filled_at,futures_realized_pnl_usdt) on fills.
* INSERT(singleton,owner_sha256,epoch,session_id,wallet_usdt,
  available_usdt,observed_at_ms) on futures_demo_startup_baseline.
* USAGE on oms_terminal_delivery_seq and fills_delivery_seq_seq.

The runtime principal must not own the database, schema or tables,
inherit roles, have other DML, DDL, table/column mutation or sequence
UPDATE/SELECT privileges. The real runtime claim validates these grants.

observe requires dedicated demo API key/secret in
APEXES_FUTURES_DEMO_API_KEY and APEXES_FUTURES_DEMO_API_SECRET.
The actual account fingerprint must match the plan before claiming
the independently pinned runtime database. It claims only an idle
combined baseline writer, starts the fixed demo private stream,
observes owned flat startup and checks quiet stream/ownership before
finishing the never-armed read-only session. No baseline is fabricated
and no order is submitted. If observation or release fails, inspect the
original marker; do not reset it or use another schema.

All commands explicitly report strategy_execution_enabled=false.
Actual strategy event-loop integration, fill/callback lifecycle, safe
armed finalization and authenticated demo qualification remain
outstanding. Unit tests cover source substitution, exact canonical
parameter/risk identities, unknown/duplicate fields, unsupported
products, credential scope, file bounds, retained parsed source and
CLI refusal of implicit trading. Local formatting, shell syntax and
invocation checks passed; hosted Rust CI remains necessary.
