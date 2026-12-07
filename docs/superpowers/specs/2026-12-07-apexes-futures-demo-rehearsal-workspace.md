# Portable native Futures demo offline rehearsal (#825)

A staged or CI-installed native operator includes
`prepare_futures_demo_workspace.py`. This is an offline operator workflow,
not a trading launcher, database setup wizard or authenticated test. It
creates a portable private directory with the selected source and exact
configuration, actual offline plan/preparation stdout, and a manifest.
It never calls provision, observe, check-runtime, execute, inspect-recovery
or audit-recovery-income or audit-recovery. It never supplies credentials to the native process.

## Explicit inputs

Use a trusted installed operator, independently reviewed native binary
digest, exact Drift source bytes, and an explicitly reviewed selection
file. Use the dedicated migration and runtime database identity pins
from separately verified inspect-db receipts. The credential fingerprint
is defined in the operator-plan specification; never include an API key,
API secret, relay token, password or database URL in the selection.

The selection file has exactly two objects. The following are illustrative
values and placeholder digest strings, not recommended trading limits or
valid account/database selections:

```json
{
  "plan": {
    "product": "binance-usdm-demo",
    "parameters": {},
    "symbol": "BTCUSDT",
    "leverage": 2,
    "margin_mode": "isolated",
    "minimum_available_usdt": "100",
    "max_order_notional_usdt": "50",
    "max_position_notional_usdt": "100",
    "fee_reserve_rate": "0.01",
    "credential_sha256": "REVIEWED_DEMO_CREDENTIAL_SHA256",
    "migration_database_sha256": "REVIEWED_MIGRATION_DB_SHA256",
    "runtime_database_sha256": "REVIEWED_RUNTIME_DB_SHA256"
  },
  "execution": {
    "duration_seconds": 10,
    "drain_seconds": 5,
    "max_orders": 1,
    "max_market_events": 10,
    "market_source": "direct",
    "drain_policy": "observe-only",
    "relay_port": null
  }
}
```

Every field is explicit. The alternate loopback relay selection requires
an explicit port, never a direct fallback. The source is supplied
separately; the generated config references the retained relative
`strategy.drift`. Exact decimal strings are retained; the actual native
plan's canonical decimals, parameters, risk policy and reconstructed
owner/strategy/configuration identities must match the selection.

Record the selected source and selection digests independently. For example,
macOS `shasum -a 256` or Linux `sha256sum` can hash reviewed local files.

```sh
python3 -B "$INSTALL/prepare_futures_demo_workspace.py" prepare \
  --install "$INSTALL" --binary-sha256 "$REVIEWED_BINARY_SHA256" \
  --selection /path/to/selection.json --selection-sha256 "$SELECTION_SHA256" \
  --source /path/to/strategy.drift --source-sha256 "$SOURCE_SHA256" \
  --output "$HOME/.apexes/rehearsal-1"
```

The directory must not exist. Only the actual selected native executable
via its trusted installed launcher performs plan and prepare-execute.
The tool supplies a stripped environment, bounded process time and
bounded retained stdout. Its offline preparation uses the generated
candidate plan pins only to exercise the offline admission boundary,
not as authorization for a later runtime action.

The manifest is written last; any failure leaves an incomplete directory
for inspection, never an automatic retry or overwrite. The directory is
owner-only, files are owner-read-only, and the original selection/source
bytes are retained. All output is local; there is no credential storage
or network/database discovery.

## Review and reuse

Review the exact retained config, plan and preparation. Independently
record the manifest pin and retain it with the source, selection and
native executable pins. Recheck the private workspace without invoking
the executable:

```sh
python3 -B "$INSTALL/prepare_futures_demo_workspace.py" verify \
  --workspace "$HOME/.apexes/rehearsal-1" \
  --manifest-sha256 "$REVIEWED_MANIFEST_SHA256" \
  --selection-sha256 "$SELECTION_SHA256" --source-sha256 "$SOURCE_SHA256" \
  --binary-sha256 "$REVIEWED_BINARY_SHA256"
```

Verification checks exact member bytes, restrictive permissions and
membership, reconstructs the config and manifest, and independently
reviews both native stdout records against the selected inputs. A
matching manifest is local consistency, not proof of the executable's
provenance, database state, venue state or strategy profitability. A
trusted installation and parent directories are required; this is not
a sandbox against a hostile local owner.

Use the retained `demo.json` and `plan.stdout` only after independent
review and separately authorized setup. Follow the operator-plan,
setup-confirmation, runtime grants, execute and recovery specifications.
No runtime ownership is reserved, and no qualification, release,
automatic restart or order authority is granted. Mainnet stays disabled.
