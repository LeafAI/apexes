# Native authenticated read-only recovery audit (#825)

The gateway already has a bounded authenticated recovery audit for the
original unresolved owner. This increment exposes that existing audit
through the source and native operator launchers. It is not a second
strategy execution path. Do not run it automatically after a failure.

## Preconditions

First complete the local read-only inspection described in the
[native recovery inspection](2026-12-07-apexes-futures-demo-native-recovery.md).
The original durable marker must be execution_unresolved. Retain that
inspection, the original exact plan stdout and source, and the
independently selected product, owner and runtime database identity.
Independently confirm the original positive epoch and nonnil session
UUID. Do not derive these confirmations from an unrelated current
session. An idle or observing marker is not eligible for this audit.

Only an authorized operator with access to the original dedicated demo
account and restricted runtime database should perform the authenticated
action. Use the existing dedicated runtime URL and demo-only API key and
secret environment settings. Do not put the credentials in flags,
reports, command history, GitHub artifacts or issue comments. There is
no Spot, mainnet, migration database, generic database or relay fallback.
If authorized access to the original account is unavailable, retain the
marker and stop; do not use another account.

The native command is:

    python3 -B /private/install/run_futures_demo_native.py \
      --binary-sha256 REVIEWED_NATIVE_SHA256 \
      audit-recovery /absolute/path/original-demo.json \
      --confirm-product binance-usdm-demo \
      --confirm-owner-sha256 REVIEWED_ORIGINAL_OWNER_SHA256 \
      --confirm-runtime-db-sha256 REVIEWED_ORIGINAL_RUNTIME_SHA256 \
      --confirm-plan-sha256 REVIEWED_ORIGINAL_PLAN_STDOUT_SHA256 \
      --confirm-epoch ORIGINAL_EPOCH \
      --confirm-session-id ORIGINAL_SESSION_UUID

The source wrapper accepts the same action and arguments without the
native binary pin. A binary built before this increment will refuse
the new action. Missing, malformed or stale confirmations refuse
before an exchange request; a successful local inspection alone does
not implicitly admit authenticated access.

## What the action does

The operator loads the exact reviewed plan, acquires the existing
read-only recovery guard, and compares the original unresolved epoch
and session before accessing credentials. It checks the selected
credential and configuration identity against the original owner.
The gateway uses its existing bounded authenticated known-order
audit, matching the complete committed local prefix to remote order
and trade observations and validating the remote suffix. It also
verifies the supported account/position scope and obtains repeated
settled account samples. The underlying gateway deadlines and refusal
conditions remain in force; a working order, unknown history, changed
snapshot, or lost lock is not treated as absence.

The versioned output embeds the original durable local snapshot and
the gateway's remote known-order evidence. For each order it retains
the exchange identity, status, executed quantity, observed update
time and uncommitted fill suffix (including realized PnL and fees).
It separately records the projected signed position, total realized
PnL, fees, missing-fill count, and observed account values. Wallet
baseline arithmetic agreement is explicitly distinguished from
complete income or exchange history verification. A successful report
describes bounded observations, not an atomic exchange snapshot or
independent proof that no transfers, funding or external orders occurred.

No suffix is committed, no order is placed or cancelled, no listen
key is created, no owner epoch is advanced, and no armed marker is
released. Resume, automatic restart and strategy execution remain
explicitly unauthorized. Keep the original durable state and use an
independently qualified finalization procedure if one becomes
available. Do not infer that successful audit permits trading again.

Keep the exact output private: it contains sensitive account balances,
session and order identifiers, and journal history. A refusal or
interrupted audit produces no positive report. Reinspect the original
marker before any further action; do not retry indiscriminately.

## Verification boundary

Offline Rust tests verify exact epoch/session and plan admission,
denial of release/resume authority and preservation of report values.
Native wrapper and both macOS installed-binary qualification jobs test
the explicit marker and runtime argument boundary. The disposable
PostgreSQL fixture exercises actual compiled operator refusals for
idle/observing owners, wrong unresolved epochs/sessions, and a missing
dedicated credential on the correct unresolved marker. Both original
and staged executables must leave the original owner, orders, fills,
sequences and ACLs unchanged. No positive authenticated request is
made by the tests. Actual authenticated demo account qualification is
still outstanding and requires explicit authorized access.
