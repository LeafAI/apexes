# Native public Futures demo relay distribution (#825)

The optional loopback relay is now a separate native installation, without
a Cargo checkout on the target. It is not an operator installation and has
no strategy execution or database authority. The operator's existing v4
package and artifact versions remain compatible. The relay uses the distinct
native-v1 and macOS-artifact-v1 profiles, with its own executable, shared
verifier, launcher and completion manifest. Cross-install selection refuses.

## Build, stage, and verify

From a trusted checkout, build and independently select the exact relay
binary and digest:

    cargo build --locked -p apexes-market-data-gateway --bin apexes-futures-demo-gateway
    python3 -B scripts/stage_futures_demo_native.py --component relay \
      --binary target/debug/apexes-futures-demo-gateway \
      --binary-sha256 "$RELAY_BINARY_SHA256" --output "$RELAY_INSTALL"

Record the manifest digest from separately trusted staging evidence.
The directory must be private and fresh. No overwrite or automatic
cleanup of partial staging occurs. Verify with a trusted source checker:

    python3 -I -B scripts/run_futures_demo_relay.py verify \
      --install "$RELAY_INSTALL" --binary-sha256 "$RELAY_BINARY_SHA256" \
      --manifest-sha256 "$RELAY_MANIFEST_SHA256"

Verification does not execute the selected relay or require a token.
The exact member inventory, sizes, hashes, ownership and modes are
checked using the same bounded manifest/descriptor verifier as the
native operator. This is local integrity verification, not a
publisher signature or authenticated demo qualification.

## Native macOS distribution

Use the existing macOS pack/install utility with explicit
`--component relay` and selected architecture (arm64 or x86_64).
The separate CI artifact is
`futures-demo-relay-macos-ARCH-RUN-ATTEMPT`, containing
`apexes-futures-demo-gateway.tar` and `receipt.json`.
Select the matching trusted commit, workflow run, attempt, architecture
and archive/binary/manifest digests independently of the downloaded
archive. Install into a fresh directory:

    python3 -B scripts/package_futures_demo_macos.py install --component relay \
      --architecture "$ARCH" --archive "$RELAY_ARCHIVE" \
      --archive-sha256 "$RELAY_ARCHIVE_SHA256" \
      --binary-sha256 "$RELAY_BINARY_SHA256" --output "$RELAY_INSTALL"

The existing strict thin Mach-O and deterministic archive member checks
also apply to the relay. The operator archive and relay archive must
not share an installation directory.

## Explicit launch

Configure the dedicated relay token locally. Never put it in a command
argument, archive, receipt or log. In a trusted caller, use:

    python3 -I -B "$RELAY_INSTALL/run_futures_demo_relay.py" launch \
      --binary-sha256 "$RELAY_BINARY_SHA256" \
      --manifest-sha256 "$RELAY_MANIFEST_SHA256" \
      --port 9750 --instruments BTCUSDT,ETHUSDT

Alternatively use the trusted checkout launcher with `--install`.
Executing installed Python code itself requires prior trust in that
installation. The launcher validates a nonzero loopback port and one to
four distinct uppercase USDT perpetual symbols, canonicalizes the
scope, and requires a dedicated 32–512-character visible ASCII relay
token without commas. The selected Rust executable still independently
validates the configuration and binds only 127.0.0.1.

Only basic process context, explicit TLS/proxy context and the dedicated
relay token reach the child. Exchange API keys/secrets, runtime/migration
URLs, PostgreSQL defaults, other product credentials and arbitrary
loader/interpreter settings are excluded. No fallback, process supervisor
or automatic restart is provided. The operator must explicitly select the
same scope, port and independently configured token using the
loopback-relay source. See the existing relay contract for coverage,
freshness, identity and failure handling; a launch is not itself readiness.

## Verification boundary

The local regressions exercise separate profiles, independent pins,
archive round trips, refused cross-profile/architecture selection,
modified members, invalid ports/scopes/tokens and actual synthetic child
environment/argument/exit status. The actual compiled Rust gateway
qualification additionally verifies each installed/trusted launch route
against a deliberately occupied loopback port: missing/invalid tokens
refuse, a valid token reaches the real loopback bind failure before
upstream subscription. Hosted CI builds the actual Linux relay and both
macOS architectures; the macOS artifact is reinstalled and checked.
No exchange access, authenticated session, real upstream connection or
trade is claimed by these offline tests. Actual authenticated venue
qualification remains outstanding.

For a separate exact-scope, bearer-protected observation after launch,
use the [native readiness command](2026-12-08-apexes-futures-relay-readiness.md).
A ready report does not authorize execution.
