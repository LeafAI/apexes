# Exact-scope public Futures demo relay readiness (#825)

The separately packaged relay offers a read-only readiness observation
without starting another gateway, subscribing to its stream, or launching
the strategy. This closes the operator-side gap between starting a
selected relay and separately deciding whether to execute an already
reviewed strategy. The original generic health probe is unchanged.

## Native command

After independently selecting and verifying a native relay installation,
configure the dedicated relay token in the local operator environment.
Select the exact port and full instrument scope:

    python3 -I -B scripts/run_futures_demo_relay.py readiness \
      --install "$RELAY_INSTALL" --binary-sha256 "$RELAY_BINARY_SHA256" \
      --manifest-sha256 "$RELAY_MANIFEST_SHA256" \
      --port 9750 --instruments BTCUSDT,ETHUSDT

Alternatively invoke the separately trusted installed launcher without
the --install option. The binary is never executed by this command.
A fresh installation containing both the new launcher and gateway is
needed; a relay that implements only the older health endpoint refuses
rather than falling back.

The command validates the selected port and one-to-four unique uppercase
USDT perpetual symbols, canonicalizes the full scope, validates the
dedicated token, and checks the exact private installation and both
independent pins before contacting the selected literal loopback IP.

One HTTP GET is made to /futures-demo/readiness with the bearer token,
exact network, product and canonical symbol-scope headers, and no-store.
There are no proxy lookups, redirects, alternative hosts, endpoint
fallbacks, or retries. The socket operations have a three-second timeout.
Only the dedicated relay token is sent; no database or exchange secrets
are sent. The intended running peer and local port must be independently
selected and trusted: plain loopback HTTP is not executable attestation
or a sandbox against a malicious local process.

## Wire contract

The endpoint is protected by the existing bearer middleware and rejects
a query string or missing, duplicated or nonmatching identity headers.
A successful matching observation echoes exactly one value for each
identity header:

    x-apexes-network: futures-demo
    x-apexes-product: binance-usdm-perpetual-v1
    x-apexes-symbol-scope: BTCUSDT,ETHUSDT

It returns Cache-Control: no-store and Content-Length: 0. An exact-scope
ready phase returns 200; starting, incomplete or failed coverage returns
503. Authentication and identity errors do not echo scope. The existing
market stream and generic health endpoint remain separate.

The client requires exact response identity, explicit no-store, a
bodyless response and one of those two status codes. Unexpected status,
duplicate/missing/foreign response headers, chunked/nonempty declared
body, malformed response, connection failure or invalid selection
refuses. It does not try the old endpoint.

## Exit and evidence semantics

- Exit 0: selected relay reports ready at the observation boundary.
- Exit 3: selected relay reports not ready (503), with a bounded receipt.
- Exit 1: refused or unavailable; no successful readiness receipt.

The JSON report contains the selected network/product/scope/port,
observed HTTP status and locally verified binary/manifest digests.
It explicitly does not establish the identity of the running
executable, independently verify ongoing stream coverage, authenticate
venue access, reserve ownership, or authorize strategy execution.

A ready response can become stale immediately. The actual strategy
launch must still verify the same configuration and independently
perform every existing stream, account, risk and ownership gate.
The operator retains the separate explicit execution decision; there is
no automatic launch, restart, or polling loop.

## Qualification

Real Rust loopback tests exercise the new protected endpoint before
coverage, with partial coverage, after complete trade/tick/mark
coverage, and after the upstream ends. Wrong scope, missing or
duplicated headers, query strings and missing authorization refuse.
Existing stream tests remain unchanged.

The Python subprocess tests exercise both trusted-source and installed
launchers against a disposable loopback HTTP peer. They check exact
request scope and credential separation, both receipt states, missing
or wrong pins/tokens, malformed, foreign or duplicate response headers,
unexpected status, body framing and no redirects or fallback.
The new suites are registered in Linux and native macOS CI.
These are local observations only, not authenticated demo venue
qualification.
