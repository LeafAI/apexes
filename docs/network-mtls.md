# 11.3 — Opt-in mTLS edge for local control and market data

This standalone nginx template adds transport authentication without
changing the default compose deployment, engine or gateway. It binds
only to 127.0.0.1:9443 and forwards exactly GET /session/ws to local
port 9100 and GET /market to local port 9001. All other paths, aliases,
queries and methods are refused. Both upstreams must require their
existing application bearer credentials; a certificate is an additional
transport gate, not an operator role or trading permission.

## Installation boundary

Install a supported nginx and OpenSSL on a dedicated trusted host.
Use a private prefix accessible to the unprivileged proxy identity.
Copy both files from deploy/mtls into that directory. Supply separately
approved certificates and CRL in prefix/tls:

| File | Purpose |
|---|---|
| server.crt | Server certificate and any required chain, serverAuth, exact DNS SAN |
| server.key | Restricted server key, never committed |
| client-ca.crt | Dedicated trusted client issuing CA |
| client-ca.crl | Current signed client revocation list |

Use separate client and server trust roots and direct-issued client
certificates (verify depth 1); do not trust a broad public CA for
clients. Each client independently selects the server trust root and
verifies the expected DNS SAN apexes-control.local. Never disable
hostname or chain verification. The example assumes local name
resolution to 127.0.0.1; do not change that on an existing production
host without review. The server key must be readable only by the
dedicated service identity. Keep issuing CA keys off the proxy.

Validate and run in the foreground as the dedicated unprivileged
service user (replace the private prefix with an absolute path):

```sh
nginx -p /private/apexes-mtls/ -c /private/apexes-mtls/nginx.conf -t
nginx -p /private/apexes-mtls/ -c /private/apexes-mtls/nginx.conf -g 'daemon off;'
```

Check process ownership, listening sockets and upstream configuration
before permitting access. The example proxy is loopback-only; remote
clients require an independently approved VPN/private network design,
firewall policy, DNS identity and explicit binding changes. Prevent
bypass of TLS via direct access to the upstreams, including containers,
local users and other network namespaces. Do not expose the default
database ports or unrelated diagnostics. No network exposure is enabled
automatically by this template.

## Certificate lifecycle

Maintain independently inventoried short-lived client and server
identities, issuance approvals, expiry monitoring and a regularly
refreshed signed CRL. Validate the replacement key/cert/chain, hostname,
purpose, expiry and CRL before changing files. Stage the entire
approved bundle in a private directory and use a controlled stop,
replacement and start with fresh verification, not an uncontrolled
graceful reload. Existing upgraded connections are not reauthenticated
by changing a CRL; terminate old connections on revocation and
reconcile the resulting disconnects. Refuse access if the trust
configuration cannot be verified. CA rotation, overlap and withdrawal
must be separately reviewed; do not restore a revoked trust bundle.

TLS 1.2/1.3 are permitted; session cache and tickets are disabled.
The proxy keeps application Authorization, strips the listed forwarded
identity headers, and never maps caller-provided headers into operator
authority. Upstream implementations must not trust any other caller
identity headers. Request rate and concurrent request limits are per
source IP (10 requests/s with burst 10, eight simultaneous requests),
with finite worker connections and timeouts. They are not a DDoS
mitigation guarantee: TLS handshakes and connections before HTTP
limits need separate upstream protection, and VPN/NAT peers can share
a limit. The 90-second upstream read timeout may interrupt silent
WebSocket sessions; qualify heartbeat/reconnect behavior before use.
Access logging is disabled to avoid URL/header retention; production
audit, error-log review and redaction require separate qualification.

## Qualification

```sh
python3 scripts/qualify_mtls.py
```

Run unprivileged. The fixture creates ephemeral local PKI and a
standalone nginx with random loopback ports and two mock HTTP/WebSocket
upstreams. It validates real TLS and upgraded frames, rejects missing,
foreign, expired, revoked and wrong-purpose client certificates,
rejects incorrect server trust and hostname, preserves bearer auth,
strips identity headers, refuses unexpected routes/methods, throttles
a synthetic request burst and checks a fresh proxy against an updated
CRL. It leaves no production secrets or certificates. Hosted CI
retains the result as synthetic-mtls.json.

Remaining: actual gateway/engine TLS end-to-end integration, authenticated
remote VPN and leased line, firewall and DDoS infrastructure, physical
multi-host verification, certificate issuance/rotation automation and
production audit. The feature row remains unchanged.

## Offline preflight for direct-issued certificate replacement (#463)

Before the controlled stop/replacement/start procedure, use the staged
bundle and independently approved exact PEM trust-root SHA-256 values:

```sh
python3 scripts/mtls_preflight.py --bundle /private/staged/tls \
  --server-ca /private/approved/server-ca.crt \
  --server-ca-sha256 "$EXPECTED_SERVER_CA_SHA256" \
  --client-ca-sha256 "$EXPECTED_CLIENT_CA_SHA256"
```

This deliberately narrow OpenSSL 3.x profile requires single PEM
certificates, distinct self-signed pathlen-zero roots, direct issuance,
exact DNS SAN apexes-control.local, explicit serverAuth, matching key,
valid strict chains and a signed current client CRL. The default minimum
remaining validity is one hour; set `--minimum-remaining-seconds` within
60–86400 seconds after review. The server key must be caller-owned mode
0400 or 0600 and usable without interactive passphrase entry. Keep all
inputs and parents private and immutable during the check. The tool
uses a private temporary snapshot including the server key: set TMPDIR
to an approved private encrypted or memory-backed filesystem. No private
key digest or OpenSSL diagnostic is emitted. The receipt binds public
certificate and CRL bytes and public-key identity, not the private file
encoding. Compare the exact staged bytes before activation; this is not
a deployment lock or an authenticated approval, and does not prove CRL
completeness or actual proxy/upstream access. Intermediate chains,
rotation overlap, encrypted-key loading and production PKI are outside
this initial profile. Run the existing live synthetic proxy drill separately.

```sh
python3 -m unittest discover -s scripts -p test_mtls_preflight.py -v
```

### Restricted CRL profile (#509)

Offline preflight additionally requires both dedicated roots to have critical
key usage containing exactly certificate signing and CRL signing. The
client CRL issuer must match the selected client root's RFC2253 subject
and its signature must verify against that root. Only version-2 direct,
numbered CRLs without other CRL or entry extensions are supported; delta,
partitioned, indirect and alternate extension profiles are refused. This
intentionally narrow OpenSSL text profile may reject legitimate alternative
PKI deployments; qualify any profile expansion separately. The check does
not prove the CRL contains every revoked identity, establish monotonic CRL
numbers across rotations or authorize activation. Preserve independent
issuance and revocation records.


## Mutual TLS for JetStream client connections (#276)

The shared `ConnectionConfig` also supports optional direct-issued client
certificates for NATS/JetStream. Set the matching `*_CLIENT_CERT` and
`*_CLIENT_KEY` variables for the capture or inbox prefix; the pair is
all-or-nothing and only allowed with explicit TLS endpoint pools. Unix
private keys must be owned by the connecting process and be single-link,
non-symlink regular files with mode exactly 0400 or 0600. The client
certificate is a nonempty single-link regular file. A client certificate
must chain to the broker's configured client CA and carry `clientAuth`.
The existing bearer token or scoped account credentials remain mandatory;
mTLS is an additional transport identity, not application authorization.

The isolated real-broker Rust integration test now runs a NATS server with
client certificate verification enabled. It requires a valid client identity
for JetStream account lookup and refuses both an absent identity and a
server-purpose-only certificate. It retains the prior server trust, hostname,
credential, explicit pool and reconnect checks. Run it with
`bash scripts/check_jetstream.sh --rust` on the supported Linux qualification
runner. The local macOS run passed all 29 message-bus library tests, strict
Clippy, and both ignored real-broker integration scenarios using a temporary
native NATS 2.15.3 binary. The mTLS scenario successfully connected and queried
JetStream with a direct-issued client certificate, and refused absent and
server-purpose-only certificates. This does not qualify VPN, leased-line,
firewall/DDoS controls, physical multi-host behavior, or production PKI.

## Native engine mTLS listener (#276)

The engine now supports direct mutual TLS on its own `/session/ws` and
`/metrics` HTTP listener. The default remains loopback HTTP so existing local
launches and the separately qualified Nginx edge are unchanged. To enable
direct mTLS, stage a server certificate/key, a dedicated client issuing CA
and that CA's current signed CRL, then set all four variables together:

```sh
export APEXES_ENGINE_BIND=127.0.0.1:9100
export APEXES_ENGINE_TLS_CERT_FILE=/private/apexes-engine/tls/server.crt
export APEXES_ENGINE_TLS_KEY_FILE=/private/apexes-engine/tls/server.key
export APEXES_ENGINE_TLS_CLIENT_CA_FILE=/private/apexes-engine/tls/client-ca.crt
export APEXES_ENGINE_TLS_CLIENT_CRL_FILE=/private/apexes-engine/tls/client-ca.crl
```

All four TLS variables must be set or all omitted. Partial configuration,
malformed PEM, mismatched server key/certificate, an invalid CA/CRL or unsafe
file metadata fails engine startup. The four files must be absolute paths in a
private parent directory owned by the engine identity. Files must be owned by
that identity, singly linked, non-symlink regular files; the server private
key must be mode `0400` or `0600`. The loader opens with no-follow semantics,
bounds each file to 256 KiB and verifies the file identity did not change
while being read. The client CA and CRL must each contain exactly one PEM
object. Keep issuing CA keys off the engine host.

The listener requires a client certificate chaining to the dedicated client
CA, with revocation checked against the supplied CRL and CRL expiry enforced.
Unknown revocation status is an error. TLS 1.2/1.3 are enabled; the listener
uses HTTP/1.1 for the existing WebSocket route, disables session caching,
TLS 1.3 tickets and early data so a new connection must re-present a currently
valid client certificate. Handshakes time out after five seconds, HTTP headers
are capped at 32 and 16 KiB with a ten-second read timeout, and the listener
caps concurrent TLS connections at 256. The application bearer token
remains mandatory for `/session/ws` and `/metrics`; a client certificate is
transport identity, not an operator role or trading permission.

The TLS configuration is loaded once at process startup. To apply a new CRL
or certificate, stage and preflight the replacement bundle, stop the engine,
replace the bundle, restart, then verify both an authorized client and a
revoked/absent client. Terminate old upgraded connections during revocation;
replacing files does not reauthenticate established sessions. Do not point the
existing Nginx edge's `proxy_pass http://...` upstream at this native mTLS
listener: that template intentionally terminates TLS at Nginx and uses a
loopback HTTP upstream. Nginx-to-engine upstream mTLS, direct TLS for every
market-data gateway path, remote VPN/firewall/DDoS infrastructure, automated
certificate issuance/rotation and physical multi-host qualification remain
open. The feature row remains In Progress.

The synthetic engine test generates a fresh local PKI and verifies the direct
TLS transport, WebSocket upgrade, independent bearer authorization, wrong
server CA/hostname, absent/foreign/expired/revoked/wrong-purpose client
certificates, and unsafe key-file hardlink/symlink/permission refusals:

```sh
cargo test --locked -p apexes-engine mtls::tests --lib -- --test-threads=1
cargo clippy --locked -p apexes-engine --all-targets -- -D warnings
```
