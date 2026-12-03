# 11.1 — External Ed25519 custody boundary

The opt-in custody library in apexes-security separates signing from key
storage. It never loads a private key. The Binance adapter implements
the existing WebSocket subscription signer trait. It does not replace the
REST HMAC signer, engine credential resolution or any live order authority.
The Solana purpose is an exact-message signing primitive for a future
wallet integration, not a wallet, transaction parser or approval engine.

## Immutable identity and rotation

Select the exact 32-byte Ed25519 public key, immutable provider key-version
identifier (1–64 ASCII letters/digits/dash/underscore/dot) and purpose
independently of the signer endpoint. A VerifiedSigner rejects empty,
oversized (over 4,096 bytes) or wrong-purpose messages before requesting
a signature and verifies every returned 64-byte signature against the
pinned public key and exact message using ring. A returned signature
for a different key or different bytes is never accepted. No hash
substitution or Ed25519ph is used.

Rotate by comparing the independently approved previous KeyBinding,
then selecting a new version and different public key for the same
purpose. This only constructs a new binding: it does not revoke an old
provider key or update a live signer. Quiesce the old consumer, verify
the new public identity and provider policy, reconcile venue or wallet
authority, explicitly activate the new binding and revoke old access.
For a Solana account, changing the public key changes the address:
asset and authority migration is a separate reviewed operation.

## Local broker integration

On Linux and macOS, `LocalBroker::new(path, expected_uid)` requires an
explicit absolute Unix-domain socket path and independently configured
expected broker UID. Other Unix platforms refuse construction. Before
sending any signing bytes, the client verifies kernel peer credentials
(Linux SO_PEERCRED or macOS getpeereid), checks the named socket is singly
linked, owned by that UID, not a symlink and has no other-user permissions,
and refuses observed endpoint replacement during connection. Use a
private, operator-controlled directory, restrictive socket permissions
and a broker that authenticates peers, enforces the allowed
key version and purpose, validates transaction intent and rate limits
requests. Do not expose the socket to an untrusted process. The protocol
is intentionally small:

| Field | Encoding |
|---|---|
| Magic | 4 bytes ASCII AXS1 |
| Purpose | u8: 1 Binance subscription, 2 Solana message |
| Key version length | u8 |
| Message length | u32 big endian |
| Key version | ASCII bytes |
| Message | Exact raw bytes |
| Success response | 0 status byte followed by 64 Ed25519 signature bytes |
| Refusal | Nonzero status byte or closed connection |

One connection per request; no fallback to local private keys, retries
or provider-controlled diagnostic text. Connect/read/write use a shared
two-second monotonic I/O deadline. Signature verification, local audit
sync and application scheduling are outside that I/O deadline. The
synchronous adapter must not be used on a latency-critical async
executor without appropriate isolation and qualification.

An actual HSM/KMS-backed broker must be implemented and independently
verified before production use. The provider trait itself does not
attest to hardware custody. The peer UID check authenticates an OS account, not an individual
process, binary, hardware key or authorization decision. Use a dedicated
broker account, trusted directory ancestors, controlled group membership
and separately enforced client authorization. It does not defend against
a compromised broker account, descriptor transfer or privileged host
writers. The broker must still authenticate clients before processing
requests. Purpose tags are routing metadata, not cryptographic domain
separation; use distinct keys and enforce message semantics at the broker.

## Audit

An optional existing AuditLog records fixed purpose code and outcome
only. It records the request before provider invocation and the result
before returning a signature. Audit failure refuses delivery, but
cannot undo a provider-side signature. No key version, API key, socket
path, message bytes, signatures or provider diagnostic strings enter the
custody audit. Secure file permissions, retention, authenticated actor
identity, correlation and external audit integrity remain operational
responsibilities.

## Verification

```sh
cargo test --locked -p apexes-security custody
cargo test --locked -p apexes-gateway-binance custody_tests
```

Synthetic Ed25519 keys and a mock Unix broker exercise exact message
verification, wrong purpose and public key refusal, rotation, audit
allowlist, framed transport and Binance subscription serialization.
No production keys, wallet funds, exchange credentials or hardware
are required. Real KMS/HSM provisioning, hardware attestation, broker
authorization, durable rotation orchestration, wallet transaction
validation, REST signing and live end-to-end qualification remain open.
Feature 11.1 remains unchanged in the authoritative feature table.

## Supervisor local private files (#458)

Supervisor token/config writes and child log opens validate the opened
leaf descriptor: regular file, effective-user ownership, exactly one
hard link, and no symlink traversal at the leaf. Opens are nonblocking
so an unexpected FIFO does not wait for a peer. Existing file permissions
are tightened to 0600 before truncation or append, using the descriptor
rather than a separate path lookup. Token discovery refuses nonprivate
files, invalid UTF-8, empty tokens and inputs larger than 4096 bytes.

The supervisor home and all parent directories must still be private
and controlled by its owner. This is not hostile-parent traversal defense,
atomic crash-safe credential replacement, or recovery of previously exposed
credentials. Rotate any token that may already have been disclosed.

```sh
cargo test --locked -p apexes-supervisor secrets::tests
```
