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

## Durable approved rotation journal (#275)

`apexes_security::custody_rotation` adds a local, append-only public-key
rotation journal. It is a durable approval gate, not a KMS/HSM provider. The
operator independently configures 2–16 trusted Ed25519 approval public keys
with unique IDs; every rotation requires exactly two distinct allowlisted
keys. Each approver signs a domain-separated digest of the exact prior head,
next immutable binding, generation and operation ID. An approval key used
for a rotation may not also be any custody key in that journal history. The
library does not prove
that two IDs represent two different humans; external identity enrollment
and separation of duties remain mandatory.

Select the genesis `KeyBinding` independently and create
`RotationHead::genesis(binding)`. Open the journal only under an existing
owner-controlled directory with mode 0700 and a singly linked leaf file
owned by the effective user with mode 0600. The path must be absolute; leaf
symlinks, hard links, special files, unsafe parent permissions and replacement
are refused. Use a local filesystem with working advisory `flock` semantics,
not NFS or an unqualified network mount. Ancestor directories must also be
private and controlled. The journal is bounded to 8 MiB, 4,096 records and
16 KiB per record.

Build `RotationProposal::new(operation_id, expected_head, next_binding)`.
Give each independently enrolled approver its exact
`proposal.approval_message(approver_id)` bytes to sign outside this process,
then construct two `RotationApproval` values and call `authorize`. The
journal replays and verifies the complete canonical JSONL hash chain under an
exclusive file lock, compares the supplied external head exactly, verifies
both approval signatures and synchronizes the accepted record before returning
the new `RotationHead`. Retain `head.encode()` independently (for example, in a
separate access-controlled control plane or immutable audit system); pass the
same receipt to `verify` after restart. A restored/rolled-back journal whose
head disagrees with that independent receipt refuses. Never regenerate an
expected head from the journal being checked.

```rust,ignore
let genesis = RotationHead::genesis(selected_genesis_binding);
let journal = RotationJournal::open(&absolute_private_path, genesis.binding().clone(), policy)?;
let expected = journal.verify(&independently_retained_head)?;
let proposal = RotationProposal::new("wallet-rotate-42".into(), expected, next_binding)?;
let message_a = proposal.approval_message("approver-a")?;
let message_b = proposal.approval_message("approver-b")?;
// Obtain signatures over these exact bytes from the independently enrolled approvers.
let command = proposal.authorize(vec![
    RotationApproval::new("approver-a".into(), signature_a)?,
    RotationApproval::new("approver-b".into(), signature_b)?,
])?;
let next_head = journal.append(&command)?;
let independently_retained_receipt = next_head.encode()?;
```

Exact operation retries return the original accepted head even after later
rotations; changed retries, stale generations, duplicate operation IDs,
reused key versions/public keys, concurrent competing updates, bad signatures,
truncated tails and altered hash-chain records refuse. The journal never
repairs a partial or corrupt tail. If a write or sync reports an error, the
append may already have reached storage; retry only the exact same command
and operation ID. The approval allowlist is fixed for the lifetime of a
journal; changing approvers requires a separately reviewed migration and
independent retention of the historical trust policy.

This does not store or revoke private keys, provision hardware, attest an
HSM, authenticate human identities, automatically activate a signer, or
switch a wallet address. It returns a new public binding only after the
approved transition is durably acknowledged; the caller must independently
retain the returned head and explicitly construct/activate a new
`VerifiedSigner`, quiesce the old consumer, reconcile external authority and
revoke the old provider key. The existing `Provider` trait and local broker
remain external signing boundaries; an actual HSM/KMS-backed provider and
hardware attestation are still required before production use. The head
receipt is a hash-chain checkpoint, not a signature; its independent store
must itself be trusted and protected from rollback.

```sh
cargo test --locked -p apexes-security custody_rotation --lib
cargo test --locked -p apexes-gateway-binance custody_tests --lib
```

Six synthetic tests cover two-key signatures, exact retries across later
rotations, stale-head CAS, concurrent journal handles, key/version reuse,
rollback receipts, tampering, partial records, unsafe paths and approval
refusal. No production key or HSM is used. Feature 11.1 remains unchanged in
the authoritative feature table.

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

## Direct KMS/HSM gateway provider (#275)

`apexes_security::custody::HttpKmsProvider` implements the existing
`Provider` contract for an independently operated HTTPS KMS/HSM gateway.
It is a protocol adapter, not a cloud-vendor SDK or a claim of hardware
attestation. The gateway must map an immutable `key_version` to a non-exportable
Ed25519 key in its KMS/HSM, authorize the caller for the requested purpose,
and return a signature produced by that exact key. The client pins the
independently enrolled 32-byte public key in `KeyBinding` and
`VerifiedSigner` verifies every exact-message signature locally.

The adapter sends one authenticated JSON request:

```json
{
  "algorithm": "Ed25519",
  "purpose": "solana_message",
  "key_version": "wallet-prod-v7",
  "message_base64": "<base64 of the exact message bytes>"
}
```

The only accepted response is HTTP 200 with `application/json` and this
strict shape (unknown or duplicate fields are refused):

```json
{
  "key_version": "wallet-prod-v7",
  "signature_base64": "<base64 of the raw 64-byte Ed25519 signature>"
}
```

Use `binance_subscription` for the Binance WebSocket subscription purpose.
The returned key version must exactly match the configured immutable binding;
a mismatched version, malformed signature, wrong public key or signature over
changed bytes is refused. The bearer credential is held in a zeroizing
container, sent only in the Authorization header, and excluded from debug
output and provider errors. The client enforces TLS except for loopback HTTP,
disables redirects and ambient proxies, applies a two-second total timeout,
bounds response bodies to 4 KiB, and never returns provider diagnostic text.
Keep the bearer credential in a private secret store and pass it to the
constructor from a trusted secret resolver; never put it in a launch config,
command line, audit record or source file.

`HttpKmsProvider` uses synchronous HTTP because the existing `Provider` and
Binance `ParamSigner` interfaces are synchronous. The Binance WebSocket
subscription path now dispatches signing through Tokio's blocking worker pool;
other async callers must do the same and must not invoke it directly on a
latency-critical executor. The blocking HTTP client is initialized and
retired on plain worker threads so provider construction and drop are safe
when application configuration is managed from async code. The included
Binance integration test exercises the real adapter through the async
subscription path against a local synthetic KMS endpoint and verifies the
resulting Binance subscription payload. The security crate tests exercise exact message bytes,
key-version binding, purpose binding, authorization, redirects, non-success
responses, malformed/duplicate/oversized JSON and token redaction. No live
cloud KMS, HSM, hardware attestation or production key is used.

The endpoint's TLS identity and bearer authentication protect transport and
caller access, not the gateway's implementation. Before production, qualify
the actual provider's non-exportability controls, key policy, caller identity,
rate limits, audit retention, backup/restore, rotation and disaster recovery.
The client cannot prove that the remote service is backed by hardware, that
the key is non-exportable, or that a distinct human approved each operation.
The durable two-approver rotation journal remains a separate public-key
approval gate; operators must explicitly construct a new signer after
rotation and reconcile external authority before revoking the old key. No
wallet transaction parser, transaction-intent approval engine, automatic
signer activation or live wallet integration is introduced. Feature 11.1
remains unchanged until those remaining controls are independently qualified.

```sh
cargo test --locked -p apexes-security custody::tests::kms -- --test-threads=1
cargo test --locked -p apexes-gateway-binance kms_backed_custody_signer -- --test-threads=1
cargo test --locked -p apexes-gateway-binance kms_signing_runs_off -- --test-threads=1
```
