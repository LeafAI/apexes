# Supervisor market-data gateway identity

The supervisor stores gateway PID files, metadata, tokens and logs under the
user's shared `~/.apexes/` directory. That directory is intentionally shared
by sessions started from different Apexes checkouts. A live PID and an open
loopback port therefore do not, by themselves, establish that a gateway is a
safe reuse candidate for the currently selected build.

## Reuse contract

A gateway is reusable only when all of the following are true:

1. Its PID file parses, the PID is live, and the recorded loopback port accepts
   connections.
2. Its process command line identifies the configured gateway executable.
   A slot gateway must also carry the exact PID-file path recorded for that
   slot. The legacy flat-file gateway predates the per-slot argument and keeps
   its name-only process identity check.
3. Its metadata parses and the metadata port equals the PID-file port.
4. Its metadata contains a canonical lower-case SHA-256 digest of the selected
   gateway executable, and that digest equals the bytes of the executable
   selected by the current supervisor.
5. Its instrument list covers every requested instrument.

The executable digest is computed by streaming the file in bounded 64 KiB
chunks. It is path-independent: two checkouts containing identical executable
bytes may safely reuse the same gateway. Different executable bytes are
isolated and cause the selected checkout to start its own gateway. Once that
checkout has started one, later sessions from the same build can reuse it.

The selected executable is hashed again immediately before launch artifacts
are written. If a concurrent build/replacement changed the file after the
initial selection, startup refuses before creating the token or metadata for a
process that would not match the recorded digest.

## Metadata and upgrade behavior

A slot metadata record contains the instrument list, port and
`binary_sha256` field. The digest must be exactly 64 lower-case hexadecimal
characters. Missing, malformed, upper-case or otherwise noncanonical values
make the metadata untrusted for reuse; they are not silently interpreted as a
match.

Gateways created before this identity field existed are treated the same way:
they may continue serving existing sessions, but a new supervisor does not
attach a new session to them based only on their PID, port or instrument list.
The next launch starts a separately identified gateway. This is an intentional
compatibility boundary; the old process is not automatically killed or
restarted while existing sessions may depend on it.

A metadata/PID-file port mismatch also invalidates reuse. The live process is
still represented in gateway discovery so it remains visible to lifecycle
handling rather than disappearing because its metadata is inconsistent.

## Liveness, identity and stopping are distinct

Discovery preserves a record whenever its PID file is valid and the process
is live with its recorded port serving. It records process identity separately
from liveness. This prevents a transiently unreadable command line or a PID
reused by another process from making a live record look dead to pruning or
diagnostics.

A failed process-identity check always excludes the record from reuse. The
stop path independently reads the current command line again immediately
before signaling; it refuses to signal when the binary name or slot PID-file
path cannot be verified. A metadata digest mismatch does not itself authorize
stopping a process: existing sessions may still depend on that older build.

Dead slot files are tidied only after the existing ten-minute grace period.
Live-but-unverified records are retained, not treated as dead files. Operators
should stop sessions through the supervisor lifecycle first and only stop a
gateway once no session on that network depends on it. Do not use `kill`,
`pkill` or manually remove a live gateway's PID, metadata or token files as a
way to force version convergence.

## Operational implications

- A code/build change can temporarily result in two gateway processes for the
  same network and instrument set when sessions from different checkouts are
  active. This is expected isolation, not duplicate-session corruption.
- Once sessions using the old executable have stopped, use the normal
  supervisor gateway-stop lifecycle. The supervisor verifies process identity
  again and refuses unsafe signals.
- If a launch starts a new gateway instead of reusing one, inspect the selected
  executable and that gateway's metadata before assuming a defect. A changed
  digest, legacy metadata, malformed digest, port mismatch or unverifiable
  process identity each intentionally prevents reuse.
- Keep the executable and metadata in the same local trust boundary. The
  digest is a local build-identity comparison, not a signature, remote
  attestation, provenance proof or defense against an attacker who can replace
  both the executable and its metadata.
- The digest does not make a live exchange session safer by itself and does
  not qualify Spot Testnet lifecycle, order placement, flattening, backup or
  disaster-recovery acceptance. Those remain separate operator-approved
  production validation gates.

## Regression coverage

`cargo test --locked -p apexes-supervisor` covers canonical digest parsing,
content hashing, process-command identity matching, same-byte cross-checkout
reuse, different-byte checkout isolation, reuse by the second checkout,
legacy metadata, malformed digests, metadata/PID port disagreement and safe
stopping after sessions end. The credentialed live Testnet lifecycle drills
remain separately gated and are not invoked by this local suite.
