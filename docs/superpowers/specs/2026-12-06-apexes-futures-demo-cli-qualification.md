# Offline Futures demo operator executable qualification (#825)

The integration suite launches the actual Cargo-built
`futures-demo-operator` binary rather than testing only its parser and
helper functions. Each invocation runs with an independently cleared
environment, isolated working directory, synthetic credentials and a
numeric loopback TCP sentinel in place of any configured database or
relay. A test fails if the sentinel receives a connection. A process
deadline and file-backed output capture prevent indefinite waits or
pipe-buffer deadlocks. The suite deliberately never supplies a matching
real credential or reaches ownership acquisition or exchange requests.

The process tests qualify eight independent boundaries:

- Stable, nontrading offline plan reports and canonical parameter/risk
  digests with or without unrelated configured environment.
- Changed source bytes, strategy parameters, contract policy, risk
  limits, credential pins and runtime database pins invalidate earlier
  execution confirmations.
- Strict JSON admission rejects ambiguous duplicate fields, unknown
  fields, foreign product identifiers, invalid exact decimals and
  out-of-policy risk values.
- Every execution flag is explicitly required; duplicate, unsupported,
  missing, out-of-range and mismatched flags fail before acquiring a
  session.
- Legacy Spot/mainnet/generic database or credential variables never
  substitute for the explicit Futures demo role. Missing, malformed
  and mismatched demo credentials remain nontrading refusals.
- Direct and loopback relay selection have separate credential and port
  requirements, without automatic fallback.
- Empty, oversized, missing and nonregular configuration/source files
  are rejected before ownership.
- Unix named pipes without writers are rejected rather than blocking in
  open. Open the descriptor nonblocking before checking its actual
  type; regular-file reads are unchanged.

This is an executable admission/refusal qualification, not an
authenticated exchange or PostgreSQL execution receipt. Successful
ownership, active order dispatch, and drain behavior have separate
in-crate offline fixtures. Authenticated demo qualification remains
outstanding and requires explicit operator authorization, independently
verified account/database/strategy identity and a supported network.
No mainnet fallback or automatic recovery has been enabled.

Run the focused suite with:

```sh
cargo test --locked -p apexes-engine --test futures_demo_operator_process
```

It is included in ordinary workspace tests and does not require a
database, external service, or real credentials.
