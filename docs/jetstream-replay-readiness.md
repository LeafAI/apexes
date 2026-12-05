# Isolated JetStream post-heal replay qualification

Follow-up #424 to #240. The partition drill previously failed after the
three-node topology healed, with JetStream reporting explicit service
unavailability during replay-consumer creation or the first pull.
Current stream and existing consumer replicas alone do not establish
readiness of a newly allocated durable.

The drill retains all existing quorum, deduplication, redelivery, ack
floor, packet-drop, and exact replay sequence/payload assertions. It
creates the same named replay durable, waits for its own three current
replicas, checks the expected explicit-ack/all-delivery configuration and
initial ack state, then pulls and acknowledges exactly three messages.

Only post-heal replay creation and single-message pulls may retry an
explicit 503/10008 API rejection. For pulls only, the pinned nats-py
2.17.0 typed ServiceUnavailableError with absent code fields represents
the explicit 503 status header. All other errors and timeouts propagate.
Each operation is limited to eight attempts and a 15-second monotonic
deadline, with bounded exponential delays. Publish and ack operations
are not retried. The overall drill retains its existing 150-second
deadline. The receipt records the number of post-heal retries; exhaustion
or any violated assertion fails the drill.

Seven unit tests exercise transient and persistent rejection, other API
errors, explicit pull status, ambiguous timeout, deadline exhaustion,
and a bounded in-flight operation. They run with the checksum-pinned
client in scripts/check_jetstream.sh.

Local qualification with checksum-pinned NATS 2.15.3 and nats-py 2.17.0
passed in three isolated Linux network namespaces. It observed 49
dropped packets, exact replay [1, 2, 3], and zero post-heal retries.
The unit tests, rather than that successful broker run, exercise the
retry paths deterministically. Hosted CI remains required. This is a
test-harness readiness fix, not a change to production transport or a
claim of physical multi-host qualification.

## Offline review of selected isolated drill receipts

Refs #240. The partition and scoped TLS reconnect launchers each emit
one JSON object to stdout after their synthetic assertions succeed.
Retain the exact successful stdout bytes separately from diagnostic
stderr and record the digests in trusted storage. Do not use stdout
from an unsuccessful process. To review a selected pair, or the pair
plus the actual Rust adapter drill, use:

```sh
python3 -B scripts/review_jetstream_drills.py \
  --partition partition.json <selected-partition-sha256> \
  --python-tls python-tls.json <selected-python-tls-sha256> \
  --rust-tls rust-tls.json <selected-rust-tls-sha256>
```

Omit the last option only when reviewing a Python-only drill suite.
Each input is explicitly identified by its selected kind; a Python
client result cannot substitute for the Rust result. The report
preserves the fixed receipt fields and selected SHA-256 for each
drill. It verifies pinned server/client versions, exact replay
sequence, three broker namespaces, strictly positive drop counts,
asserted recovery and isolation predicates, bounded post-heal replay
retries and the fixed 60-second scoped TLS convergence budget. It
refuses unknown fields, invalid numeric representations, duplicate
JSON keys, failed assertions or physical-host claims. A convergence
duration is a recorded observation, not an independently measured
service-level objective. The partition retry bound is 28 total
retries (one creation and three pulls, at most seven each).

The reviewer is standard-library-only and never contacts a broker.
It bounds each receipt to 16 KiB and retains all selected file and
immediate parent descriptors during review, with a final streaming
digest pass and observed identity checks. Duplicate selected
identities/digests, symlink leaves, nonregular or multiply linked
files and observed replacement are refused. Keep evidence and its
ancestors controlled and immutable; sequential checks are not an
atomic filesystem snapshot. A refusal emits no positive report and
does not disclose arbitrary input values.

The ordinary isolated qualification shell script now captures the
successful actual launcher outputs in its private temporary directory
and invokes this same reviewer on them before returning success.
The test suite exercises both the two-drill and three-drill forms.
In CI the digests are computed from the just-generated receipts, not
independent source attestations. The temporary files are still
removed at exit, and the CI review does not imply independent
execution verification. Retain separately selected outputs if later
offline verification is required.

These drills use separate synthetic isolated environments and need
not select the same leader. Neither a valid receipt nor a successful
suite establishes physical multi-host independence, production
transport qualification or authorization to deploy. External host
qualification and operator attestation remain separate.
