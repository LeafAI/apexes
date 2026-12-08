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

## Guarded pull-consumer policy continuity

Refs #240. The finite inbox capture CLI and network-qualified engine inbox
tail now select the guarded pull-consumer adapter. A generic library caller
can explicitly opt in via `JetStreamConsumer::bind_guarded`; the existing
`bind` entry point retains its original bind-time-only contract.

Guarded admission remembers the exact stream and consumer configuration
returned by the broker at initial admission, together with both broker
creation timestamps. It uses the same retention, subject, pull and ACK
policy validation as the existing adapter. Before each pull, after a
successful pull (including an empty batch), and immediately before sending
a broker ACK, it obtains fresh stream and consumer INFO responses and
compares the admitted configuration and creation identity. Normal delivery
counters and changing stream state are not configuration changes.

An observed incompatible policy, compatible-but-different configuration,
recreated identity, lookup error or check timeout permanently refuses the
current guarded handle. Cancellation during the policy check also leaves
the handle refused. Restoring an observed changed configuration does not
clear that latch; an operator must explicitly review the selected stream,
consumer and retained journal before binding a new handle. The adapter
does not modify, repair, create or delete broker resources.

The added checks need the existing scoped STREAM.INFO and CONSUMER.INFO
permissions throughout the session, not only at bind time. Each check
has the configured timeout and consists of two sequential INFO requests.
A successful guarded pull therefore adds four INFO requests (two before
and two after), and its total deadline may reach three times the original
per-pull timeout. The guarded ACK adds two INFO requests and may take up
to twice the configured timeout. This favors explicit fail-closed
continuity over maximum throughput. The caller must size the ACK wait,
request budget and retained history for the observed broker latency.
A slow check may lead to an exact redelivery; it does not extend ACK wait
or introduce automatic acknowledgements.

If a post-pull check fails, the message is not returned to the
application and no ACK is sent. If the pre-ACK check fails after a local
inbox commit, the existing typed committed-but-unconfirmed error contains
`AckFailure::PolicyRefusedBeforeAck`. This particular failure means
that the invocation did not send an ACK, distinct from an ACK transport
error or elapsed confirmation deadline. The durable local commit must
not be rolled back; explicitly review/rebind and reconcile exact
redeliveries through the existing idempotent inbox.

The check is a point-in-time observation, not a broker-atomic fence,
an independently authenticated generation identifier, or exclusive
consumer ownership. It cannot detect changes restored entirely between
checks, nor prevent races between the last INFO response and an ACK.
It does not persist the admitted identity across process restart or
prove historical stream completeness or external custody. Continue to
require controlled provisioning, exclusive ownership and independent
retention/recovery evidence. Never treat a fresh rebind alone as
authorization for trading effects.

The existing real-broker stream-policy suite now includes seven additional
guard cases: normal progress and empty pulls, compatible retention change
and latch after restoration, same-name consumer replacement, same-name
stream replacement, a missing consumer followed by replacement, a
change after a pending pull is established, and a change between
delivery and local commit/ACK. The last case verifies
the actual inbox's retained commit, zero broker ACK floor, and exact
idempotent redelivery after explicitly binding a new handle.

Run with the selected isolated NATS executable:

```sh
APEXES_TEST_NATS_SERVER=/absolute/path/to/nats-server \
  cargo test --locked -p apexes-message-bus --test jetstream_stream_policy \
  -- --ignored --test-threads=1
```

The existing CI JetStream drill includes this suite. Local qualification
on NATS 2.15.3 used disposable brokers and local journals only; physical
multi-host performance and production reconnect/retention policy
qualification remain open.

### Interrupted guarded operations

A guarded handle now also permanently refuses reuse when an admitted pull,
explicit ACK or multi-read audit is interrupted before a complete outcome.
This includes cancellation of a polled future, transport errors, deadline
expiry, malformed deliveries, and incomplete read-only audit observations.
An interruption between successful INFO checks is still an interruption.
The existing refusal on a failed or cancelled INFO check is unchanged.

A completed valid delivery, completed empty batch, successful explicit ACK
or successful audit does not introduce a new refusal. Dropping a delivery
without starting its ACK is still an intentional non-acknowledgment;
its exact redelivery remains supported. Merely constructing and dropping
an unpolled future does not start an operation. Legacy unguarded consumers
retain their previous retry behavior.

A cancelled local pull may still be waiting at the broker. Before explicitly
rebinding, ensure the old caller has stopped, check the selected consumer
and wait for any outstanding request to expire. Reconcile the exact retained
local prefix, producer and stream coordinates, ACK floor and selected
policy identity. A fresh bind does not cancel broker requests, establish
exclusive ownership or confer authority to trade. Pinned callers must
rebind to their independently retained original policy selection rather
than silently learning a replacement.

An ACK may have been applied even if its confirmation never reached the
application. Do not roll back a durable local commit or automatically issue
a compensating ACK; the existing typed ambiguous ACK outcome is preserved.
The local refusal is not itself a persisted checkpoint or broker-atomic
fence. It only prevents additional operations through the interrupted handle.

The isolated NATS suite covers the real outstanding pull, intentional
non-ACK/redelivery, poison refusal without cursor advancement, unpolled
futures, legacy compatibility, and ACK confirmation loss after actual broker
application. A loopback-only test proxy suppresses confirmation bytes after
forwarding the selected ACK; an independent direct admin connection verifies
the actual ACK floor. No physical multi-host, production custody or live
trading qualification is claimed.
