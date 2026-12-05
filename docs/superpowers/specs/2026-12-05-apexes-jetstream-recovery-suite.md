# 8.3 — Selected synthetic JetStream recovery suite

Part of issue #240. Existing offline reviewers validate individual
partition, TLS reconnect, process-crash and complete-cluster outage
receipts. The suite review binds these separately selected contracts
into one bounded report without assuming a common execution.

## Explicit selection

Use a private directory containing the following fixed files:

```text
evidence/
  suite.json
  partition.json
  python_tls.json
  rust_tls.json      # optional, only opened if selected
  crash.json
  outage.json
```

The suite manifest has exactly three fields: schema_version (integer 1),
kind (selected_synthetic_jetstream_recovery_suite), and sha256 (a mapping
from the role names above, without the .json extension, to independently
retained lowercase SHA-256 digests). All roles except rust_tls are
mandatory. Unknown roles, duplicate digests, missing files, and invalid
receipt contracts are refused. Select the suite manifest digest
independently as well.

```sh
python3 -B scripts/review_jetstream_recovery_suite.py \
    --root evidence --sha256 "$EXPECTED_SUITE_SHA256"
```

Use the pinned nats-py dependency of the existing JetStream check
script. No live broker, credential, or deployment access is needed.
The manifest is limited to 4 KiB. The partition and TLS receipts are
limited to 16 KiB each; both restart receipts are limited to 32 KiB.
The descriptor-pinned directory contains at most six selected leaves,
including the manifest. All selected leaves are pinned before decoding
the first receipt. Their identities and content are rechecked at exit.
This is not a filesystem snapshot.

## Coverage semantics

Every receipt must satisfy its existing exact contract. The suite
preserves role-specific replay sequences and never adds them together
as a single replay or shared stream. It exposes recorded restart,
redelivery, duplicate suppression, capacity refusal, TLS account
isolation, and per-client reconnect budget margins.

Named isolation counts are observations of local synthetic labels,
not a count of independent hosts. Missing named targets are shown
explicitly for all isolation roles and for TLS roles separately.
A complete set of named targets is not proof of physical topology,
common execution, or comprehensive failure coverage.

The report includes exact selected digests, bounded observations and
false claims for production, deployment, independent execution,
continuous history, immediate crash, power loss and physical
multi-host qualification. No existing contract is weakened.
Issue #240 remains open for independently attested multi-host evidence.

## Regression tests

The JetStream check script runs the suite tests with the same pinned
dependency as the crash and outage reviewers. Tests cover required and
optional roles, accounting, exact budget boundaries, role confusion,
invalid individual contracts, digest and size bounds, duplicate JSON
keys, unsafe file types, descriptor replacement, final rechecks, and
CLI refusal without partial stdout. The tests do not launch brokers.
