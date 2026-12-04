# F03.03 — Compare independently selected historical manifests

Refs #248. Historical manifests describe stream/day partition commitments
and ordered replay commitments. Comparing only a version label or total
event count can miss a changed partition or reordered equal-time events.
This offline comparison does not read events, connect to a database,
run strategies, modify manifests or establish upstream completeness.

## Selection

Use the existing canonical selected-manifest encoding, not the pretty
JSON emitted by the older seal CLI. Obtain the two independently
selected domain-separated manifest commitments with
DatasetManifest::selected_manifest_sha256. The exact selected bytes
are verified by DatasetManifest::decode_selected_manifest before
comparison. Each input has the existing 32 MiB selected-manifest and
100,000 partition bounds. The CLI requires initially regular files and
bounded reads; use a controlled immutable input directory, not a
hostile concurrent filesystem.

```sh
historical-manifest compare-selected baseline.json BASELINE_DIGEST \
  candidate.json CANDIDATE_DIGEST
```

The library API accepts exact byte slices and the two selected digests.
A refused comparison returns an error without a positive receipt.
No inputs are overwritten. The exact bytes and selected manifest
commitments can differ even when individual partition commitments
are equal.

## Comparison contract

Partition matching uses the complete declared venue/symbol/stream-kind
and UTC day. Overlapping partitions are classified into unchanged empty,
unchanged nonempty, count-only changed, digest-only changed, or both
changed. Added and removed partitions are separate: an undeclared
partition is not evidence of an empty day. Empty/nonempty transitions
are counted separately within the overlap. Empty partition digests
must match the existing SHA-256 commitment of zero framed events.
Declared total counts are checked for overflow. Counts are manifest
assertions, not observed events.

The result also compares dataset ID, version, caller-declared source,
schema, date range, stream set, stream declaration order, exact
serialized identity-policy value, and ordered replay commitment.
Different schemas or sources may be inspected side by side, but equal
partition commitments do not establish semantic equivalence. Equal
partition commitments with different replay commitments are explicitly
flagged; cross-stream tie order is one possible explanation, not a
proven diagnosis. Identity-policy equality is structural, not a
revalidation of event identity or source guarantees.

The receipt includes exact aggregate category counts and at most 128
changed-partition examples. Examples follow baseline partition order
then candidate-only partition order, with omitted count explicit.
No sorting or repair of event data occurs. The same selections yield
the same receipt. Scope and source differences are not normalized.

## Verification

```sh
cargo test --locked -p apexes-backtest --lib historical_dataset::comparison
cargo test --locked -p apexes-backtest --test historical_dataset
```

Five unit tests cover all categories, disjoint scope, metadata and
replay differences, malformed empty commitments, count overflow,
digest substitution and bounded example output. Two integration tests
exercise actual sealed equal-time event order, schema and policy
changes, and CLI exact selection/refusal without input mutation.

The comparison verifies selected manifest bytes and reports their
declared commitments only. It does not verify event payloads, replay
equivalence, independent provenance, source completeness, or deployment
authorization. Issue #248 remains in progress.
