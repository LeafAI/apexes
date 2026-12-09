# F04.03 — Selected observation export and signed archive review

The combined review of live source claims and historical rule custody
establishes only the selected, redacted service evidence and the modeled
rule comparisons. It does not verify the observations to which those
rules were applied. The native `verify-historical-rule-coverage` tool
verifies a sealed historical observation export against a selected
partition of rule intervals. This operator wrapper combines both
without accepting a second pair, interval, or archive inventory.

## Independently retained inputs

Use a trusted build of both native verifiers. The coverage verifier is
the native historical-rule-coverage implementation (PR #1173).
Retain the following outside the candidate's control:

- the existing combined F04.03 evidence selection and raw SHA-256,
  paired live capture bundle, and signed archive subdirectories;
- the executable SHA-256 for the archive verifier (already in that
  selection) and the separate coverage verifier;
- a canonical native schema-2 observation dataset manifest and its
  domain-separated selected manifest SHA-256;
- the exact JSON array of original historical observations and its
  raw SHA-256.

The outer selection has exactly these keys:

```json
{
  "schema_version": 1,
  "kind": "selected_f0403_observation_evidence",
  "evidence_selection_sha256": "<raw SHA-256>",
  "coverage_verifier_sha256": "<raw SHA-256>",
  "manifest_sha256": "<native selected manifest SHA-256>",
  "events_sha256": "<raw SHA-256>"
}
```

Independently pin its exact bytes. Do not compute all the selected
pins from an untrusted package and call that independent selection.

## Replay

```sh
python3 -B scripts/review_context_observation_evidence.py \
  --selection observation-selection.json \
  --selection-sha256 "$OUTER_SELECTION_SHA256" \
  --evidence-selection combined-selection.json \
  --capture retained-live-pair/ \
  --archives retained-signed-archives/ \
  --archive-verifier /trusted/bin/verify-historical-rule-source \
  --coverage-verifier /trusted/bin/verify-historical-rule-coverage \
  --manifest canonical-observation-manifest.json \
  --events original-observations.json \
  --output observation-evidence-review.json
```

The wrapper replays the existing strict live-pair and dual-key archive
review, derives the native coverage selection from the exact same
Spot scope and historical partition, and passes private pinned copies
of those inputs to the independently selected coverage executable. It
checks the native receipt's complete field inventory, all scope and
commitment fields, nanosecond interval boundaries, per-slice counts,
total observation count, and empty partition count. No receipt from a
different signed archive, different manifest or different replay can
be substituted. The process uses a minimal environment and does not
pass credential-bearing configuration.

The output retains both complete reviews and their canonical
commitments. A result with `selected_observation_rule_coverage_verified`
and `same_signed_archive_partition_verified` true means that the selected
sealed observations are covered by the same declared rule partition
whose modeled comparisons and custody signatures were independently
replayed. The broader `historical_event_coverage_verified` flag remains
false: neither the upstream archive's completeness nor actual
effective-time continuity has been established. No actual production
session, build provenance, external source origin, performance,
execution reconciliation, or trading authorization is established.
Synthetic campaign tests are not actual production qualification.

The CLI refuses malformed, mismatched or incomplete evidence without
printing a partial result. Optional output is exclusively created with
private permissions outside retained evidence directories. Retain the
selected revision, actual verifier build provenance and both raw and
domain-separated commitments separately. Do not close F04.03 on this
receipt alone.

## Native composition regression campaign

Linux CI additionally executes the Cargo integration target
`context_observation_campaign` with both actual historical verifiers:

```sh
cargo test --locked -p apexes-backtest --test context_observation_campaign \
  actual_native_signed_context_observation_campaign -- --ignored --exact
```

The Rust fixture seals a three-day observation export, including an empty
day, nanosecond boundary observations, and two different Spot rule
increments. The Python harness creates separate Ed25519 collector and
reviewer keys, obtains real native rule comparisons, signs each selected
archive, and invokes the combined CLI against the actual coverage binary.
It verifies the private deterministic output and checks refusal of
substituted inputs, repinned changed/reordered observations, empty
intervals, invalid signatures, changed executable pins and interval
mismatches. No exchange or credential is contacted; the paired live
capture is explicitly a synthetic test fixture, not production evidence.

Both historical review paths also bound native stdout during execution
using a pipe and an absolute monotonic deadline. An oversized, incomplete,
nonzero or stalled response refuses the review without an output receipt.
On refusal the verifier process group is stopped and the direct child is
reaped. Executable selection remains independent; this is not a sandbox
for untrusted native code.
