# JetStream baseline and recovery evidence closure (8.3)

Part of #240. The baseline transport, replica, scope and ACL receipts
can now be reviewed alongside separately selected synthetic recovery and
external failover receipts. A selection is not a common execution.

## Evidence layout

Use a dedicated retained directory with the following fixed layout:

```text
closure.json
baseline/
  baseline.json
  replicas.json
  scopes.json
  acl.json
examples/
  accounts.conf
  testnet/
    testnet-capture.json
    testnet-inbox.json
    testnet-stream.json
    testnet-consumer.json
  mainnet/
    mainnet-capture.json
    mainnet-inbox.json
    mainnet-stream.json
    mainnet-consumer.json
qualification/
  qualification.json
  campaign.json
  synthetic/
    suite.json
    ... selected synthetic receipts ...
  batch-01/
    ... selected external runs ...
  batch-02/
    ... optional selected external runs ...
```

The existing qualification index layout and CLI are unchanged. The
examples are retained copies of the exact reviewed example bytes, not
whatever happens to be checked out at review time.

The closure manifest is a strict JSON object with five fields:
schema_version (integer 1), kind (selected_jetstream_baseline_closure),
qualification_sha256 (digest of qualification/qualification.json),
baseline_sha256 (map from the four baseline roles to exact receipt
digests), and example_sha256 (map from the nine fixed example filenames
to exact example digests).

Supply the independently retained digest of closure.json:

```sh
python3 -B scripts/review_jetstream_baseline_closure.py \
    --root "$selected_evidence_directory" \
    --sha256 "$independently_selected_closure_sha256"
```

The digest is not a signature. Computing a new digest from untrusted
evidence is not independent selection.

## Verification

The three component roots are independently bounded and their identities
are bound to the outer directory. All selected leaves across the three
components are pinned before baseline or recovery receipt interpretation.
Existing recovery manifests select four or five synthetic receipts and
two through six external runs. The complete closure selects 27 through
40 regular singly linked files, including all manifests. All selected
digests and file identities must be distinct.

The baseline contracts and pinned component versions are revalidated.
The selected example digest map must exactly match both the scopes and
ACL receipts. The eight JSON example contracts are checked with the
existing strict validator, and the expected number of ACL denials is
recomputed from the selected example scopes. Account include bytes are
bound but their NATS semantics are not independently parsed.

The existing recovery index review retains its report contract. Its
selection and review phases are separated so every descriptor can be
retained throughout the enclosing closure. The final recursive rehash
and identity checks happen after both baseline and recovery reviews
and before release of any descriptor. This is not an atomic snapshot.

## Interpretation

Baseline recorded replay lengths and replica leader transitions are
reported separately from synthetic recovery and external failover.
There is no summation of sequence numbers, inferred common timeline,
physical server identity or assumed shared configuration between
receipts. No raw broker IDs, addresses or account bytes are emitted.
The reviewer does not connect to a broker or provision any resources.

The selected contracts may demonstrate recorded synthetic scope and
backpressure behavior, but do not independently prove individual ACL
events, configuration semantics, physical multi-host operation,
power-loss durability or production deployment approval.

## Tests

Regression coverage includes minimum and maximum closure sizes,
strict manifests, deterministic output, wrong digests, cross-component
digest reuse, inconsistent example selection, rehashed invalid scope
and ACL counts, unsafe file types, directory replacement, mutation
across component reviews, and CLI refusal without partial output.
The pinned-dependency JetStream CI script runs the new test module.
