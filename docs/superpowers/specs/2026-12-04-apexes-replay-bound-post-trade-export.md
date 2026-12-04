# 6.3 — Replay-bound internal post-trade export

Refs #267. The existing portable journal verifier and internal review
exporter have complementary contracts. The verifier reconstructs the
report from an independently selected journal prefix. The exporter
validates report structure and policy binding, but alone does not prove
the report was reconstructed from that journal. This optional workflow
requires both checks in one invocation. The existing bundle schema,
journal rules and export CLI remain unchanged.

## Select inputs

Use a trusted build of verify-post-trade-evidence. Cargo may hard-link
build products; use a private, singly linked executable copy. The
operator selects SHA-256 digests of the exact executable, journal
selection, evidence and review policy bytes independently of the
candidate files. Keep those commitments in a trusted location.

The existing review policy must bind the SHA-256 of the exact report
bytes emitted by the selected Rust verifier, not a reformatted report
or a hand-edited summary. Prepare the policy through the existing
internal review process; this workflow does not invent reviewer labels
or approve the report.

```sh
python3 -B scripts/replay_post_trade_export.py export \
  --binary /private/verifier --binary-sha256 <selected-verifier-sha> \
  --selection /private/selected.json --selection-sha256 <selected-selection-sha> \
  --evidence /private/evidence.json --evidence-sha256 <selected-evidence-sha> \
  --policy /private/policy.json --policy-sha256 <selected-policy-sha> \
  --destination /private/new-bundle
```

Use the same arguments with the verify action to review an existing
bundle. Both actions run the verifier anew. The original report export
verify command remains available for structural review without replay.

## Execution and evidence

The wrapper checks the selected bytes of four regular singly linked
files using the existing file reader. It verifies the journal selection
schema and policy account, sequence and journal digest before replay.
A private temporary copy of the executable and input bytes is used,
with no inherited account environment, disabled stdin and discarded
stderr. The subprocess is limited to 120 seconds and a 16 MiB regular
output file; selection, evidence and executable are limited to 4 KiB,
128 MiB and 512 MiB respectively. The verifier is trusted; this is not
a sandbox. Input and executable copies are checked after execution.

The report must match the selected account, sequence and journal digest,
reconcile native balances and exception counts, and have the exact
policy-selected source digest. Publication uses the existing exclusive
private bundle writer. Both actions then verify the complete existing
inventory and byte-for-byte reproduction of its six files.

The stdout receipt binds all four input digests, report and manifest
digests and every exported file's digest and size. Retain that receipt
separately. A refused invocation emits no positive receipt; a failure
during publication may leave a partial or unacknowledged directory.
Do not reuse a failed destination or treat its contents as acknowledged.
The wrapper does not retain the raw journal or executable in the bundle;
retain those selected bytes separately for replay. Protect all input
and destination ancestors and treat reports and journals as confidential.

## Verification

```sh
python3 -B -W error::ResourceWarning -m unittest discover -s scripts \
  -p test_replay_post_trade_export.py -v
cargo test --locked -p apexes-oms --test post_trade_report -- --ignored --test-threads=1
```

The Python regressions use a bounded subprocess stand-in, not a second
journal implementation. On Unix, the existing PostgreSQL integration
fixture now also requires Python 3 and runs the actual Rust verifier
through export, repeated verification and tampered CSV refusal. It
checks the exact replayed source and matching receipts. Only synthetic
account data is exercised.

This establishes selected local replay and internal review formatting,
not independent source provenance, complete venue activity, legal or
regulatory approval, submission authority, live exchange reconciliation
or permission to trade. Issue #267 remains in progress.
