# Dual-role USD-M income evidence attestation

This offline handoff binds independently pinned retained
[USD-M trade and income evidence](usdm-retained-income-review.md)
to two different Ed25519 public-key fingerprints. The collector
claims exact selected capture bytes and query descriptors; the
reviewer independently reproduces the entire comparison and
signs the exact collector proof plus the reproduced receipt.

The tool does not acquire data, access credentials, read a
private key or send a signing request. Select both public-key
SHA-256 fingerprints independently before preparing a statement.
The fingerprint is SHA-256 of the Ed25519 SubjectPublicKeyInfo
DER, as in the existing Spot attestation. The keys must differ.
Distinct keys alone do not establish independent operators,
custody, authorization or trust in a collector.

All commands receive the original six pinned inputs and
capture directories; for example:

```sh
common=(
  --selection selection.json --selection-sha256 "$SELECTION_PIN"
  --report report.json --report-sha256 "$REPORT_PIN"
  --trade-evidence trades.json --trade-evidence-sha256 "$TRADES_PIN"
  --manifest trade-manifest.json --manifest-sha256 "$MANIFEST_PIN"
  --contracts contracts.json --contracts-sha256 "$CONTRACTS_PIN"
  --income-manifest income-manifest.json --income-manifest-sha256 "$INCOME_PIN"
  --capture-dir trade-captures --income-dir income-captures
  --collector-key-sha256 "$COLLECTOR_KEY_PIN"
  --reviewer-key-sha256 "$REVIEWER_KEY_PIN"
)
python3 scripts/attest_usdm_income_review.py prepare-capture \
  "${common[@]}" --output collector.message
```

The collector independently inspects the selected claim and signs
the exact `collector.message` bytes externally. Retain a detached
64-byte raw Ed25519 signature and PEM public key. The message uses
a collector-specific domain prefix and canonical JSON. It binds
both role pins, exact input digests, database/journal/account
scope, window and the complete selected trade and income capture
descriptors (including exact response digests). No account or
query-execution authenticity is asserted.

The reviewer separately retains the original inputs, the canonical
income-review receipt produced by the review CLI, both trusted
key pins, collector public key and detached signature.

```sh
review=(
  --review income-review.json --review-sha256 "$REVIEW_PIN"
  --collector-public-key collector.pem --collector-signature collector.sig
)
python3 scripts/attest_usdm_income_review.py prepare-review \
  "${common[@]}" "${review[@]}" --output reviewer.message
```

This verifies the collector signature, recomputes the complete
income review from original bytes, and requires the exact
canonical receipt. The reviewer message uses a different domain
prefix, includes the exact collector message and signature hashes,
both role pins, selected scope, review digest and warning counts.
The reviewer inspects and signs those bytes externally. A valid
discrepancy report can be signed; attestation is not a success
certificate for its economic comparisons.

A verifier independently reconstructs both messages, verifies
both raw signatures against the independently selected pins,
and emits a private canonical verification receipt:

```sh
python3 scripts/attest_usdm_income_review.py verify \
  "${common[@]}" "${review[@]}" \
  --reviewer-public-key reviewer.pem --reviewer-signature reviewer.sig \
  --output verification.json
```

Exit 0 means the requested preparation or signature verification
succeeded, **not** that trade, income or account reconciliations
passed. Exit 1 refuses malformed, mismatched, untrusted-key or
tampered inputs with a generic error and no output artifact.
Original input pins, existing capture and replay bounds, and
singly linked regular-file rules apply. Output is exclusive and
mode 0600. Role substitution, signature truncation, changed
manifests, repinned replacement captures and edited receipts
cannot reuse the original signatures.

This protocol authenticates key signatures over exact statements,
not actual exchange source provenance, account identity, capture
coverage, wallet/realized P&L/funding reconciliation, database
replay, compliance or trading authorization. Keep real capture
material and keys private; external service evidence remains
necessary for production qualification.
