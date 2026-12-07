# Retained Spot trade review attestation (#267)

## Scope

The restricted PostgreSQL exporter provides exact local order/fill evidence,
and the offline Spot identity reviewer compares the selected local and
venue trades. A separately retained comparison receipt is not itself proof
that its comparison was performed correctly. This increment adds an
independent deterministic replay before detached signing or verification.

The new command does not connect to PostgreSQL or the exchange, does not
acquire credentials, and never submits, modifies or cancels orders. It
requires the existing version-1 restricted window report and trade-evidence
envelope, the exact independently selected full journal digest, a pinned
capture manifest, each raw response file, and the retained identity-review
receipt. All source limits and strict admission rules still apply.

## Prepare and verify

Pin the exact selection, original window report, trade-evidence export,
capture manifest and review receipt using independently retained SHA-256
digests. Keep all artifacts in trusted private directories that are not
modified concurrently during verification; do not use the shared temporary
directory itself as an artifact parent. The manifest pins each raw response.

Example (environment variables contain the separately selected digests):

```sh
umask 077
python3 scripts/attest_spot_trade_review.py prepare \
  --selection selection.json --selection-sha256 "$SELECTION_SHA256" \
  --report report.json --report-sha256 "$REPORT_SHA256" \
  --trade-evidence trade-evidence.json --trade-evidence-sha256 "$TRADE_EVIDENCE_SHA256" \
  --manifest captures.json --manifest-sha256 "$MANIFEST_SHA256" \
  --review identity-review.json --review-sha256 "$REVIEW_SHA256" \
  --capture-dir /trusted/spot-trades --output message.bin
```

The command independently reruns the exact trade comparison and requires
the entire retained receipt to equal the reconstructed result, including
each difference, all counts, and every explicit nonclaim. Equality is
typed canonical JSON equality: boolean and integer fields cannot be
substituted. Formatting differences do not change the reconstructed
comparison but still change the signed exact receipt byte digest.

Review the prepared statement with the independent signer before signing:

```sh
openssl pkeyutl -sign -inkey signer-private.pem -rawin \
  -in message.bin -out signature.bin
```

The verifier accepts the same five selected inputs and capture directory,
with the pinned Ed25519 public-key fingerprint (SHA-256 of DER SPKI):

```sh
python3 scripts/attest_spot_trade_review.py verify \
  --selection selection.json --selection-sha256 "$SELECTION_SHA256" \
  --report report.json --report-sha256 "$REPORT_SHA256" \
  --trade-evidence trade-evidence.json --trade-evidence-sha256 "$TRADE_EVIDENCE_SHA256" \
  --manifest captures.json --manifest-sha256 "$MANIFEST_SHA256" \
  --review identity-review.json --review-sha256 "$REVIEW_SHA256" \
  --capture-dir /trusted/spot-trades --public-key signer-public.pem \
  --signature signature.bin --signer-key-sha256 "$SIGNER_SPKI_SHA256" \
  --output verification.json
```

## Signature semantics

The domain-separated message binds exact input digests, database and
journal identities, account-scope selection, window, captured response
digests/counts, reported OMS status, matched/missing/changed counts,
zero-fee policy and the exact retained receipt digest. The receipt limit
is 64 MiB. The private key is never read by this tool. Outputs are private
and exclusive, written only after pinned-input checks finish. A changed
file, fabricated receipt, incorrect key or invalid signature refuses
without a successful verification receipt.

Exit 0 means preparation or signature verification succeeded, not that
the selected trades matched or that the local journal reconciled. A
review containing differences or an OMS warning may be signed deliberately
and preserves those findings. Exit 1 indicates refusal. The statement
explicitly distinguishes replay of the comparison from replay of the
database and leaves source authenticity, account correspondence, coverage,
external exchange reconciliation and regulatory certification false.

## Qualification

The private socket-only PostgreSQL test uses fixed independently specified
Spot fixture values. It runs the actual restricted report and trade-evidence
CLI, the actual aggregate and identity reviewers, and actual detached
Ed25519 preparation/signature/verification for both local success and
warning outcomes. It also rejects changed raw capture bytes. The fixture
is not derived from the exported amounts and no exchange request occurs.

The Python unit suite covers forged receipt rejection, every selected
byte digest, retained discrepancies, formatting changes, incorrect
signer/signature, and exclusive file output. Actual authenticated account
capture, independently verified account mapping, source completeness and
independent evidence custody remain deployment acceptance work.
