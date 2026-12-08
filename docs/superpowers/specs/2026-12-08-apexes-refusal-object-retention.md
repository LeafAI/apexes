# Exact-version S3 retention of signed submission-refusal evidence (#267)

The existing detached signature binds the complete selected OMS rejection
projection and its classification totals, but the original verification
receipt did not demonstrate retention of the signed preimages. This
workflow uses the existing bounded HTTPS/SigV4 S3 transport to retain and
retrieve those exact bytes. It requires explicit operator-selected
credentials and destination; no real bucket or venue account is used in
the automated tests.

## Archive

Prepare and sign the complete refusal projection using the existing
attestation command. Retain the independent SHA-256 pins for selection,
evidence and signer's Ed25519 SPKI. Provision a dedicated S3-compatible
bucket with Object Lock and versioning enabled and independently review
the endpoint, account, key custody and retention policy.

Use an explicit future UTC retention deadline (whole seconds required).
Use a protected credential file with the existing S3 transport schema;
a private custom CA file requires its independent SHA-256 pin. The
operator must authorize retention of the exact evidence bytes because
the archive contains sensitive execution metadata.

    python3 scripts/retain_submission_refusals.py \
      --endpoint "$ENDPOINT" --region "$REGION" --bucket "$BUCKET" \
      --namespace "$NAMESPACE" --retain-until "$UTC_DEADLINE" \
      --credentials-file s3-credentials.json \
      --selection-sha256 "$SELECTION_PIN" \
      --evidence-sha256 "$EVIDENCE_PIN" --signer-key-sha256 "$SIGNER_PIN" \
      --receipt retention.json archive --selection selection.json \
      --evidence submission-refusals.json --public-key custodian.pem \
      --signature refusal-signature.bin

The canonical versioned envelope contains exact base64 selection,
evidence, public-key and signature bytes. It has a 96 MiB total bound
and retains the existing individual bounds, including the 64 MiB report
limit. Full signature and selected projection admission happen before
any network request. The content-addressed object key includes the
complete archive SHA-256. Upload is conditional create-only, in
COMPLIANCE mode, and verifies provider lock/versioning configuration.
A conditional collision is accepted only if existing bytes are exact
and meet the selected deadline. No existing version is overwritten,
deleted, or extended by the tool.

Successful creation verifies the exact returned version's HEAD and
version-pinned GET, exact metadata digest and body length, retention
mode/deadline, and byte-for-byte equality with the admitted archive.
A failed post-upload verification can leave a retained object; no
success receipt is issued. A receipt is created exclusively with
private permissions. Preserve the archive digest and returned version
ID through an independent custody channel.

## Independent retrieval

On the receiving host supply the same independent selection, evidence
and signer pins, independently retained archive digest and immutable
version ID, the explicitly selected destination and minimum future
deadline. Use a separate read-only S3 identity. Replace the archive
subcommand and its arguments with:

    retrieve --archive-sha256 "$ARCHIVE_PIN" --version-id "$VERSION"

and choose a new receipt path. Neither the original files, database nor
private signing key is needed. Both HEAD and GET explicitly select the
version ID; the receiver never substitutes whichever object version
is currently latest. It reconstructs the signature statement from the
retrieved bytes, checks all independent pins and verifies the signature
again. Retention must still be unexpired at review completion.

## Scope and limitations

Provider-reported retention plus successful version-specific byte
readback is not proof of independent custody, cross-account replication,
provider authenticity beyond the selected TLS endpoint, database replay,
venue reconciliation or regulatory certification. The archive preserves
the producer's reported exit code; an exception remains an exception.
There is no automatic upload, rotation, retention-policy modification
or trading authority. Actual external account and independent custody
qualification remain open.

Tests use disposable real Ed25519 keys and loopback HTTPS with
independent SigV4 validation, conditional creation, exact version
retrieval, tampering, incorrect pins, retention and version refusal,
bounded parsing, exclusive receipts and CLI roundtrip.
