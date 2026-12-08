# Gate-scoped signed production dossier review (#266)

The existing production release gate verifies completeness and exact file
integrity, not reviewer identity. The separate signed review tool joins all
required gates to a pinned gate-specific Ed25519 reviewer registry and an
independently selected exact release, dossier, and signature bundle. It
cannot perform any deployment, trading, or external service operation.

Keep the original dossier and its evidence directory as described in
production-validation.md. Use a separate independently controlled registry
file with schema_version 1, namespace, and reviewers. Each reviewer entry
has identity, key_sha256 (lowercase SHA-256 of the Ed25519 DER public key),
public_key_pem (PEM text), and gates (nonempty array of exact gate names).
The registry must cover every required gate and must not contain duplicate
identities, key fingerprints or gate entries within an identity. The
dossier's named reviewer must be explicitly assigned to that gate. There
is no fallback to a generic key, name-only review or implicit authorization.
The namespace and exact registry digest are part of every signed message.
Keep private keys in separately controlled signer environments.

Prepare one exact message per gate using the complete pinned dossier,
independently selected commit, release digest and registry digest:

    python3 scripts/signed_production_gates.py \
      --manifest dossier/dossier.json --manifest-sha256 "$DOSSIER_PIN" \
      --commit "$COMMIT" --release-sha256 "$RELEASE_PIN" \
      --registry reviewers.json --registry-sha256 "$REGISTRY_PIN" \
      prepare --gate workspace_ci --output workspace-ci.message

Preparation refuses any incomplete gate or unauthorized reviewer, including
other gates in the dossier. A reviewed message contains a domain prefix
APEXES-PRODUCTION-GATE-REVIEW-V1 followed by a newline and canonical JSON
binding the exact gate name, category, disposition, evidence path and
digest, reviewer identity and key fingerprint, exact commit, release,
dossier and registry. Review the full message and independently selected
evidence before signing in the authorized key-custody environment:

    openssl pkeyutl -sign -rawin -inkey reviewer-private.pem \
      -in workspace-ci.message -out workspace-ci.signature

The collector never reads private signing keys. Assemble a separate JSON
bundle with exactly schema_version (1), namespace, registry_sha256,
manifest_sha256, commit, release_sha256, signatures. The signatures object
must map every required gate name to the lowercase hex encoding of its
exact 64-byte detached signature. No gate may be omitted, substituted or
duplicated. Independently retain the exact bundle SHA-256.

Verify with the same common independent selections and:

    verify --bundle signed-gates.json --bundle-sha256 "$BUNDLE_PIN" \
      --output verified-gates.json

Verification reconstructs every message from the independently pinned
inputs, checks every Ed25519 signature with the selected gate's reviewer
key, and verifies exact evidence bytes both before and after signature
verification. Input descriptor and parent identity guards are retained
during review. The output is exclusive and private; place it outside
the immutable dossier and registry directories. An existing output is
never replaced. All required gate signatures must pass; malformed,
incomplete, unauthorized or changed inputs refuse without success output.

The output commits to the exact gate evidence, message and signature
digests and reports reviewer count. The result is an observation of
selected key authorization and signatures, not evidence that a signer
reviewed the material competently, that named people are independent,
that external evidence is truthful, that a key is still unrevoked, or
that the deployment is qualified. No production, execution or trading
authorization is emitted. The registry is a separately trusted immutable
snapshot: rotation or revocation requires new selections and signatures.
No external custody, clock attestation, or atomic filesystem snapshot
is asserted. Keep the original selection and evidence under independent
custody and do not use fixture signatures as production qualification.

Tests use real disposable Ed25519 keys and cover valid two-reviewer
verification, gate-scope and wrong-key refusal, signature swapping,
missing/extra/malformed signatures, pin substitution, blocked gates,
changed evidence and registry, duplicate identities, input symlinks,
mutation during review and exclusive CLI output.
