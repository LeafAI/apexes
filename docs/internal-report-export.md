# 11.4 — Internal report evidence export

This increment supports offline review of a retained version-1
[post-trade capital report](post-trade-reporting.md). It is not a
regulatory filing format, compliance determination or submission
mechanism. It does not assert a jurisdiction's requirements.

## Review contract

Before export, qualified compliance counsel and an independent reviewer
must establish the applicable legal entity, jurisdiction, account/venue
coverage, required reporting periods, data fields, reporting deadlines,
beneficial-owner and transaction-level evidence, and retention/access
policy. Record their externally maintained policy and review references.
Do not infer these from the exchange, currency or venue name.
No personal data, credentials or production report artifacts belong in
Git or hosted CI.

Prepare a private policy-binding JSON file with these exact fields:

| Field | Meaning |
|---|---|
| schema_version | Integer 1 |
| policy_id, jurisdiction, review_reference | Independently maintained opaque identifiers |
| reviewer, prepared_by | Distinct reviewer and preparer labels |
| account | Exact report account identity |
| sequence, journal_sha256 | Exact report head and journal digest |
| source_sha256 | SHA-256 of exact retained report bytes |
| purpose | internal_review |
| scope | genesis_to_head |

Labels are restricted to 1–128 ASCII alphanumeric/period/underscore/
colon/hyphen characters, beginning with alphanumeric. The distinct
labels are a structural check, not proof of reviewer identity or
approval. Obtain the expected source and policy digests from independent
trusted retention, not from an untrusted bundle itself.

## Export and verification

```sh
python3 scripts/report_export.py export \
  --source private/source.json --policy private/policy.json \
  --source-sha256 "$EXPECTED_SOURCE_SHA256" \
  --policy-sha256 "$EXPECTED_POLICY_SHA256" \
  --directory private/new-bundle

python3 scripts/report_export.py verify \
  --source-sha256 "$EXPECTED_SOURCE_SHA256" \
  --policy-sha256 "$EXPECTED_POLICY_SHA256" \
  --directory private/new-bundle
```

The parent directory must already exist and be trusted, private and
immutable to other writers throughout export and verification. Use an
encrypted and access-controlled filesystem. The exporter exclusively
creates a mode-0700 directory, with mode-0600 files and manifest last.
It never replaces an existing directory. Export uses pinned parent and
bundle descriptors, checks named identities and rereads the complete
contents before acknowledging success, and syncs both directories. On
error it retains the incomplete or ambiguous directory for review instead
of recursively deleting it. Verify and reconcile that evidence before
removal or retry using a new directory. An interrupted bundle is not
valid until it passes verification. The verifier reconstructs the
expected exact inventory and bytes from the retained source and policy,
checks both externally expected hashes and refuses extra files,
missing files or symlinks. Reads use a pinned directory descriptor,
nonblocking no-follow opens, regular singly linked files, and bounded
size checks. Verification requires caller-owned mode-0700 directories
and mode-0600 files; observed descriptor metadata or inventory changes
and directory replacement cause refusal. Standalone input files must
be regular and singly linked; their privacy is the caller's responsibility.
This does not establish an atomic snapshot against hostile writers: keep
all ancestors and inputs private and immutable throughout review.
It is not a substitute for signed retention,
crash-safe publication or protection from a privileged writer.

Both commands produce only a manifest digest, integrity status and
submission_authorized=false. Refusal returns exit 2 with a generic
diagnostic. Exit 0 asserts only the checks described here.

The bundle contains exact source.json and policy.json; balances.csv
with sorted asset names and exact native decimal amounts; exceptions.csv
with ordered operation identities and dispositions; summary.json with
scope, counts, freeze state and review metadata; manifest.json with
exact file digests and sizes. Exposure detail is retained only in the
original source and is not interpreted. Missing amounts in a native
asset map are zero, not imputed exchange activity. CSV is a machine
export, not a spreadsheet; import decimals as text to avoid precision
loss. Inputs are bounded to 16 MiB each, 10,000 operations and 1,024
assets. Duplicate JSON fields, invalid amounts, inconsistent balances,
counts, exception order, repeated operation UUIDs and mismatched policy
bindings are refused.

## Qualification and remaining scope

```sh
python3 -m unittest discover -s scripts -p test_report_export.py -v
```

Synthetic fixtures test exact decimal export, deterministic receipts,
source/policy binding, invalid data refusal, private output, tampering
and CLI failure redaction. They do not qualify live journal integration
or legal requirements. A qualified jurisdiction-specific policy,
authoritative transaction/account/beneficial-owner data, independent
authentication and retention, real report-format validation and
authorized submission/delivery remain open. The capital report is a
genesis-to-head aggregate without execution timestamps, not a
time-window ledger or evidence of complete exchange trading.
The authoritative feature row remains unchanged.
