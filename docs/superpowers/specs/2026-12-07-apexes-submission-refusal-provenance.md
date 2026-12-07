# Definite submission refusal provenance (#267)

## Scope

A durable order can become Rejected because a local health gate closed
after its pre-dispatch marker was written, or because the gateway returned
a definite rejection. Older rows and later reconciliation-driven
rejections cannot necessarily distinguish these cases. OMS migration 7
adds three nullable columns to the existing orders table and a constraint
binding known provenance to rejected, unfilled, exchange-ID-free rows
with a valid refusal timestamp. It does not reclassify existing rows.
Migrations 1–6 remain unchanged. Apply the migration with the migration
owner before starting a restricted runtime using this binary.

The manager atomically resolves the pre-dispatch Submitting marker and
retains one of two classifications:

- local_health_gate: no gateway call was made after the local gate
  closed; no gateway reason digest.
- gateway_definite_rejection: the gateway returned its definite rejection
  variant. A SHA-256 commitment covers the exact UTF-8 reason string
  returned by that adapter, prefixed by the bytes
  apexes-gateway-submission-refusal-v1 followed by NUL.

The latter is not proof that an exchange received the request. A gateway
can classify local validation as definite rejection. Neither raw gateway
strings nor private health messages are stored by the new path. This is
a commitment, not encryption or a guarantee against guessing short
reasons; protect it with the same access policy as the journal. It
cannot reconstruct the reason or attest original exchange response bytes.
Keep independently acquired raw exchange evidence under separate approved
custody if required.

The transition requires a still-unresolved New/Submitting marker, no
exchange ID, no fills and no previous refusal provenance. Failure leaves
the existing unresolved guard in place and faults managed health.
Existing parent-capital settlement follows the same order as before;
no submission, cancellation, recovery or flatten authority is added.
Uncertain outcomes remain unresolved and are never classified as definite
refusals by this path. Cancellation refusals and later reconciliation
outcomes are not covered.

## Read-only export

The complete and windowed reports retain their existing wire schema.
Known refusal provenance is included in the existing ordered journal
digest; absent fields are omitted in the hash projection so legacy rows
do not acquire fictitious provenance. Invalid provenance is a report
exception. The new complete evidence envelope is version 1 and requires
the same restricted principal, independently selected database identity
and exact complete journal digest as the existing export. It has no
window mode because legacy rows have no independently known refusal time.

```sh
umask 077
export-execution-report --submission-refusals selection.json > submission-refusals.json
```

Use the existing APEXES_EXECUTION_REPORT_POSTGRES_URL environment variable.
The selection must omit window and include expected_journal_sha256.
The envelope contains the complete original report and every currently
rejected order sorted by local UUID. It includes instrument identity,
created/updated timestamps and nullable refusal kind, refusal observation
time and gateway reason digest. All three are null for unclassified
rows. This is a snapshot projection, not exhaustive history or proof of
venue completeness. The ordinary signature tool accepts the embedded report format only.
Use the dedicated detached refusal-evidence attestation described in
[post-trade-reporting.md](../../post-trade-reporting.md) to bind the complete
outer envelope independently.
Exit 0/2 preserves the complete report reconciliation status; exit 1
refuses admission or output. Discard incomplete output.

## Verification

The unit suite checks legacy identity preservation, digest changes,
invalid provenance and round trips. The actual PostgreSQL tests exercise
the manager's gateway rejection transition, failed audit persistence
and retained submission guard, existing terminal callback semantics,
version-six migration and restricted exporter selection. Local gate
projection is tested with controlled retained rows. No real exchange
requests or production data access occur. Real venue reason retention,
independent authenticity and complete incident coverage remain open.
