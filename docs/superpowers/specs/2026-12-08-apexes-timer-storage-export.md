# Explicit ClickHouse timer evidence archive and export (#252)

The engine's timer evidence file formats are now supported by a
separate opt-in ClickHouse archive. All three existing closed-capture
kinds (turns, pending, supplemental) preserve their exact canonical
envelopes, including observation order and schedule receipt. This is
not a live journal, managed checkpoint, or order/recovery authority.

## Database and credential selection

The new binary is built with the engine package:

    cargo build --locked -p apexes-engine --bin apexes-timer-storage

Use a trusted local ClickHouse service, an explicitly selected database
and login, and a dedicated APEXES_TIMER_ARCHIVE_PASSWORD variable.
The current workspace ClickHouse transport has no TLS connector.
The CLI therefore permits literal HTTP loopback only (127.0.0.1 or
[::1]); DNS aliases, remote routes, HTTPS, URL credentials, query
parameters and alternate paths refuse. Run on the trusted storage host
or arrange a separately authorized, independently secured local route.
The command does not create a tunnel or claim remote server identity.
An explicitly empty password is allowed for a disposable fixture only;
production deployments should configure dedicated restricted accounts.
No generic credential, source database URL or trading credential is read.

An authorized administrator provisions the isolated table once:

    apexes-timer-storage --clickhouse-url http://127.0.0.1:8123 \
      --database apexes --user ARCHIVE_ADMIN provision \
      --confirm provision-timer-evidence-archive

No database, account, grants or other historical tables are created or
altered. Publication does not implicitly provision or repair the table.
Grant the separately selected writer INSERT and SELECT on this table;
the independent exporter needs SELECT only. The roles must permit the
bounded query settings used by the selected operation.

## Publish a completed capture

Select a stable session ID (1–64 ASCII alphanumeric characters,
underscores or hyphens), the evidence kind, a bounded regular capture
file, the independently retained corresponding receipt file and its
exact SHA-256, and the independently selected instrument scope JSON.
Do not derive the expected receipt from an untrusted archived record.

    apexes-timer-storage --clickhouse-url http://127.0.0.1:8123 \
      --database apexes --user ARCHIVE_WRITER publish \
      --kind pending --session reviewed-session-1 \
      --receipt receipt.json --receipt-sha256 "$RECEIPT_FILE_SHA256" \
      --scope scope.json --capture pending.json \
      --confirm publish-selected-timer-evidence

Before any storage call the engine validates the receipt pin, receipt
metadata, kind, scope and full canonical capture using the existing
evidence decoders. The archive stores opaque UTF-8 bytes and the
selected logical receipt digest under (session ID, kind).
Storage has its own bounded row and result checks; the engine's
kind-specific limits and causal verification are stricter.

Use one cooperating writer per key and a single independently selected
database endpoint. A unique exact existing record is reported as
already_present; a changed record or even an identical physical
duplicate is refused. A fresh insert requires exact read-after-write
verification before reporting inserted. No automatic retry or
deduplication is performed after an uncertain insertion or timeout.
Reconcile the same endpoint/key with independent evidence before
explicitly retrying. MergeTree does not provide unique-key enforcement
or concurrent-writer exclusion; external serialization is required.

## Read-only export

Use a separate selected read-only account and the same independent
receipt and scope selection:

    apexes-timer-storage --clickhouse-url http://127.0.0.1:8123 \
      --database apexes --user ARCHIVE_READER export \
      --kind pending --session reviewed-session-1 \
      --receipt receipt.json --receipt-sha256 "$RECEIPT_FILE_SHA256" \
      --scope scope.json --output verified-pending.json

The reader requests read-only mode and rejects locally any provisioning
or publication call. Export selects at most two physical rows to detect
ambiguity; there is no DISTINCT, FINAL, ordering preference or fallback.
The complete returned record must match the selected session, kind and
receipt digest. The engine revalidates canonical bytes, scope and
receipt before the existing exclusive durable file creation routine.
An existing output is never overwritten. A failed filesystem operation
may leave a partial new file; do not treat it as verified evidence.
An absent row, duplicate, corrupt payload, mismatched receipt or scope,
or connection failure refuses. The CLI has a 90-second operation timeout,
with no automatic retry; an uncertain publication must be reconciled.

A successful publication/export reports the selected identity and
receipt, with recovery_authorized and trading_authorized both false.
It does not assert authenticity of the receipt, multiwriter safety,
cross-replica consistency, remote custody, managed restart, continuous
market coverage or authenticated venue access.

## Qualification

Local tests validate record bounds and identity, all three canonical
evidence formats, independent pin and kind refusal, exact byte export,
changed row identity/payload refusal, and endpoint restrictions. The
actual changed storage crate and new CLI passed strict targeted Clippy.
Both existing hosted ClickHouse test targets now include real-service
drills: one tests isolated-key publication, exact retry, read-only
selection, conflicts and duplicate physical rows; the other launches
the actual new engine binary and checks pinned publication/export,
wrong receipt, wrong scope and no overwrite. They compile locally
against compatible cached dependencies; actual ClickHouse execution
requires the existing disposable hosted CI service.

No external or production service was contacted during local tests.
