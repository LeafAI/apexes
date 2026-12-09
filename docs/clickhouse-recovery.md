# Synthetic native ClickHouse backup and restore

Issue #434 qualifies a bounded storage-schema fixture, not deployment
recovery. Run on a dedicated disposable Linux or macOS Docker host with
a local Unix-socket Docker context and the same locally available
ClickHouse 25.12 image as the workspace CI:

```sh
docker context show
docker pull clickhouse/clickhouse-server:25.12
python3 -m unittest discover -s scripts -p test_clickhouse_recovery.py -v
python3 scripts/qualify_clickhouse_backup.py
```

The script resolves the selected Docker context and refuses TCP, SSH,
missing, or non-socket endpoints before invoking Docker. It discovers the
Docker CLI from the caller's PATH, preserves only HOME and Docker context
configuration needed by the CLI, and pins every subsequent operation to
the inspected local Unix socket. This supports macOS local runtimes such
as Colima without accepting a remote daemon. The image ID is resolved once.
Two sequential fresh containers use that exact image,
no published ports, network mode none, no privileged mode, and bounded
CPU, memory, process and query limits. The only bind mount is a generated
read-only server configuration with a dedicated backup path. Anonymous
container volumes are removed with the containers. No existing
ClickHouse endpoint, credentials or production database are accepted.

The source extracts the five legacy storage table DDL literals plus
raw depth and finalized DEX batch DDL from the checked-out Rust source.
Eleven synthetic rows cover exact Decimal(38,10), millisecond timestamps,
nullable fields, UInt64 boundary values, nested depth tuples, and opaque
batch JSON. The native BACKUP operation creates a ZIP archive. Its byte
length (limited to 64 MiB) and SHA-256 must match on the source, private
temporary host directory, and fresh target before native RESTORE.

The target must not already contain the synthetic database. The
qualification compares the exact table inventory, ordered column
metadata, engine/key metadata, per-table counts and deterministic
ordered RowBinary bytes against the source. CI retains the synthetic archive, sanitized receipt (version, image ID,
schema and archive hashes, row counts, per-table data digests), and
offline review in the existing synthetic recovery artifact. The separate
paired-recovery receipt artifact remains receipt-only.

This is SQL-only synthetic data. It is not a Rust codec/replay test,
multi-node ClickHouse consistency test, paired PostgreSQL/ClickHouse
atomic recovery test, production backup policy, or production RPO/RTO
measurement. No production data may be supplied. The host must have a running local Docker-compatible runtime and the
pinned image already available; the drill never pulls images or connects
to a remote daemon. The same guard suite runs without Docker, while the
native backup/restore drill requires the local runtime. See the official ClickHouse
[local-disk backup documentation](https://clickhouse.com/docs/operations/backup_restore/local_disk).

## Bounded transfer and independently selected archive review (#597)

Docker command capture drains binary stdout and stderr separately with
hard byte budgets (64 MiB and 1 MiB respectively) and a monotonic deadline
of at most 60 seconds per invocation. Overflow or timeout terminates the
CLI process group and reaps the child; a Docker daemon may still retain
resources from an ambiguous invocation. Use the dedicated disposable host
and inspect it after failures; this is not a daemon-wide cancellation or
cleanup guarantee. Neither captured diagnostic stream is echoed on refusal.

The host archive is opened without following its immediate parent or leaf
symlink, must be a bounded singly linked regular file, and is streamed into
SHA-256 without loading the entire archive. The pinned archive is rechecked
around the named Docker import and after exact restore verification. The
parent and leaf checks are sequential; use trusted private immutable
inputs and ancestors. They do not provide an atomic snapshot or protect
against hostile local writers or a compromised Docker daemon.

To retain the original synthetic archive after a successful restore, use
an existing private output directory and a previously unused filename:

```sh
python3 scripts/qualify_clickhouse_backup.py \
  --retain-archive /private/synthetic-clickhouse.zip \
  > /private/synthetic-clickhouse-recovery.json
```

The optional archive copy is exclusively created with mode 0600, checked
against the pinned source digest and size, reread and synced together with
its directory. A publication failure can leave incomplete or ambiguous
bytes; retain them for inspection and use a fresh filename on retry.
Only a successful exit and receipt mark the completed experiment. Preserve
the SHA-256 of the successful receipt independently using trusted storage.

Review the selected receipt and matching archive without Docker:

```sh
python3 scripts/verify_clickhouse_recovery_archive.py \
  --receipt /private/synthetic-clickhouse-recovery.json \
  --archive /private/synthetic-clickhouse.zip \
  --sha256 "$EXPECTED_RECEIPT_SHA256"
```

The offline reviewer checks the existing receipt schema against the checked
out DDL, selected receipt hash, exact archive size and hash, and both file
identities. Use the matching source revision. It never opens ZIP entries,
executes a restore or authenticates the producer. The explicit output flags
leave archive-content validation, deployment recovery and retention authority
false. CI's same-run hash is a reproducibility check, not independent
producer authentication. Only the fixed SQL fixture is retained; no real
backup, production data or credentials are accepted by the drill.
