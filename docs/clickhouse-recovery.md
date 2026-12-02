# Synthetic native ClickHouse backup and restore

Issue #434 qualifies a bounded storage-schema fixture, not deployment
recovery. Run on a dedicated disposable Linux Docker host with the
same locally available ClickHouse 25.12 image as the workspace CI:

```sh
docker pull clickhouse/clickhouse-server:25.12
python3 -m unittest discover -s scripts -p test_clickhouse_recovery.py -v
python3 scripts/qualify_clickhouse_backup.py
```

The script uses only the local Docker socket and resolves the local
image ID once. Two sequential fresh containers use that exact image,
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
ordered RowBinary bytes against the source. Only the sanitized
receipt is retained by CI, with the version, image ID, schema and
archive hashes, row counts, and per-table data digests.

This is SQL-only synthetic data. It is not a Rust codec/replay test,
multi-node ClickHouse consistency test, paired PostgreSQL/ClickHouse
atomic recovery test, production backup policy, or production RPO/RTO
measurement. No production data may be supplied. The local runner
has no Docker binary; unit guards ran locally, while real native
backup/restore must pass in hosted CI. See the official ClickHouse
[local-disk backup documentation](https://clickhouse.com/docs/operations/backup_restore/local_disk).
