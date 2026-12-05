#!/usr/bin/env python3
"""Isolated synthetic OMS, EMS, account catalog and capital backup/restore drill."""
import argparse
import hashlib
import json
import os
import subprocess
import sys
import tempfile
from decimal import Decimal
from pathlib import Path

import postgres_execution_fixture as execution

ROOT = Path(__file__).resolve().parents[1]
CATALOG_MIGRATIONS = ROOT / "crates/apexes-engine/migrations"
TABLES = {
    "orders": "id",
    "fills": "id",
    "apexes_catalog_migration": "singleton",
    "apexes_catalog_accounts": "account_id",
    "apexes_catalog_configs": "account_id, revision",
    **execution.TABLES,
}
ROW_COUNTS = {**dict.fromkeys(TABLES, 1), **execution.ROW_COUNTS}
SEED = """
INSERT INTO orders(id,exchange_order_id,symbol,venue,asset_class,side,order_type,
 quantity,price,filled_quantity,status,created_at,updated_at)
VALUES ('00000000-0000-0000-0000-000000000001','synthetic-order','BTCUSDT',
 'Binance','Spot','Buy','Limit',2,100,1,'PartiallyFilled','2026-01-01Z','2026-01-01Z');
INSERT INTO fills(id,order_id,exchange_trade_id,symbol,venue,side,price,quantity,
 fee,fee_currency,filled_at)
VALUES ('00000000-0000-0000-0000-000000000002',
 '00000000-0000-0000-0000-000000000001','synthetic-trade','BTCUSDT',
 'Binance','Buy',100,1,0.01,'USDT','2026-01-01Z');
"""


def run(*args, input_text=None, expected=0, timeout=60):
    result = subprocess.run(
        args, input=input_text, text=True, capture_output=True,
        timeout=timeout, env={
            "PATH": os.defpath,
            # macOS Homebrew PostgreSQL refuses startup under the synthetic
            # `C` locale; retain deterministic locale behavior on Linux.
            "LC_ALL": "en_US.UTF-8" if sys.platform == "darwin" else "C",
            "TZ": "UTC",
        },
        check=False,
    )
    if result.returncode != expected:
        raise RuntimeError(f"{Path(args[0]).name} unexpected exit {result.returncode}")
    return result.stdout


def catalog_fixture():
    bootstrap = (CATALOG_MIGRATIONS / "0000_catalog_bootstrap.sql").read_text()
    migration = (CATALOG_MIGRATIONS / "0001_account_catalog.sql").read_text()
    checksum = hashlib.sha256(migration.encode()).hexdigest()
    account = "00000000-0000-0000-0000-000000000010"
    account_bytes = bytes.fromhex(account.replace("-", ""))
    payload = json.dumps({
        "symbols": ["BTCUSDT"],
        "risk_limits": {
            "max_order_notional": "100", "max_order_quantity": "1",
            "max_position_per_symbol": "2", "max_daily_trade_count": 10,
            "min_account_equity": None, "max_daily_volume": None,
        },
        "stale_data_timeout_secs": 60,
    }, separators=(",", ":"))
    digest = hashlib.sha256(b"apexes-account-config-v1" + account_bytes
                            + (1).to_bytes(8, "big"))
    for field in ("testnet", "synthetic-catalog", payload):
        value = field.encode()
        digest.update(len(value).to_bytes(8, "big"))
        digest.update(value)
    seed = f"""
    INSERT INTO apexes_catalog_migration VALUES (true,1,'{checksum}');
    INSERT INTO apexes_catalog_accounts VALUES ('{account}','testnet','synthetic-catalog');
    INSERT INTO apexes_catalog_configs VALUES ('{account}',1,'{payload}','{digest.hexdigest()}');
    """
    return bootstrap + migration, seed


class Cluster:
    def __init__(self, root, binaries, name):
        self.root = root
        self.binaries = binaries
        self.data = root / name
        self.socket = root / (name + "-sock")
        self.socket.mkdir(mode=0o700)

    def tool(self, name):
        return str(self.binaries / name)

    def __enter__(self):
        run(self.tool("initdb"), "-D", str(self.data), "--auth=trust",
            "--no-locale", "--encoding=UTF8", "--username=qualification")
        # Explicitly no TCP listener, no inherited database environment.
        with (self.data / "postgresql.conf").open("a") as f:
            f.write("\nlisten_addresses = ''\n")
            f.write(f"unix_socket_directories = '{self.socket}'\n")
            f.write("unix_socket_permissions = 0700\n")
        try:
            run(self.tool("pg_ctl"), "-D", str(self.data), "-l",
                str(self.root / (self.data.name + ".log")), "-w", "-t", "30", "start")
        except BaseException:
            self.stop()
            raise
        return self

    def stop(self):
        if (self.data / "postmaster.pid").exists():
            run(self.tool("pg_ctl"), "-D", str(self.data), "-w", "-t", "30",
                "-m", "immediate", "stop")

    def __exit__(self, *_):
        self.stop()

    def connection(self):
        return ("-h", str(self.socket), "-U", "qualification", "-d", "postgres")

    def sql(self, sql, expected=0):
        return run(self.tool("psql"), "-X", "-qAt", "-v", "ON_ERROR_STOP=1",
                   *self.connection(), input_text=sql, expected=expected)

    def snapshot(self):
        return {
            table: json.loads(self.sql(
                f"SELECT coalesce(json_agg(t ORDER BY {order}), '[]')::text FROM {table} t;"
            ), parse_float=Decimal)
            for table, order in TABLES.items()
        }


def qualify(binaries):
    if os.geteuid() == 0:
        raise RuntimeError("run as an unprivileged user, never root")
    catalog_schema, catalog_seed = catalog_fixture()
    schema = catalog_schema + execution.schema()
    with tempfile.TemporaryDirectory(prefix="apexes-pg-") as directory:
        root = Path(directory)
        archive = root / "synthetic.dump"
        with Cluster(root, binaries, "source") as source:
            source.sql(schema + SEED + catalog_seed + execution.SEED)
            ledger_checks = execution.qualify_migration_ledgers(source)
            execution.qualify_relationships(source)
            before = source.snapshot()
            actual_counts = {t: len(before[t]) for t in TABLES}
            if actual_counts != ROW_COUNTS:
                raise RuntimeError(f"unexpected source fixture counts: {actual_counts}")
            run(source.tool("pg_dump"), *source.connection(), "-Fc", "-f", str(archive))
        digest = hashlib.sha256(archive.read_bytes()).hexdigest()
        with Cluster(root, binaries, "restore") as restored:
            run(restored.tool("pg_restore"), *restored.connection(),
                "--exit-on-error", "--single-transaction", "--no-owner",
                "--no-privileges", str(archive))
            after = restored.snapshot()
            restored_ledger_checks = execution.qualify_migration_ledgers(restored)
            if restored_ledger_checks != ledger_checks:
                raise RuntimeError("restored migration ledger verification differs")
            if before != after:
                raise RuntimeError("restored execution or catalog rows differ from source")
            # Existing trade identity must not be inserted twice under a new fill ID.
            duplicate = SEED[SEED.index("INSERT INTO fills"):].replace(
                "00000000-0000-0000-0000-000000000002",
                "00000000-0000-0000-0000-000000000003",
            )
            restored.sql(
                "DO $$ BEGIN " + duplicate +
                " RAISE EXCEPTION 'duplicate unexpectedly accepted'; "
                "EXCEPTION WHEN unique_violation THEN NULL; END $$;"
            )
            orphan = duplicate.replace("synthetic-trade", "orphan").replace(
                "00000000-0000-0000-0000-000000000001",
                "00000000-0000-0000-0000-000000000004",
            )
            restored.sql(
                "DO $$ BEGIN " + orphan +
                " RAISE EXCEPTION 'orphan unexpectedly accepted'; "
                "EXCEPTION WHEN foreign_key_violation THEN NULL; END $$;"
            )
            restored.sql("""
                DO $$ BEGIN
                    INSERT INTO apexes_catalog_accounts VALUES
                    ('00000000-0000-0000-0000-000000000011','testnet','synthetic-catalog');
                    RAISE EXCEPTION 'duplicate identity unexpectedly accepted';
                EXCEPTION WHEN unique_violation THEN NULL; END $$;
                DO $$ BEGIN
                    INSERT INTO apexes_catalog_configs VALUES
                    ('00000000-0000-0000-0000-000000000011',1,'{}',repeat('a',64));
                    RAISE EXCEPTION 'orphan config unexpectedly accepted';
                EXCEPTION WHEN foreign_key_violation THEN NULL; END $$;
            """)
            execution_checks = execution.qualify_constraints(restored)
            execution_checks.update(execution.qualify_relationships(restored))
            if restored.snapshot() != before:
                raise RuntimeError("constraint refusal mutated restored rows")
        return {
            "kind": "synthetic_postgres_recovery",
            "postgres": run(str(binaries / "postgres"), "--version").strip(),
            "ddl_sha256": hashlib.sha256(schema.encode()).hexdigest(),
            "backup_sha256": digest,
            "rows": {t: len(after[t]) for t in TABLES},
            "exact_rows_restored": True,
            "duplicate_trade_refused": True,
            "orphan_fill_refused": True,
            "duplicate_catalog_identity_refused": True,
            "orphan_config_refused": True,
            **execution_checks,
            **ledger_checks,
            "deployment_recovery_qualified": False,
        }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pg-bindir", type=Path, required=True)
    args = parser.parse_args()
    try:
        print(json.dumps(qualify(args.pg_bindir.resolve()), indent=2, sort_keys=True))
    except (RuntimeError, OSError, subprocess.TimeoutExpired, ValueError):
        print("Isolated PostgreSQL recovery drill failed", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
