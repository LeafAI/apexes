#!/usr/bin/env python3
"""Isolated synthetic OMS backup/restore drill; no exchange or existing DB access."""
import argparse
import hashlib
import json
import os
import re
import subprocess
import sys
import tempfile
from decimal import Decimal
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DDL_SOURCE = ROOT / "crates/apexes-oms/src/schema.rs"
TABLES = ("orders", "fills")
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
        timeout=timeout, env={"PATH": os.defpath, "LC_ALL": "C", "TZ": "UTC"},
        check=False,
    )
    if result.returncode != expected:
        raise RuntimeError(f"{Path(args[0]).name} unexpected exit {result.returncode}")
    return result.stdout


def extract_schema():
    source = DDL_SOURCE.read_text()
    names = (
        "ORDERS_TABLE_DDL", "ORDERS_ADD_LEVERAGE_COLUMNS_DDL",
        "ORDERS_EXCHANGE_ID_INDEX_DDL", "FILLS_TABLE_DDL",
        "FILLS_ORDER_ID_INDEX_DDL",
    )
    statements = []
    for name in names:
        matches = re.findall(r'pub const ' + name + r': &str = "([^"]+)";', source)
        if len(matches) != 1:
            raise RuntimeError("OMS DDL extraction failed")
        statements.append(matches[0])
    return ";\n".join(statements) + ";\n"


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
                f"SELECT coalesce(json_agg(t ORDER BY id), '[]')::text FROM {table} t;"
            ), parse_float=Decimal)
            for table in TABLES
        }


def qualify(binaries):
    if os.geteuid() == 0:
        raise RuntimeError("run as an unprivileged user, never root")
    schema = extract_schema()
    with tempfile.TemporaryDirectory(prefix="apexes-pg-") as directory:
        root = Path(directory)
        archive = root / "synthetic.dump"
        with Cluster(root, binaries, "source") as source:
            source.sql(schema + SEED)
            before = source.snapshot()
            if any(len(before[t]) != 1 for t in TABLES):
                raise RuntimeError("unexpected source fixture")
            run(source.tool("pg_dump"), *source.connection(), "-Fc", "-f", str(archive))
        digest = hashlib.sha256(archive.read_bytes()).hexdigest()
        with Cluster(root, binaries, "restore") as restored:
            run(restored.tool("pg_restore"), *restored.connection(),
                "--exit-on-error", "--single-transaction", "--no-owner",
                "--no-privileges", str(archive))
            after = restored.snapshot()
            if before != after:
                raise RuntimeError("restored orders or fills differ from source")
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
