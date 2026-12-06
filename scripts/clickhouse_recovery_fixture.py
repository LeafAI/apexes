"""SQL-only synthetic fixtures for native ClickHouse recovery qualification."""
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
STORAGE = ROOT / "crates/apexes-storage/src"
SOURCES = {
    "trades": ("schema.rs", "TRADES_TABLE_DDL"),
    "ticks": ("schema.rs", "TICKS_TABLE_DDL"),
    "depth_updates": ("schema.rs", "DEPTH_UPDATES_TABLE_DDL"),
    "bars": ("schema.rs", "BARS_TABLE_DDL"),
    "mark_prices": ("schema.rs", "MARK_PRICES_TABLE_DDL"),
    "raw_depth_batches": ("raw_depth_store.rs", "DDL"),
    "finalized_dex_batches": ("finalized_dex_store.rs", "DDL"),
}
ORDERS = {
    "trades": "venue,symbol,timestamp,price,quantity,side,trade_id",
    "ticks": "venue,symbol,timestamp",
    "depth_updates": "venue,symbol,timestamp",
    "bars": "venue,symbol,interval,open_time",
    "mark_prices": "venue,symbol,timestamp",
    "raw_depth_batches": "run_id,batch_index",
    "finalized_dex_batches": "source_id,batch_index",
}


def extract(source, constant, table):
    matches = re.findall(r'(?m)^(?:pub )?const ' + constant + r': &str = "([^"]+)";', source)
    if len(matches) != 1:
        raise RuntimeError("storage DDL extraction failed")
    ddl = matches[0].strip()
    if not ddl.startswith("CREATE TABLE IF NOT EXISTS " + table + "\n"):
        raise RuntimeError("unexpected storage table")
    return ddl


def schema():
    return {
        table: extract((STORAGE / filename).read_text(), constant, table)
        for table, (filename, constant) in SOURCES.items()
    }


# Intentionally SQL-only: opaque raw JSON bytes are not claimed to pass
# Rust application codecs or exchange provenance checks.
SEED = {
    "trades": """('BTCUSDT','Binance',123456789012345678.1234567890,0.0000000001,NULL,NULL,'2026-01-01 00:00:00.123'),
        ('BTCUSDT','Binance',1.0000000001,2.0000000000,'Buy','synthetic-trade','2026-01-02 00:00:00.456')""",
    "ticks": "('BTCUSDT','Binance',1.0000000001,2,1.0000000002,3,'2026-01-01 00:00:00.123')",
    "depth_updates": """('BTCUSDT','Binance',[(1.0000000001,2.0000000001)],[(1.0000000002,3.0000000001)],
        18446744073709551615,18446744073709551614,18446744073709551615,NULL,true,'2026-01-01 00:00:00.123'),
        ('BTCUSDT','Binance',[],[],NULL,NULL,NULL,NULL,false,'2026-01-02 00:00:00.456')""",
    "bars": "('BTCUSDT','Binance',1,3,0.5,2,4.0000000001,'1m','2026-01-01 00:00:00.000','2026-01-01 00:01:00.000')",
    "mark_prices": "('BTCUSDT','Binance',1.0000000001,'2026-01-01 00:00:00.123',0.0001,1767225600000,'synthetic-funding-source-v1','aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa','{\"rate\":\"0.0001\"}',1767225600001)",
    "raw_depth_batches": """('synthetic-depth',0,'{"fixture":"raw","quantity":"0.0000000001"}'),
        ('synthetic-depth',1,'{"fixture":"raw","quantity":"0.0000000002"}')""",
    "finalized_dex_batches": """('synthetic-dex',0,'{"fixture":"finalized","ordinal":"0"}'),
        ('synthetic-dex',1,'{"fixture":"finalized","ordinal":"1"}')""",
}
COUNTS = dict(zip(SOURCES, (2, 1, 2, 1, 1, 2, 2)))


def initialize(server):
    server.sql("CREATE DATABASE synthetic")
    for table, ddl in schema().items():
        server.sql(ddl, database="synthetic")
        server.sql(f"INSERT INTO {table} VALUES {SEED[table]}", database="synthetic")
