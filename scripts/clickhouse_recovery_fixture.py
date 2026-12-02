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
