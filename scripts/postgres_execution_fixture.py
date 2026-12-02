"""Synthetic SQL execution-store fixtures for isolated recovery qualification.

Extract the actual, reviewed DDL literals from the runtime source. Never
execute arbitrary Rust or SQL discovered in an untrusted input.
"""
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
EMS_SCHEMA = ROOT / "crates/apexes-ems/src/postgres/schema.rs"
EMS_MIGRATION = ROOT / "crates/apexes-ems/src/postgres/mod.rs"
CAPITAL_SCHEMA = ROOT / "crates/apexes-oms/src/account_capital/persistence.rs"

TABLES = {
    "parent_orders": "id",
    "parent_order_children": "parent_order_id, child_order_id",
    "account_capital_state": "account_id",
    "account_capital_journal": "account_id, sequence",
}


def exact_match(source, pattern):
    matches = re.findall(pattern, source)
    if len(matches) != 1:
        raise RuntimeError("execution DDL extraction failed")
    return matches[0]


def constant(source, name):
    return exact_match(source, r'pub const ' + name + r': &str = "([^"]+)";')


def query(source, prefix):
    return exact_match(source, r'sqlx::query\(\s*"(' + re.escape(prefix) + r'[^"]*)"\s*,?\s*\)')


def schema():
    ems = EMS_SCHEMA.read_text()
    migration = EMS_MIGRATION.read_text()
    capital = CAPITAL_SCHEMA.read_text()
    statements = [
        constant(ems, "PARENT_ORDERS_TABLE_DDL"),
        query(migration, "ALTER TABLE parent_orders ADD COLUMN IF NOT EXISTS dispatch_pending "),
        query(migration, "ALTER TABLE parent_orders ADD COLUMN IF NOT EXISTS intent_scope "),
        query(migration, "CREATE UNIQUE INDEX IF NOT EXISTS idx_parent_scoped_intent "),
        constant(ems, "PARENT_ORDER_CHILDREN_TABLE_DDL"),
        query(migration, "ALTER TABLE parent_order_children ADD COLUMN IF NOT EXISTS dispatch_id "),
        query(migration, "CREATE UNIQUE INDEX IF NOT EXISTS idx_parent_children_dispatch "),
        query(capital, "CREATE TABLE IF NOT EXISTS account_capital_state ("),
        query(capital, "CREATE TABLE IF NOT EXISTS account_capital_journal ("),
    ]
    return ";\n".join(statements) + ";\n"

# SQL-only synthetic payloads, intentionally not claiming Rust codec
# compatibility or replay validation. Distinct pending and completed
# dispatch identities model a partially filled parent at backup time.
SEED = """
INSERT INTO parent_orders(id,symbol,venue,side,total_quantity,filled_quantity,
    algo_spec,routing,status,dispatch_pending,created_at,updated_at,
    intent_scope,intent_ordinal,pending_dispatch_id)
VALUES ('00000000-0000-0000-0000-000000000021','BTCUSDT','Binance','Buy',
    4.0000000001,1.0000000000,'{"kind":"Twap","duration_secs":60,"slices":4}',
    '{"kind":"Fixed"}','Scheduling',true,'2026-01-01Z','2026-01-01Z',
    '00000000-0000-0000-0000-000000000022',18446744073709551615,
    '00000000-0000-0000-0000-000000000023');
INSERT INTO parent_order_children(parent_order_id,child_order_id,sequence_number,
    created_at,dispatch_id)
VALUES ('00000000-0000-0000-0000-000000000021',
    '00000000-0000-0000-0000-000000000001',1,'2026-01-01Z',
    '00000000-0000-0000-0000-000000000024');
INSERT INTO account_capital_state(account_id,genesis,state,sequence)
VALUES ('synthetic-capital','{"fixture":"genesis","balance":"500.0000000001"}',
    '{"fixture":"head","balance":"399.9900000001"}',2);
INSERT INTO account_capital_journal(account_id,sequence,operation,command,outcome)
VALUES ('synthetic-capital',1,'00000000-0000-0000-0000-000000000025',
    '{"fixture":"reserve","quantity":"1.0000000000"}','{"fixture":"applied"}'),
    ('synthetic-capital',2,'00000000-0000-0000-0000-000000000026',
    '{"fixture":"fill","fee":"0.01"}','{"fixture":"applied"}');
"""

ROW_COUNTS = {**dict.fromkeys(TABLES, 1), "account_capital_journal": 2}
