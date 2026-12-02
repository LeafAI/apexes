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
