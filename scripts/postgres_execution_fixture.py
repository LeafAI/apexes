"""Synthetic SQL execution-store fixtures for isolated recovery qualification.

Extract the actual, reviewed DDL literals from the runtime source. Never
execute arbitrary Rust or SQL discovered in an untrusted input.
"""
import ast
import hashlib
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
EMS_SCHEMA = ROOT / "crates/apexes-ems/src/postgres/schema.rs"
OMS_MIGRATIONS = ROOT / "crates/apexes-oms/src/migrations.rs"
OMS_SCHEMA = ROOT / "crates/apexes-oms/src/schema.rs"

TABLES = {
    "oms_schema_migrations": "version",
    "spot_inventory_owner": "singleton",
    "spot_parent_allocations": "id",
    "strategy_checkpoint_head": "singleton",
    "strategy_checkpoint_startup_claim": "singleton",
    "strategy_checkpoint_boundary": "singleton",
    "strategy_checkpoint_batch": "singleton",
    "strategy_checkpoint_batch_members": "ordinal",
    "account_capital_state": "account_id",
    "account_capital_journal": "account_id, sequence",
    "ems_schema_migrations": "version",
    "parent_orders": "id",
    "parent_order_children": "parent_order_id, child_order_id",
}


def exact_match(source, pattern):
    matches = re.findall(pattern, source)
    if len(matches) != 1:
        raise RuntimeError("execution DDL extraction failed")
    return matches[0]


def constant(source, name):
    return exact_match(source, r'pub(?:\(crate\))? const ' + name + r': &str = "([^"]+)";')


def query(source, prefix):
    return exact_match(source, r'sqlx::query\(\s*"(' + re.escape(prefix) + r'[^"]*)"\s*,?\s*\)')


def migration_statements(source):
    match = re.search(
        r'pub\(crate\) const EMS_SCHEMA_MIGRATION_1_STATEMENTS: &\[&str\] = &\[(.*?)\];',
        source,
        re.S,
    )
    if match is None:
        raise RuntimeError("EMS migration statement extraction failed")
    tokens = re.findall(r'^\s*("(?:[^"\\]|\\.)*"|[A-Z][A-Z0-9_]*)\s*,?\s*$',
                        match.group(1), re.M)
    if not tokens:
        raise RuntimeError("EMS migration statement list is empty")
    return [ast.literal_eval(token) if token.startswith('"') else constant(source, token)
            for token in tokens]


def migration_checksum(statements):
    digest = hashlib.sha256()
    digest.update((1).to_bytes(4, "big", signed=True))
    digest.update(b"parent-orders-and-children")
    for statement in statements:
        encoded = statement.encode()
        digest.update(len(encoded).to_bytes(8, "big"))
        digest.update(encoded)
    return digest.hexdigest()


def oms_migration_statements(source, schema_source):
    match = re.search(
        r'const BASELINE_STATEMENTS: &\[&str\] = &\[(.*?)\];', source, re.S
    )
    if match is None:
        raise RuntimeError("OMS migration statement extraction failed")
    tokens = re.findall(r'^\s*("(?:[^"\\]|\\.)*"|[A-Z][A-Z0-9_]*)\s*,?\s*$',
                        match.group(1), re.M)
    if not tokens:
        raise RuntimeError("OMS migration statement list is empty")
    return [ast.literal_eval(token) if token.startswith('"') else constant(schema_source, token)
            for token in tokens]


def oms_migration_checksum(statements, name):
    digest = hashlib.sha256()
    digest.update((1).to_bytes(4, "big", signed=True))
    digest.update(name.encode())
    for statement in statements:
        encoded = statement.encode()
        digest.update(len(encoded).to_bytes(8, "big"))
        digest.update(encoded)
    return digest.hexdigest()


def schema():
    ems = EMS_SCHEMA.read_text()
    oms_migrations = OMS_MIGRATIONS.read_text()
    oms_schema = OMS_SCHEMA.read_text()
    statements = [
        constant(oms_migrations, "OMS_SCHEMA_MIGRATIONS_TABLE_DDL"),
        *oms_migration_statements(oms_migrations, oms_schema),
        constant(ems, "EMS_SCHEMA_MIGRATIONS_TABLE_DDL"),
        *migration_statements(ems),
    ]
    return ";\n".join(statements) + ";\n"

# SQL-only synthetic payloads, intentionally not claiming Rust codec
# compatibility or replay validation. Distinct pending and completed
# dispatch identities model a partially filled parent at backup time.
EMS_MIGRATION_CHECKSUM = migration_checksum(migration_statements(EMS_SCHEMA.read_text()))
_oms_source = OMS_MIGRATIONS.read_text()
_oms_statements = oms_migration_statements(_oms_source, OMS_SCHEMA.read_text())
OMS_MIGRATION_NAME = exact_match(
    _oms_source,
    r'const MIGRATIONS: &\[Migration\] = &\[\s*Migration \{\s*version: 1,\s*name: "([^"]+)"',
)
OMS_MIGRATION_CHECKSUM = oms_migration_checksum(_oms_statements, OMS_MIGRATION_NAME)
SEED = """
INSERT INTO oms_schema_migrations(version,name,checksum,applied_at)
VALUES (1,'""" + OMS_MIGRATION_NAME + """',decode('""" + OMS_MIGRATION_CHECKSUM + """','hex'),'2026-01-01Z');
INSERT INTO ems_schema_migrations(version,name,checksum,applied_at)
VALUES (1,'parent-orders-and-children',decode('""" + EMS_MIGRATION_CHECKSUM + """','hex'),'2026-01-01Z');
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

ROW_COUNTS = dict.fromkeys(TABLES, 0)
ROW_COUNTS.update({
    "oms_schema_migrations": 1,
    "account_capital_state": 1,
    "account_capital_journal": 2,
    "ems_schema_migrations": 1,
    "parent_orders": 1,
    "parent_order_children": 1,
})


def refusal(statement, condition):
    return (
        "DO $$ BEGIN " + statement + "; "
        "RAISE EXCEPTION 'unexpected acceptance'; "
        "EXCEPTION WHEN " + condition + " THEN NULL; END $$;"
    )


def qualify_constraints(cluster):
    """Each attempted invalid write must fail at the expected SQL constraint."""
    cases = {
        "duplicate_oms_migration_version_refused": (
            "INSERT INTO oms_schema_migrations(version,name,checksum) SELECT version,name,checksum FROM oms_schema_migrations WHERE version=1",
            "unique_violation",
        ),
        "invalid_oms_migration_version_refused": (
            "INSERT INTO oms_schema_migrations(version,name,checksum) VALUES(0,'invalid',decode(repeat('00',32),'hex'))",
            "check_violation",
        ),
        "invalid_oms_migration_checksum_refused": (
            "INSERT INTO oms_schema_migrations(version,name,checksum) VALUES(2,'invalid',decode('00','hex'))",
            "check_violation",
        ),
        "duplicate_scoped_intent_refused": (
            """INSERT INTO parent_orders(id,symbol,venue,side,total_quantity,
                filled_quantity,algo_spec,routing,status,created_at,updated_at,
                intent_scope,intent_ordinal)
                SELECT '00000000-0000-0000-0000-000000000031',symbol,venue,side,
                total_quantity,filled_quantity,algo_spec,routing,status,
                created_at,updated_at,intent_scope,intent_ordinal FROM parent_orders""",
            "unique_violation",
        ),
        "duplicate_dispatch_refused": (
            """INSERT INTO parent_order_children(parent_order_id,child_order_id,
                sequence_number,created_at,dispatch_id)
                SELECT parent_order_id,'00000000-0000-0000-0000-000000000032',
                2,created_at,dispatch_id FROM parent_order_children""",
            "unique_violation",
        ),
        "orphan_parent_child_refused": (
            """INSERT INTO parent_order_children(parent_order_id,child_order_id,
                sequence_number,created_at)
                VALUES ('00000000-0000-0000-0000-000000000033',
                '00000000-0000-0000-0000-000000000034',1,'2026-01-01Z')""",
            "foreign_key_violation",
        ),
        "duplicate_capital_operation_refused": (
            """INSERT INTO account_capital_journal
                SELECT account_id,3,operation,command,outcome
                FROM account_capital_journal WHERE sequence=1""",
            "unique_violation",
        ),
        "duplicate_capital_sequence_refused": (
            """INSERT INTO account_capital_journal
                SELECT account_id,sequence,'00000000-0000-0000-0000-000000000035',
                command,outcome FROM account_capital_journal WHERE sequence=1""",
            "unique_violation",
        ),
        "invalid_capital_sequence_refused": (
            """INSERT INTO account_capital_journal
                SELECT account_id,0,'00000000-0000-0000-0000-000000000036',
                command,outcome FROM account_capital_journal WHERE sequence=1""",
            "check_violation",
        ),
        "negative_capital_head_refused": (
            "UPDATE account_capital_state SET sequence=-1",
            "check_violation",
        ),
        "orphan_capital_journal_refused": (
            """INSERT INTO account_capital_journal
                SELECT 'absent-account',sequence,operation,command,outcome
                FROM account_capital_journal WHERE sequence=1""",
            "foreign_key_violation",
        ),
    }
    for statement, condition in cases.values():
        cluster.sql(refusal(statement, condition))
    return dict.fromkeys(cases, True)


def qualify_migration_ledgers(cluster):
    oms = cluster.sql(
        "SELECT version || ':' || name || ':' || encode(checksum,'hex') "
        "FROM oms_schema_migrations ORDER BY version"
    ).strip()
    expected_oms = f"1:{OMS_MIGRATION_NAME}:{OMS_MIGRATION_CHECKSUM}"
    if oms != expected_oms:
        raise RuntimeError("restored OMS migration ledger differs from the pinned runtime checksum")
    ems = cluster.sql(
        "SELECT version || ':' || name || ':' || encode(checksum,'hex') "
        "FROM ems_schema_migrations ORDER BY version"
    ).strip()
    expected_ems = f"1:parent-orders-and-children:{EMS_MIGRATION_CHECKSUM}"
    if ems != expected_ems:
        raise RuntimeError("restored EMS migration ledger differs from the pinned runtime checksum")
    return {"oms_migration_ledger_verified": True, "ems_migration_ledger_verified": True}


def qualify_relationships(cluster):
    """Check SQL-level links and contiguous journal head, not app replay."""
    joined = cluster.sql("""
        SELECT count(*) FROM parent_orders p
        JOIN parent_order_children c ON c.parent_order_id=p.id
        JOIN orders o ON o.id=c.child_order_id
        JOIN fills f ON f.order_id=o.id
        WHERE p.dispatch_pending AND p.pending_dispatch_id IS NOT NULL
          AND p.pending_dispatch_id<>c.dispatch_id
          AND p.intent_ordinal=18446744073709551615
          AND p.filled_quantity=f.quantity
          AND p.symbol=o.symbol AND p.venue=o.venue AND p.side=o.side;
    """).strip()
    if joined != "1":
        raise RuntimeError("synthetic EMS/OMS relationship differs")
    head = cluster.sql("""
        SELECT count(*) FROM account_capital_state s
        JOIN (
            SELECT account_id,count(*) AS entries,min(sequence) AS first,
                   max(sequence) AS last
            FROM account_capital_journal GROUP BY account_id
        ) j ON j.account_id=s.account_id
        WHERE s.sequence=2 AND j.first=1 AND j.last=s.sequence
          AND j.entries=s.sequence;
    """).strip()
    if head != "1":
        raise RuntimeError("synthetic capital journal head differs")
    return {"synthetic_ems_oms_relationship_verified": True,
            "synthetic_capital_journal_head_verified": True}
