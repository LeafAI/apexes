//! Immutable, checksum-pinned PostgreSQL schema migrations for OMS.
//!
//! Every DDL statement used by `OrderStore`, `FeeJournal`, strategy checkpoint
//! storage, parent capital and account-capital persistence is applied here.
//! Released migration statements are immutable: schema evolution adds a new
//! version instead of editing an earlier statement list.

use sha2::{Digest, Sha256};
use sqlx::{PgPool, Postgres, Transaction};

use crate::{
    OmsError,
    schema::{
        FILLS_ORDER_ID_INDEX_DDL, FILLS_TABLE_DDL, ORDERS_ADD_LEVERAGE_COLUMNS_DDL,
        ORDERS_EXCHANGE_ID_INDEX_DDL, ORDERS_TABLE_DDL,
    },
};

pub(crate) const OMS_SCHEMA_LOCK_KEY: i32 = 2026120501;
pub(crate) const OMS_SCHEMA_MIGRATIONS_TABLE_DDL: &str = "CREATE TABLE IF NOT EXISTS oms_schema_migrations (version INTEGER PRIMARY KEY CHECK (version > 0), name TEXT NOT NULL, checksum BYTEA NOT NULL CHECK (octet_length(checksum) = 32), applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW())";

struct Migration {
    version: i32,
    name: &'static str,
    statements: &'static [&'static str],
}

const BASELINE_STATEMENTS: &[&str] = &[
    ORDERS_TABLE_DDL,
    ORDERS_ADD_LEVERAGE_COLUMNS_DDL,
    "ALTER TABLE orders ADD COLUMN IF NOT EXISTS submission_state TEXT NOT NULL DEFAULT 'Uncertain'",
    // Legacy rows with an exchange ID or an explicit rejection have known
    // submission outcomes. All other legacy rows remain conservatively uncertain.
    "UPDATE orders SET submission_state = CASE WHEN exchange_order_id IS NOT NULL THEN 'Accepted' ELSE 'Rejected' END WHERE submission_state = 'Uncertain' AND (exchange_order_id IS NOT NULL OR status = 'Rejected')",
    "ALTER TABLE orders ADD COLUMN IF NOT EXISTS intent_scope UUID, ADD COLUMN IF NOT EXISTS intent_ordinal NUMERIC(20,0)",
    "CREATE UNIQUE INDEX IF NOT EXISTS idx_orders_scoped_intent ON orders(intent_scope, intent_ordinal) WHERE intent_scope IS NOT NULL AND intent_ordinal IS NOT NULL",
    "ALTER TABLE orders ADD COLUMN IF NOT EXISTS ems_parent_id UUID, ADD COLUMN IF NOT EXISTS ems_dispatch_id UUID",
    "CREATE UNIQUE INDEX IF NOT EXISTS idx_orders_ems_dispatch ON orders(ems_dispatch_id) WHERE ems_dispatch_id IS NOT NULL",
    "CREATE INDEX IF NOT EXISTS idx_orders_ems_parent ON orders(ems_parent_id) WHERE ems_parent_id IS NOT NULL",
    "CREATE SEQUENCE IF NOT EXISTS oms_terminal_delivery_seq",
    "ALTER TABLE orders ADD COLUMN IF NOT EXISTS terminal_delivery_seq BIGINT",
    "CREATE UNIQUE INDEX IF NOT EXISTS idx_orders_terminal_delivery_seq ON orders(terminal_delivery_seq) WHERE terminal_delivery_seq IS NOT NULL",
    ORDERS_EXCHANGE_ID_INDEX_DDL,
    FILLS_TABLE_DDL,
    FILLS_ORDER_ID_INDEX_DDL,
    "ALTER TABLE fills ADD COLUMN IF NOT EXISTS delivery_seq BIGSERIAL",
    "CREATE UNIQUE INDEX IF NOT EXISTS idx_fills_delivery_seq ON fills(delivery_seq)",
    "CREATE INDEX IF NOT EXISTS idx_fills_exchange_identity ON fills(venue, symbol, exchange_trade_id)",
    "ALTER TABLE fills ADD COLUMN IF NOT EXISTS fee_conversion_asset TEXT, ADD COLUMN IF NOT EXISTS fee_conversion_quote TEXT, ADD COLUMN IF NOT EXISTS fee_conversion_at TIMESTAMPTZ, ADD COLUMN IF NOT EXISTS fee_conversion_rate NUMERIC",
    "CREATE TABLE IF NOT EXISTS spot_inventory_owner (singleton BOOLEAN PRIMARY KEY CHECK (singleton), owner TEXT NOT NULL)",
    "CREATE TABLE IF NOT EXISTS strategy_checkpoint_head (singleton BOOLEAN PRIMARY KEY CHECK (singleton), owner TEXT NOT NULL, receipt TEXT NOT NULL CHECK (octet_length(receipt) BETWEEN 1 AND 8192), envelope BYTEA NOT NULL CHECK (octet_length(envelope) BETWEEN 1 AND 7340032))",
    "CREATE TABLE IF NOT EXISTS strategy_checkpoint_startup_claim (singleton BOOLEAN PRIMARY KEY CHECK (singleton), owner TEXT NOT NULL, receipt TEXT NOT NULL CHECK (octet_length(receipt) BETWEEN 1 AND 8192))",
    "CREATE TABLE IF NOT EXISTS strategy_checkpoint_boundary (singleton BOOLEAN PRIMARY KEY CHECK (singleton), owner TEXT NOT NULL, receipt TEXT NOT NULL CHECK (octet_length(receipt) BETWEEN 1 AND 16384))",
    "ALTER TABLE strategy_checkpoint_boundary ADD COLUMN IF NOT EXISTS capture BYTEA CHECK (octet_length(capture) BETWEEN 1 AND 71303168)",
    "CREATE TABLE IF NOT EXISTS strategy_checkpoint_batch (singleton BOOLEAN PRIMARY KEY CHECK(singleton), owner TEXT NOT NULL, predecessor TEXT NOT NULL CHECK(octet_length(predecessor) BETWEEN 1 AND 8192), batch_sha256 TEXT NOT NULL UNIQUE CHECK(batch_sha256 ~ '^[0-9a-f]{64}$'), member_count INTEGER NOT NULL CHECK(member_count BETWEEN 2 AND 17), attachment_bytes BIGINT NOT NULL CHECK(attachment_bytes BETWEEN 1 AND 33554432))",
    "CREATE TABLE IF NOT EXISTS strategy_checkpoint_batch_members (ordinal INTEGER PRIMARY KEY CHECK(ordinal BETWEEN 0 AND 16), batch_sha256 TEXT NOT NULL REFERENCES strategy_checkpoint_batch(batch_sha256), member TEXT NOT NULL CHECK(octet_length(member) BETWEEN 1 AND 16384), attachment BYTEA NOT NULL CHECK(octet_length(attachment) BETWEEN 1 AND 33554432))",
    "ALTER TABLE orders ADD COLUMN IF NOT EXISTS reserved_spend_asset TEXT, ADD COLUMN IF NOT EXISTS reserved_receipt_asset TEXT, ADD COLUMN IF NOT EXISTS reserved_amount NUMERIC, ADD COLUMN IF NOT EXISTS reserved_owned_quantity NUMERIC, ADD COLUMN IF NOT EXISTS reserved_reference_price NUMERIC, ADD COLUMN IF NOT EXISTS reserved_market_buy_cap NUMERIC, ADD COLUMN IF NOT EXISTS reserved_commission_rate NUMERIC, ADD COLUMN IF NOT EXISTS reserved_commission_at TIMESTAMPTZ, ADD COLUMN IF NOT EXISTS reserved_discount_asset TEXT, ADD COLUMN IF NOT EXISTS reserved_discount_amount NUMERIC, ADD COLUMN IF NOT EXISTS reserved_discount_price NUMERIC, ADD COLUMN IF NOT EXISTS reserved_discount_at TIMESTAMPTZ, ADD COLUMN IF NOT EXISTS reservation_breached BOOLEAN NOT NULL DEFAULT FALSE",
    "DO $$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_constraint c JOIN pg_class t ON t.oid=c.conrelid JOIN pg_namespace n ON n.oid=t.relnamespace WHERE n.nspname=current_schema() AND t.relname='orders' AND c.conname='orders_reserved_discount_fields_check') THEN ALTER TABLE orders ADD CONSTRAINT orders_reserved_discount_fields_check CHECK ((reserved_discount_amount IS NULL AND reserved_discount_price IS NULL AND reserved_discount_at IS NULL) OR (reserved_discount_amount >= 0 AND reserved_discount_price > 0 AND reserved_discount_at IS NOT NULL)); END IF; END $$",
    "CREATE TABLE IF NOT EXISTS spot_parent_allocations (id UUID PRIMARY KEY, symbol TEXT NOT NULL, side TEXT NOT NULL, total_quantity NUMERIC NOT NULL CHECK(total_quantity>0), allocated_quantity NUMERIC NOT NULL DEFAULT 0 CHECK(allocated_quantity>=0 AND allocated_quantity<=total_quantity), budget NUMERIC NOT NULL CHECK(budget>0), allocated_amount NUMERIC NOT NULL DEFAULT 0 CHECK(allocated_amount>=0 AND allocated_amount<=budget), spend_asset TEXT NOT NULL, receipt_asset TEXT NOT NULL, discount_asset TEXT, commission_rate NUMERIC NOT NULL, commission_at TIMESTAMPTZ NOT NULL, reference_price NUMERIC NOT NULL, discount_budget NUMERIC NOT NULL DEFAULT 0 CHECK(discount_budget>=0), allocated_discount_amount NUMERIC NOT NULL DEFAULT 0 CHECK(allocated_discount_amount>=0 AND allocated_discount_amount<=discount_budget), discount_price NUMERIC, discount_at TIMESTAMPTZ, release_requested BOOLEAN NOT NULL DEFAULT FALSE, created_at TIMESTAMPTZ NOT NULL DEFAULT NOW())",
    "ALTER TABLE spot_parent_allocations ADD COLUMN IF NOT EXISTS discount_budget NUMERIC NOT NULL DEFAULT 0, ADD COLUMN IF NOT EXISTS allocated_discount_amount NUMERIC NOT NULL DEFAULT 0, ADD COLUMN IF NOT EXISTS discount_price NUMERIC, ADD COLUMN IF NOT EXISTS discount_at TIMESTAMPTZ",
    "DO $$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_constraint c JOIN pg_class t ON t.oid=c.conrelid JOIN pg_namespace n ON n.oid=t.relnamespace WHERE n.nspname=current_schema() AND t.relname='spot_parent_allocations' AND c.conname='spot_parent_allocations_discount_budget_check') THEN ALTER TABLE spot_parent_allocations ADD CONSTRAINT spot_parent_allocations_discount_budget_check CHECK (discount_budget >= 0 AND allocated_discount_amount >= 0 AND allocated_discount_amount <= discount_budget); END IF; IF NOT EXISTS (SELECT 1 FROM pg_constraint c JOIN pg_class t ON t.oid=c.conrelid JOIN pg_namespace n ON n.oid=t.relnamespace WHERE n.nspname=current_schema() AND t.relname='spot_parent_allocations' AND c.conname='spot_parent_allocations_discount_evidence_check') THEN ALTER TABLE spot_parent_allocations ADD CONSTRAINT spot_parent_allocations_discount_evidence_check CHECK ((discount_price IS NULL AND discount_at IS NULL) OR (discount_price > 0 AND discount_at IS NOT NULL)); END IF; END $$",
    "ALTER TABLE orders ADD COLUMN IF NOT EXISTS parent_allocation_id UUID REFERENCES spot_parent_allocations(id), ADD COLUMN IF NOT EXISTS parent_budget_settled BOOLEAN NOT NULL DEFAULT FALSE, ADD COLUMN IF NOT EXISTS parent_consumed_quantity NUMERIC, ADD COLUMN IF NOT EXISTS parent_consumed_amount NUMERIC, ADD COLUMN IF NOT EXISTS parent_consumed_discount_amount NUMERIC",
    "DO $$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_constraint c JOIN pg_class t ON t.oid=c.conrelid JOIN pg_namespace n ON n.oid=t.relnamespace WHERE n.nspname=current_schema() AND t.relname='orders' AND c.conname='orders_parent_budget_settlement_check') THEN ALTER TABLE orders ADD CONSTRAINT orders_parent_budget_settlement_check CHECK ((NOT parent_budget_settled AND parent_consumed_quantity IS NULL AND parent_consumed_amount IS NULL AND parent_consumed_discount_amount IS NULL) OR (parent_budget_settled AND parent_consumed_quantity IS NOT NULL AND parent_consumed_amount IS NOT NULL AND parent_consumed_discount_amount IS NOT NULL AND parent_consumed_quantity >= 0 AND parent_consumed_amount >= 0 AND parent_consumed_discount_amount >= 0)); END IF; END $$",
    "CREATE INDEX IF NOT EXISTS idx_orders_parent_allocation ON orders(parent_allocation_id)",
    "CREATE TABLE IF NOT EXISTS account_capital_state (account_id TEXT PRIMARY KEY, genesis TEXT NOT NULL, state TEXT NOT NULL, sequence BIGINT NOT NULL DEFAULT 0 CHECK(sequence >= 0))",
    "CREATE TABLE IF NOT EXISTS account_capital_journal (account_id TEXT NOT NULL REFERENCES account_capital_state(account_id), sequence BIGINT NOT NULL CHECK(sequence > 0), operation UUID NOT NULL, command TEXT NOT NULL, outcome TEXT NOT NULL, PRIMARY KEY(account_id, sequence), UNIQUE(account_id, operation))",
];

const RISK_REFUSAL_STATEMENTS: &[&str] = &[
    "CREATE TABLE oms_pre_trade_risk_refusals (id UUID PRIMARY KEY, occurred_at TIMESTAMPTZ NOT NULL, symbol TEXT NOT NULL CHECK(octet_length(symbol) BETWEEN 1 AND 256), venue TEXT NOT NULL CHECK(octet_length(venue) BETWEEN 1 AND 64), asset_class TEXT NOT NULL CHECK(octet_length(asset_class) BETWEEN 1 AND 64), side TEXT NOT NULL CHECK(side IN ('Buy','Sell')), order_type TEXT NOT NULL CHECK(order_type IN ('Market','Limit','Stop','StopLimit')), quantity NUMERIC(38,10) NOT NULL CHECK(quantity > 0), price NUMERIC(38,10), stop_price NUMERIC(38,10), leverage NUMERIC(38,10), margin_mode TEXT, violations JSONB NOT NULL CHECK(jsonb_typeof(violations)='array' AND octet_length(violations::text) BETWEEN 2 AND 16384))",
    "CREATE INDEX idx_oms_pre_trade_risk_refusals_time ON oms_pre_trade_risk_refusals(occurred_at,id)",
];

const LIMIT_MAKER_REFUSAL_STATEMENTS: &[&str] = &[
    "ALTER TABLE oms_pre_trade_risk_refusals DROP CONSTRAINT IF EXISTS oms_pre_trade_risk_refusals_order_type_check",
    "ALTER TABLE oms_pre_trade_risk_refusals ADD CONSTRAINT oms_pre_trade_risk_refusals_order_type_check CHECK (order_type IN ('Market','Limit','LimitMaker','Stop','StopLimit'))",
];

const COHERENT_STARTUP_CLAIM_STATEMENTS: &[&str] = &[
    "CREATE TABLE strategy_coherent_startup_claim (singleton BOOLEAN PRIMARY KEY CHECK(singleton), owner TEXT NOT NULL, predecessor TEXT NOT NULL CHECK(octet_length(predecessor) BETWEEN 1 AND 8192), receipt TEXT NOT NULL CHECK(octet_length(receipt) BETWEEN 1 AND 32768), boundary_sha256 TEXT NOT NULL CHECK(boundary_sha256 ~ '^[0-9a-f]{64}$'))",
];

const REDUCE_ONLY_STATEMENTS: &[&str] = &[
    "ALTER TABLE orders ADD COLUMN reduce_only BOOLEAN NOT NULL DEFAULT FALSE",
    "ALTER TABLE orders ADD CONSTRAINT orders_reduce_only_scope_check CHECK (NOT reduce_only OR (asset_class = 'Perpetual' AND venue = 'Binance' AND order_type IN ('Market','Limit') AND quantity > 0 AND stop_price IS NULL AND ((order_type = 'Market' AND price IS NULL) OR (order_type = 'Limit' AND price > 0 AND price IS NOT NULL))))",
    "ALTER TABLE oms_pre_trade_risk_refusals ADD COLUMN reduce_only BOOLEAN NOT NULL DEFAULT FALSE",
];

const FUTURES_REALIZED_PNL_STATEMENTS: &[&str] = &[
    "ALTER TABLE fills ADD COLUMN futures_realized_pnl_usdt NUMERIC",
    "ALTER TABLE fills ADD CONSTRAINT fills_futures_realized_pnl_scope_check CHECK (futures_realized_pnl_usdt IS NULL OR (venue='Binance' AND fee_currency IS NOT DISTINCT FROM 'USDT'))",
];

// Nullable provenance deliberately does not infer causes for legacy rows.
const SUBMISSION_REFUSAL_STATEMENTS: &[&str] = &[
    "ALTER TABLE orders ADD COLUMN submission_refusal_kind TEXT, ADD COLUMN submission_refusal_sha256 TEXT, ADD COLUMN submission_refused_at TIMESTAMPTZ",
    "ALTER TABLE orders ADD CONSTRAINT orders_submission_refusal_evidence_check CHECK ((submission_refusal_kind IS NULL AND submission_refusal_sha256 IS NULL AND submission_refused_at IS NULL) OR (submission_refusal_kind IS NOT NULL AND submission_refused_at IS NOT NULL AND status='Rejected' AND submission_state='Rejected' AND exchange_order_id IS NULL AND filled_quantity=0 AND submission_refused_at >= created_at AND submission_refused_at <= updated_at AND ((submission_refusal_kind='local_health_gate' AND submission_refusal_sha256 IS NULL) OR (submission_refusal_kind='gateway_definite_rejection' AND submission_refusal_sha256 IS NOT NULL AND submission_refusal_sha256 ~ '^[0-9a-f]{64}$'))))",
];

const SUBMISSION_REFUSAL_REASON_STATEMENTS: &[&str] = &[
    "ALTER TABLE orders ADD COLUMN submission_refusal_reason TEXT",
    "ALTER TABLE orders ADD CONSTRAINT orders_submission_refusal_reason_check CHECK (submission_refusal_reason IS NULL OR (submission_refusal_kind = 'gateway_definite_rejection' AND octet_length(submission_refusal_reason) BETWEEN 1 AND 4096))",
];

const MIGRATIONS: &[Migration] = &[
    Migration {
        version: 1,
        name: "oms-orders-fills-capital-and-checkpoints",
        statements: BASELINE_STATEMENTS,
    },
    Migration {
        version: 2,
        name: "oms-pre-trade-risk-refusal-evidence",
        statements: RISK_REFUSAL_STATEMENTS,
    },
    Migration {
        version: 3,
        name: "oms-limit-maker-risk-refusal-order-type",
        statements: LIMIT_MAKER_REFUSAL_STATEMENTS,
    },
    Migration {
        version: 4,
        name: "oms-coherent-recovery-startup-claim",
        statements: COHERENT_STARTUP_CLAIM_STATEMENTS,
    },
    Migration {
        version: 5,
        name: "oms-reduce-only-order-contract",
        statements: REDUCE_ONLY_STATEMENTS,
    },
    Migration {
        version: 6,
        name: "oms-futures-realized-pnl-evidence",
        statements: FUTURES_REALIZED_PNL_STATEMENTS,
    },
    Migration {
        version: 7,
        name: "oms-submission-refusal-provenance",
        statements: SUBMISSION_REFUSAL_STATEMENTS,
    },
    Migration {
        version: 8,
        name: "oms-submission-refusal-reason",
        statements: SUBMISSION_REFUSAL_REASON_STATEMENTS,
    },
];

pub(crate) const REQUIRED_TABLES: &[&str] = &[
    "orders",
    "fills",
    "spot_inventory_owner",
    "spot_parent_allocations",
    "strategy_checkpoint_head",
    "strategy_checkpoint_startup_claim",
    "strategy_checkpoint_boundary",
    "strategy_checkpoint_batch",
    "strategy_checkpoint_batch_members",
    "account_capital_state",
    "account_capital_journal",
    "oms_pre_trade_risk_refusals",
    "strategy_coherent_startup_claim",
];

pub(crate) const REQUIRED_READ_ONLY_TABLES: &[&str] = &["oms_schema_migrations"];

const REQUIRED_INDEXES: &[&str] = &[
    "idx_orders_exchange_order_id",
    "idx_orders_scoped_intent",
    "idx_orders_ems_dispatch",
    "idx_orders_ems_parent",
    "idx_orders_terminal_delivery_seq",
    "idx_fills_order_id",
    "idx_fills_delivery_seq",
    "idx_fills_exchange_identity",
    "idx_orders_parent_allocation",
    "idx_oms_pre_trade_risk_refusals_time",
];

pub(crate) const REQUIRED_SEQUENCES: &[&str] =
    &["oms_terminal_delivery_seq", "fills_delivery_seq_seq"];

const REQUIRED_CONSTRAINTS: &[&str] = &[
    "fills_futures_realized_pnl_scope_check",
    "orders_reduce_only_scope_check",
    "orders_submission_refusal_evidence_check",
    "orders_reserved_discount_fields_check",
    "spot_parent_allocations_discount_budget_check",
    "spot_parent_allocations_discount_evidence_check",
    "orders_parent_budget_settlement_check",
    "fills_order_id_fkey",
    "orders_parent_allocation_id_fkey",
    "account_capital_journal_account_id_fkey",
    "oms_pre_trade_risk_refusals_symbol_check",
    "oms_pre_trade_risk_refusals_venue_check",
    "oms_pre_trade_risk_refusals_asset_class_check",
    "oms_pre_trade_risk_refusals_side_check",
    "oms_pre_trade_risk_refusals_order_type_check",
    "oms_pre_trade_risk_refusals_quantity_check",
    "oms_pre_trade_risk_refusals_violations_check",
    "strategy_checkpoint_batch_members_batch_sha256_fkey",
    "strategy_coherent_startup_claim_pkey",
    "strategy_coherent_startup_claim_singleton_check",
    "oms_schema_migrations_pkey",
    "oms_schema_migrations_version_check",
    "oms_schema_migrations_checksum_check",
];

const REQUIRED_COLUMN_TYPES: &[(&str, &str, &str)] = &[
    ("orders", "id", "uuid"),
    ("orders", "quantity", "numeric"),
    ("orders", "reduce_only", "bool"),
    ("orders", "submission_refusal_kind", "text"),
    ("orders", "submission_refusal_sha256", "text"),
    ("orders", "submission_refused_at", "timestamptz"),
    ("oms_pre_trade_risk_refusals", "reduce_only", "bool"),
    ("orders", "filled_quantity", "numeric"),
    ("orders", "submission_state", "text"),
    ("orders", "terminal_delivery_seq", "int8"),
    ("orders", "reservation_breached", "bool"),
    ("orders", "parent_allocation_id", "uuid"),
    ("fills", "futures_realized_pnl_usdt", "numeric"),
    ("fills", "id", "uuid"),
    ("fills", "order_id", "uuid"),
    ("fills", "delivery_seq", "int8"),
    ("fills", "fee_conversion_rate", "numeric"),
    ("oms_schema_migrations", "version", "int4"),
    ("oms_schema_migrations", "checksum", "bytea"),
    ("spot_parent_allocations", "id", "uuid"),
    ("spot_parent_allocations", "budget", "numeric"),
    ("strategy_checkpoint_head", "envelope", "bytea"),
    ("strategy_coherent_startup_claim", "singleton", "bool"),
    ("account_capital_state", "sequence", "int8"),
    ("account_capital_journal", "operation", "uuid"),
    ("account_capital_journal", "sequence", "int8"),
    ("oms_pre_trade_risk_refusals", "id", "uuid"),
    ("oms_pre_trade_risk_refusals", "occurred_at", "timestamptz"),
    ("oms_pre_trade_risk_refusals", "quantity", "numeric"),
    ("oms_pre_trade_risk_refusals", "violations", "jsonb"),
];

const REQUIRED_COLUMNS: &[(&str, &str)] = &[
    ("orders", "id"),
    ("orders", "exchange_order_id"),
    ("orders", "symbol"),
    ("orders", "venue"),
    ("orders", "asset_class"),
    ("orders", "side"),
    ("orders", "order_type"),
    ("orders", "quantity"),
    ("orders", "price"),
    ("orders", "stop_price"),
    ("orders", "leverage"),
    ("orders", "margin_mode"),
    ("orders", "reduce_only"),
    ("orders", "submission_refusal_kind"),
    ("orders", "submission_refusal_sha256"),
    ("orders", "submission_refused_at"),
    ("oms_pre_trade_risk_refusals", "reduce_only"),
    ("orders", "filled_quantity"),
    ("orders", "status"),
    ("orders", "created_at"),
    ("orders", "updated_at"),
    ("orders", "submission_state"),
    ("orders", "intent_scope"),
    ("orders", "intent_ordinal"),
    ("orders", "ems_parent_id"),
    ("orders", "ems_dispatch_id"),
    ("orders", "terminal_delivery_seq"),
    ("orders", "reserved_spend_asset"),
    ("orders", "reserved_receipt_asset"),
    ("orders", "reserved_amount"),
    ("orders", "reserved_owned_quantity"),
    ("orders", "reserved_reference_price"),
    ("orders", "reserved_market_buy_cap"),
    ("orders", "reserved_commission_rate"),
    ("orders", "reserved_commission_at"),
    ("orders", "reserved_discount_asset"),
    ("orders", "reserved_discount_amount"),
    ("orders", "reserved_discount_price"),
    ("orders", "reserved_discount_at"),
    ("orders", "reservation_breached"),
    ("orders", "parent_allocation_id"),
    ("orders", "parent_budget_settled"),
    ("orders", "parent_consumed_quantity"),
    ("orders", "parent_consumed_amount"),
    ("orders", "parent_consumed_discount_amount"),
    ("fills", "futures_realized_pnl_usdt"),
    ("fills", "id"),
    ("fills", "order_id"),
    ("fills", "exchange_trade_id"),
    ("fills", "symbol"),
    ("fills", "venue"),
    ("fills", "side"),
    ("fills", "price"),
    ("fills", "quantity"),
    ("fills", "fee"),
    ("fills", "fee_currency"),
    ("fills", "filled_at"),
    ("fills", "delivery_seq"),
    ("fills", "fee_conversion_asset"),
    ("fills", "fee_conversion_quote"),
    ("fills", "fee_conversion_at"),
    ("fills", "fee_conversion_rate"),
    ("oms_schema_migrations", "version"),
    ("oms_schema_migrations", "name"),
    ("oms_schema_migrations", "checksum"),
    ("oms_schema_migrations", "applied_at"),
    ("spot_inventory_owner", "singleton"),
    ("spot_inventory_owner", "owner"),
    ("spot_parent_allocations", "id"),
    ("spot_parent_allocations", "symbol"),
    ("spot_parent_allocations", "side"),
    ("spot_parent_allocations", "total_quantity"),
    ("spot_parent_allocations", "allocated_quantity"),
    ("spot_parent_allocations", "budget"),
    ("spot_parent_allocations", "allocated_amount"),
    ("spot_parent_allocations", "spend_asset"),
    ("spot_parent_allocations", "receipt_asset"),
    ("spot_parent_allocations", "discount_asset"),
    ("spot_parent_allocations", "commission_rate"),
    ("spot_parent_allocations", "commission_at"),
    ("spot_parent_allocations", "reference_price"),
    ("spot_parent_allocations", "discount_budget"),
    ("spot_parent_allocations", "allocated_discount_amount"),
    ("spot_parent_allocations", "discount_price"),
    ("spot_parent_allocations", "discount_at"),
    ("spot_parent_allocations", "release_requested"),
    ("spot_parent_allocations", "created_at"),
    ("strategy_checkpoint_head", "singleton"),
    ("strategy_checkpoint_head", "owner"),
    ("strategy_checkpoint_head", "receipt"),
    ("strategy_checkpoint_head", "envelope"),
    ("strategy_checkpoint_startup_claim", "singleton"),
    ("strategy_checkpoint_startup_claim", "owner"),
    ("strategy_checkpoint_startup_claim", "receipt"),
    ("strategy_checkpoint_boundary", "singleton"),
    ("strategy_checkpoint_boundary", "owner"),
    ("strategy_checkpoint_boundary", "receipt"),
    ("strategy_checkpoint_boundary", "capture"),
    ("strategy_checkpoint_batch", "singleton"),
    ("strategy_checkpoint_batch", "owner"),
    ("strategy_checkpoint_batch", "predecessor"),
    ("strategy_checkpoint_batch", "batch_sha256"),
    ("strategy_checkpoint_batch", "member_count"),
    ("strategy_checkpoint_batch", "attachment_bytes"),
    ("strategy_checkpoint_batch_members", "ordinal"),
    ("strategy_checkpoint_batch_members", "batch_sha256"),
    ("strategy_checkpoint_batch_members", "member"),
    ("strategy_checkpoint_batch_members", "attachment"),
    ("strategy_coherent_startup_claim", "singleton"),
    ("strategy_coherent_startup_claim", "owner"),
    ("strategy_coherent_startup_claim", "predecessor"),
    ("strategy_coherent_startup_claim", "receipt"),
    ("strategy_coherent_startup_claim", "boundary_sha256"),
    ("account_capital_state", "account_id"),
    ("account_capital_state", "genesis"),
    ("account_capital_state", "state"),
    ("account_capital_state", "sequence"),
    ("account_capital_journal", "account_id"),
    ("account_capital_journal", "sequence"),
    ("account_capital_journal", "operation"),
    ("account_capital_journal", "command"),
    ("account_capital_journal", "outcome"),
    ("oms_pre_trade_risk_refusals", "id"),
    ("oms_pre_trade_risk_refusals", "occurred_at"),
    ("oms_pre_trade_risk_refusals", "symbol"),
    ("oms_pre_trade_risk_refusals", "venue"),
    ("oms_pre_trade_risk_refusals", "asset_class"),
    ("oms_pre_trade_risk_refusals", "side"),
    ("oms_pre_trade_risk_refusals", "order_type"),
    ("oms_pre_trade_risk_refusals", "quantity"),
    ("oms_pre_trade_risk_refusals", "price"),
    ("oms_pre_trade_risk_refusals", "stop_price"),
    ("oms_pre_trade_risk_refusals", "leverage"),
    ("oms_pre_trade_risk_refusals", "margin_mode"),
    ("oms_pre_trade_risk_refusals", "violations"),
];

fn migration_checksum(migration: &Migration) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(migration.version.to_be_bytes());
    digest.update(migration.name.as_bytes());
    for statement in migration.statements {
        digest.update((statement.len() as u64).to_be_bytes());
        digest.update(statement.as_bytes());
    }
    digest.finalize().into()
}

/// Parse the opt-in runtime-role setting without treating malformed values
/// as permission to fall back to a migration-capable connection.
pub fn parse_runtime_role_setting(value: Option<&str>) -> Result<bool, &'static str> {
    match value {
        None | Some("0") => Ok(false),
        Some("1") => Ok(true),
        Some(_) => Err("APEXES_POSTGRES_RUNTIME_ROLE_REQUIRED must be exactly 0 or 1"),
    }
}

/// Read the runtime-role setting for the current process. Non-Unicode values
/// are refused rather than silently selecting the migration-capable path.
pub fn postgres_runtime_role_required() -> Result<bool, &'static str> {
    match std::env::var("APEXES_POSTGRES_RUNTIME_ROLE_REQUIRED") {
        Ok(value) => parse_runtime_role_setting(Some(&value)),
        Err(std::env::VarError::NotPresent) => parse_runtime_role_setting(None),
        Err(std::env::VarError::NotUnicode(_)) => {
            Err("APEXES_POSTGRES_RUNTIME_ROLE_REQUIRED must be valid UTF-8")
        }
    }
}

fn invalid(reason: &'static str) -> OmsError {
    OmsError::InvalidRow {
        reason: reason.into(),
    }
}

async fn verify_schema(transaction: &mut Transaction<'_, Postgres>) -> Result<(), OmsError> {
    let tables: Vec<String> = REQUIRED_TABLES
        .iter()
        .map(|name| (*name).to_owned())
        .collect();
    let table_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM information_schema.tables
         WHERE table_schema=current_schema() AND table_name=ANY($1)",
    )
    .bind(tables)
    .fetch_one(&mut **transaction)
    .await?;
    let table_ok = table_count == REQUIRED_TABLES.len() as i64;

    let expected_tables: Vec<String> = REQUIRED_COLUMNS
        .iter()
        .map(|(table, _)| (*table).to_owned())
        .collect();
    let expected_columns: Vec<String> = REQUIRED_COLUMNS
        .iter()
        .map(|(_, column)| (*column).to_owned())
        .collect();
    let column_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM unnest($1::text[], $2::text[]) AS expected(table_name,column_name)
         JOIN information_schema.columns c ON c.table_schema=current_schema()
           AND c.table_name=expected.table_name AND c.column_name=expected.column_name",
    )
    .bind(expected_tables)
    .bind(expected_columns)
    .fetch_one(&mut **transaction)
    .await?;
    let columns_ok = column_count == REQUIRED_COLUMNS.len() as i64;

    let type_tables: Vec<String> = REQUIRED_COLUMN_TYPES
        .iter()
        .map(|(table, _, _)| (*table).to_owned())
        .collect();
    let type_columns: Vec<String> = REQUIRED_COLUMN_TYPES
        .iter()
        .map(|(_, column, _)| (*column).to_owned())
        .collect();
    let type_names: Vec<String> = REQUIRED_COLUMN_TYPES
        .iter()
        .map(|(_, _, type_name)| (*type_name).to_owned())
        .collect();
    let typed_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM unnest($1::text[], $2::text[], $3::text[]) AS expected(table_name,column_name,udt_name)
         JOIN information_schema.columns c ON c.table_schema=current_schema()
           AND c.table_name=expected.table_name AND c.column_name=expected.column_name
           AND c.udt_name=expected.udt_name",
    )
    .bind(type_tables)
    .bind(type_columns)
    .bind(type_names)
    .fetch_one(&mut **transaction)
    .await?;
    let types_ok = typed_count == REQUIRED_COLUMN_TYPES.len() as i64;

    let indexes: Vec<String> = REQUIRED_INDEXES
        .iter()
        .map(|name| (*name).to_owned())
        .collect();
    let index_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM pg_indexes WHERE schemaname=current_schema() AND indexname=ANY($1)",
    )
    .bind(indexes)
    .fetch_one(&mut **transaction)
    .await?;
    let indexes_ok = index_count == REQUIRED_INDEXES.len() as i64;

    let sequences: Vec<String> = REQUIRED_SEQUENCES
        .iter()
        .map(|name| (*name).to_owned())
        .collect();
    let sequence_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
         WHERE n.nspname=current_schema() AND c.relkind='S' AND c.relname=ANY($1)",
    )
    .bind(sequences)
    .fetch_one(&mut **transaction)
    .await?;
    let sequences_ok = sequence_count == REQUIRED_SEQUENCES.len() as i64;

    let constraints: Vec<String> = REQUIRED_CONSTRAINTS
        .iter()
        .map(|name| (*name).to_owned())
        .collect();
    let constraint_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM pg_constraint c JOIN pg_namespace n ON n.oid=c.connamespace
         WHERE n.nspname=current_schema() AND c.conname=ANY($1)",
    )
    .bind(constraints)
    .fetch_one(&mut **transaction)
    .await?;
    let constraints_ok = constraint_count == REQUIRED_CONSTRAINTS.len() as i64;

    if !(table_ok && columns_ok && types_ok && indexes_ok && sequences_ok && constraints_ok) {
        let schema: String = sqlx::query_scalar("SELECT current_schema()")
            .fetch_one(&mut **transaction)
            .await?;
        return Err(OmsError::QueryFailed {
            reason: format!(
                "OMS schema {schema} does not match its applied migration ledger: tables={table_count}/{}, columns={column_count}/{}, types={typed_count}/{}, indexes={index_count}/{}, sequences={sequence_count}/{}, constraints={constraint_count}/{}",
                REQUIRED_TABLES.len(),
                REQUIRED_COLUMNS.len(),
                REQUIRED_COLUMN_TYPES.len(),
                REQUIRED_INDEXES.len(),
                REQUIRED_SEQUENCES.len(),
                REQUIRED_CONSTRAINTS.len(),
            ),
        });
    }
    Ok(())
}

/// Verify the immutable OMS schema without attempting DDL or migration.
pub(crate) async fn verify_existing_schema(pool: &PgPool) -> Result<(), OmsError> {
    let mut transaction = pool.begin().await?;
    verify_existing_schema_on(&mut transaction).await?;
    transaction.rollback().await?;
    Ok(())
}

pub(crate) async fn verify_existing_schema_on(
    transaction: &mut Transaction<'_, Postgres>,
) -> Result<(), OmsError> {
    let rows: Vec<(i32, String, Vec<u8>)> =
        sqlx::query_as("SELECT version,name,checksum FROM oms_schema_migrations ORDER BY version")
            .fetch_all(&mut **transaction)
            .await?;
    if rows.len() != MIGRATIONS.len()
        || rows.iter().zip(MIGRATIONS).any(|(row, migration)| {
            row.0 != migration.version
                || row.1 != migration.name
                || row.2.as_slice() != migration_checksum(migration)
        })
    {
        return Err(invalid("OMS runtime schema migration ledger refused"));
    }
    verify_schema(transaction).await?;
    Ok(())
}

/// Verify that the connected role is a DML-only OMS runtime principal.
/// Schema ownership, elevated role attributes, owner-role membership,
/// database/schema creation, and table DDL privileges are all refused.
pub(crate) async fn verify_runtime_role(pool: &PgPool) -> Result<(), OmsError> {
    verify_runtime_role_for_objects(pool, &[], &[], &[]).await
}

/// Apply the same role policy to additional tables/sequences owned by a
/// sibling storage crate in the same PostgreSQL schema.
pub async fn verify_runtime_role_for_objects(
    pool: &PgPool,
    additional_tables: &[&str],
    additional_sequences: &[&str],
    additional_read_only_tables: &[&str],
) -> Result<(), OmsError> {
    let tables: Vec<&str> = REQUIRED_TABLES
        .iter()
        .copied()
        .chain(additional_tables.iter().copied())
        .collect();
    let read_only_tables: Vec<&str> = REQUIRED_READ_ONLY_TABLES
        .iter()
        .copied()
        .chain(additional_read_only_tables.iter().copied())
        .collect();
    let sequences: Vec<&str> = REQUIRED_SEQUENCES
        .iter()
        .copied()
        .chain(additional_sequences.iter().copied())
        .collect();
    let role_ok: bool = sqlx::query_scalar(
        "SELECT r.rolcanlogin AND session_user=current_user
            AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_auth_members m WHERE m.member=r.oid)
            AND NOT r.rolsuper AND NOT r.rolcreatedb AND NOT r.rolcreaterole
            AND NOT r.rolreplication AND NOT r.rolbypassrls
            AND NOT pg_catalog.has_database_privilege(current_user, current_database(), 'CREATE')
            AND pg_catalog.has_schema_privilege(current_user, current_schema(), 'USAGE')
            AND NOT pg_catalog.has_schema_privilege(current_user, current_schema(), 'CREATE')
            AND d.datdba <> r.oid
            AND NOT pg_catalog.pg_has_role(current_user, d.datdba, 'MEMBER')
            AND n.nspowner <> r.oid
            AND NOT pg_catalog.pg_has_role(current_user, n.nspowner, 'MEMBER')
            AND NOT EXISTS (
                SELECT 1 FROM pg_catalog.pg_roles elevated
                WHERE (elevated.rolname IN (
                    'pg_read_all_data','pg_write_all_data','pg_monitor',
                    'pg_signal_backend','pg_execute_server_program',
                    'pg_read_server_files','pg_write_server_files'
                ) OR elevated.rolsuper OR elevated.rolcreatedb OR elevated.rolcreaterole
                    OR elevated.rolreplication OR elevated.rolbypassrls)
                  AND pg_catalog.pg_has_role(current_user, elevated.oid, 'MEMBER')
            )
            AND NOT EXISTS (
                SELECT 1 FROM (
                    SELECT c.relowner AS owner_oid
                    FROM pg_catalog.pg_class c
                    JOIN pg_catalog.pg_namespace ns ON ns.oid=c.relnamespace
                    WHERE ns.nspname=current_schema()
                    UNION
                    SELECT p.proowner
                    FROM pg_catalog.pg_proc p
                    JOIN pg_catalog.pg_namespace ns ON ns.oid=p.pronamespace
                    WHERE ns.nspname=current_schema()
                    UNION
                    SELECT t.typowner
                    FROM pg_catalog.pg_type t
                    JOIN pg_catalog.pg_namespace ns ON ns.oid=t.typnamespace
                    WHERE ns.nspname=current_schema()
                ) owners
                WHERE owners.owner_oid = r.oid
                   OR pg_catalog.pg_has_role(current_user, owners.owner_oid, 'MEMBER')
            )
        FROM pg_catalog.pg_roles r
        JOIN pg_catalog.pg_database d ON d.datname=current_database()
        JOIN pg_catalog.pg_namespace n ON n.nspname=current_schema()
        WHERE r.rolname=current_user",
    )
    .fetch_one(pool)
    .await?;
    if !role_ok {
        return Err(invalid(
            "PostgreSQL role is not a least-privilege runtime principal",
        ));
    }

    let privileges_ok: bool = sqlx::query_scalar(
        "SELECT COALESCE(bool_and(
            pg_catalog.has_table_privilege(current_user, format('%I.%I', current_schema(), table_name), 'SELECT')
            AND pg_catalog.has_table_privilege(current_user, format('%I.%I', current_schema(), table_name), 'INSERT')
            AND pg_catalog.has_table_privilege(current_user, format('%I.%I', current_schema(), table_name), 'UPDATE')
            AND pg_catalog.has_table_privilege(current_user, format('%I.%I', current_schema(), table_name), 'DELETE')
            AND NOT pg_catalog.has_table_privilege(current_user, format('%I.%I', current_schema(), table_name), 'TRUNCATE')
            AND NOT pg_catalog.has_table_privilege(current_user, format('%I.%I', current_schema(), table_name), 'REFERENCES')
            AND NOT pg_catalog.has_table_privilege(current_user, format('%I.%I', current_schema(), table_name), 'TRIGGER')
            AND CASE WHEN current_setting('server_version_num')::integer >= 170000
                THEN NOT pg_catalog.has_table_privilege(current_user, format('%I.%I', current_schema(), table_name), 'MAINTAIN')
                ELSE TRUE END
        ), FALSE)
        FROM unnest($1::text[]) AS required(table_name)
        WHERE pg_catalog.to_regclass(format('%I.%I', current_schema(), table_name)) IS NOT NULL",
    )
    .bind(&tables)
    .fetch_one(pool)
    .await?;
    let read_only_privileges_ok: bool = sqlx::query_scalar(
        "SELECT COALESCE(bool_and(
            pg_catalog.has_table_privilege(current_user, format('%I.%I', current_schema(), table_name), 'SELECT')
            AND NOT pg_catalog.has_table_privilege(current_user, format('%I.%I', current_schema(), table_name), 'INSERT')
            AND NOT pg_catalog.has_table_privilege(current_user, format('%I.%I', current_schema(), table_name), 'UPDATE')
            AND NOT pg_catalog.has_table_privilege(current_user, format('%I.%I', current_schema(), table_name), 'DELETE')
            AND NOT pg_catalog.has_table_privilege(current_user, format('%I.%I', current_schema(), table_name), 'TRUNCATE')
            AND NOT pg_catalog.has_table_privilege(current_user, format('%I.%I', current_schema(), table_name), 'REFERENCES')
            AND NOT pg_catalog.has_table_privilege(current_user, format('%I.%I', current_schema(), table_name), 'TRIGGER')
            AND CASE WHEN current_setting('server_version_num')::integer >= 170000
                THEN NOT pg_catalog.has_table_privilege(current_user, format('%I.%I', current_schema(), table_name), 'MAINTAIN')
                ELSE TRUE END
        ), FALSE)
        FROM unnest($1::text[]) AS required(table_name)
        WHERE pg_catalog.to_regclass(format('%I.%I', current_schema(), table_name)) IS NOT NULL",
    )
    .bind(&read_only_tables)
    .fetch_one(pool)
    .await?;
    let sequence_privileges_ok: bool = sqlx::query_scalar(
        "SELECT COALESCE(bool_and(
            pg_catalog.has_sequence_privilege(current_user, format('%I.%I', current_schema(), sequence_name), 'USAGE')
            AND pg_catalog.has_sequence_privilege(current_user, format('%I.%I', current_schema(), sequence_name), 'SELECT')
            AND NOT pg_catalog.has_sequence_privilege(current_user, format('%I.%I', current_schema(), sequence_name), 'UPDATE')
        ), FALSE)
        FROM unnest($1::text[]) AS required(sequence_name)
        WHERE pg_catalog.to_regclass(format('%I.%I', current_schema(), sequence_name)) IS NOT NULL",
    )
    .bind(&sequences)
    .fetch_one(pool)
    .await?;
    if !privileges_ok || !read_only_privileges_ok || !sequence_privileges_ok {
        return Err(invalid(
            "PostgreSQL runtime grants are incomplete or excessive",
        ));
    }
    Ok(())
}

/// Apply every missing immutable migration under one schema-scoped advisory
/// transaction lock. Existing unversioned databases receive the additive,
/// idempotent baseline; versioned databases must match the pinned checksums.
pub(crate) async fn apply_schema_migrations(pool: &PgPool) -> Result<(), OmsError> {
    let mut transaction = pool.begin().await?;
    apply_schema_migrations_on(&mut transaction).await?;
    transaction.commit().await?;
    Ok(())
}

/// Apply the same immutable migrations inside the caller's transaction.
/// Used for atomic creation of a new product-owned schema.
pub(crate) async fn apply_schema_migrations_on(
    transaction: &mut Transaction<'_, Postgres>,
) -> Result<(), OmsError> {
    sqlx::query("SELECT pg_advisory_xact_lock(hashtext(current_schema()), $1)")
        .bind(OMS_SCHEMA_LOCK_KEY)
        .execute(&mut **transaction)
        .await?;
    sqlx::query(OMS_SCHEMA_MIGRATIONS_TABLE_DDL)
        .execute(&mut **transaction)
        .await?;
    let applied: Vec<(i32, String, Vec<u8>)> =
        sqlx::query_as("SELECT version,name,checksum FROM oms_schema_migrations ORDER BY version")
            .fetch_all(&mut **transaction)
            .await?;
    if applied.len() > MIGRATIONS.len()
        || applied
            .iter()
            .enumerate()
            .any(|(index, (version, _, _))| *version != MIGRATIONS[index].version)
    {
        return Err(invalid(
            "unknown or non-contiguous OMS schema migration version",
        ));
    }
    for (index, (version, name, checksum)) in applied.iter().enumerate() {
        let migration = &MIGRATIONS[index];
        if *version != migration.version
            || name != migration.name
            || checksum.as_slice() != migration_checksum(migration)
        {
            return Err(invalid(
                "OMS schema migration checksum mismatch; refusing startup",
            ));
        }
    }
    for migration in MIGRATIONS.iter().skip(applied.len()) {
        for statement in migration.statements {
            sqlx::query(*statement).execute(&mut **transaction).await?;
        }
        sqlx::query("INSERT INTO oms_schema_migrations(version,name,checksum) VALUES($1,$2,$3)")
            .bind(migration.version)
            .bind(migration.name)
            .bind(migration_checksum(migration).as_slice())
            .execute(&mut **transaction)
            .await?;
    }
    verify_schema(transaction).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::postgres::PgPoolOptions;
    use uuid::Uuid;

    async fn isolated_pools() -> (PgPool, PgPool, String) {
        let url = std::env::var("APEXES_POST_TRADE_TEST_POSTGRES_URL")
            .unwrap_or_else(|_| "postgres://apexes:apexes@localhost:5432/apexes".into());
        let admin = PgPool::connect(&url).await.unwrap();
        let schema = format!("oms_migration_{}", Uuid::new_v4().simple());
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
            .execute(&admin)
            .await
            .unwrap();
        let separator = if url.contains('?') { '&' } else { '?' };
        let scoped = format!("{url}{separator}options=-csearch_path%3D{schema}");
        let pool = PgPoolOptions::new()
            .max_connections(3)
            .connect(&scoped)
            .await
            .unwrap();
        (admin, pool, schema)
    }

    async fn drop_schema(admin: &PgPool, pool: PgPool, schema: &str) {
        pool.close().await;
        sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
            .execute(admin)
            .await
            .unwrap();
        admin.close().await;
    }

    #[test]
    fn runtime_role_setting_is_strict_and_fails_closed() {
        assert!(!parse_runtime_role_setting(None).unwrap());
        assert!(!parse_runtime_role_setting(Some("0")).unwrap());
        assert!(parse_runtime_role_setting(Some("1")).unwrap());
        for invalid in ["true", "yes", "", " 1", "2"] {
            assert!(parse_runtime_role_setting(Some(invalid)).is_err());
        }
    }

    #[test]
    fn baseline_migration_checksum_is_a_pinned_contract() {
        let checksum = migration_checksum(&MIGRATIONS[0]);
        let hex: String = checksum.iter().map(|byte| format!("{byte:02x}")).collect();
        assert_eq!(
            hex,
            "027989f329b812a575e6ae59b3561d2a6beeec5e18ce10fb1b04383635f2755b"
        );
    }

    #[test]
    fn coherent_startup_claim_migration_is_an_additive_pinned_contract() {
        let migration = &MIGRATIONS[3];
        assert_eq!(migration.version, 4);
        assert_eq!(migration.name, "oms-coherent-recovery-startup-claim");
        assert_eq!(migration.statements.len(), 1);
        assert!(migration.statements[0].contains("strategy_coherent_startup_claim"));
        assert!(migration.statements[0].contains("octet_length(predecessor) BETWEEN 1 AND 8192"));
        assert!(migration.statements[0].contains("octet_length(receipt) BETWEEN 1 AND 32768"));
        assert!(migration.statements[0].contains("boundary_sha256 ~ '^[0-9a-f]{64}$'"));
        let hex: String = migration_checksum(migration)
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        assert_eq!(
            hex,
            "2605bb3c0f03d676c59d3e57ce196527382ca97d4a1cce59f63e6d496680129e"
        );
        assert!(REQUIRED_TABLES.contains(&"strategy_coherent_startup_claim"));
        assert!(REQUIRED_COLUMNS.contains(&("strategy_coherent_startup_claim", "boundary_sha256")));
        assert!(REQUIRED_CONSTRAINTS.contains(&"strategy_coherent_startup_claim_pkey"));
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL"]
    async fn baseline_migration_is_idempotent_and_concurrent_startup_is_serialized() {
        let (admin, pool, schema) = isolated_pools().await;
        let second = (*pool.connect_options()).clone();
        let second_pool = PgPoolOptions::new()
            .max_connections(2)
            .connect_with(second)
            .await
            .unwrap();
        let (first, second) = tokio::join!(
            apply_schema_migrations(&pool),
            apply_schema_migrations(&second_pool)
        );
        first.unwrap();
        second.unwrap();
        apply_schema_migrations(&pool).await.unwrap();
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM oms_schema_migrations")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(count, 8);
        let order_type_check: String = sqlx::query_scalar(
            "SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conname='oms_pre_trade_risk_refusals_order_type_check'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert!(order_type_check.contains("LimitMaker"));
        verify_schema_in_pool(&pool).await.unwrap();
        second_pool.close().await;

        // The same constraint names already exist in the first schema. A
        // second schema must still install its own constraints rather than
        // mistaking the global pg_constraint catalog for schema-local state.
        let other_schema = format!("oms_migration_{}", Uuid::new_v4().simple());
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {other_schema}")))
            .execute(&admin)
            .await
            .unwrap();
        let url = std::env::var("APEXES_POST_TRADE_TEST_POSTGRES_URL")
            .unwrap_or_else(|_| "postgres://apexes:apexes@localhost:5432/apexes".into());
        let separator = if url.contains('?') { '&' } else { '?' };
        let other_url = format!("{url}{separator}options=-csearch_path%3D{other_schema}");
        let other_pool = PgPoolOptions::new()
            .max_connections(2)
            .connect(&other_url)
            .await
            .unwrap();
        apply_schema_migrations(&other_pool).await.unwrap();
        verify_schema_in_pool(&other_pool).await.unwrap();
        other_pool.close().await;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "DROP SCHEMA {other_schema} CASCADE"
        )))
        .execute(&admin)
        .await
        .unwrap();
        drop_schema(&admin, pool, &schema).await;
    }

    async fn verify_schema_in_pool(pool: &PgPool) -> Result<(), OmsError> {
        let mut transaction = pool.begin().await?;
        verify_schema(&mut transaction).await?;
        transaction.rollback().await?;
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL"]
    async fn runtime_role_refuses_migration_owner_and_superuser_connections() {
        let (admin, pool, schema) = isolated_pools().await;
        apply_schema_migrations(&pool).await.unwrap();
        verify_existing_schema(&pool).await.unwrap();
        sqlx::query("UPDATE oms_schema_migrations SET checksum=decode(repeat('00',32),'hex') WHERE version=1")
            .execute(&pool).await.unwrap();
        assert!(verify_existing_schema(&pool).await.is_err());
        sqlx::query("UPDATE oms_schema_migrations SET checksum=$1 WHERE version=1")
            .bind(migration_checksum(&MIGRATIONS[0]).as_slice())
            .execute(&pool)
            .await
            .unwrap();
        verify_existing_schema(&pool).await.unwrap();
        assert!(verify_runtime_role(&pool).await.is_err());
        drop_schema(&admin, pool, &schema).await;
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL"]
    async fn legacy_unversioned_orders_and_fills_are_baselined_without_guessing_submission() {
        let (admin, pool, schema) = isolated_pools().await;
        sqlx::query(
            "CREATE TABLE orders (
                id UUID PRIMARY KEY, exchange_order_id TEXT, symbol TEXT NOT NULL,
                venue TEXT NOT NULL, asset_class TEXT NOT NULL, side TEXT NOT NULL,
                order_type TEXT NOT NULL, quantity NUMERIC(38,10) NOT NULL,
                price NUMERIC(38,10), stop_price NUMERIC(38,10),
                filled_quantity NUMERIC(38,10) NOT NULL, status TEXT NOT NULL,
                created_at TIMESTAMPTZ NOT NULL, updated_at TIMESTAMPTZ NOT NULL
            )",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "CREATE TABLE fills (
                id UUID PRIMARY KEY, order_id UUID NOT NULL REFERENCES orders(id),
                exchange_trade_id TEXT NOT NULL, symbol TEXT NOT NULL, venue TEXT NOT NULL,
                side TEXT NOT NULL, price NUMERIC(38,10) NOT NULL,
                quantity NUMERIC(38,10) NOT NULL, fee NUMERIC(38,10) NOT NULL,
                fee_currency TEXT, filled_at TIMESTAMPTZ NOT NULL,
                UNIQUE(order_id, exchange_trade_id)
            )",
        )
        .execute(&pool)
        .await
        .unwrap();
        let accepted = Uuid::new_v4();
        let rejected = Uuid::new_v4();
        let unknown = Uuid::new_v4();
        let now = chrono::Utc::now();
        for (id, exchange_id, status) in [
            (accepted, Some("legacy-exchange-id"), "New"),
            (rejected, None, "Rejected"),
            (unknown, None, "New"),
        ] {
            sqlx::query(
                "INSERT INTO orders(id,exchange_order_id,symbol,venue,asset_class,side,order_type,quantity,filled_quantity,status,created_at,updated_at)
                 VALUES($1,$2,'BTCUSDT','Binance','Spot','Buy','Limit',1,0,$3,$4,$4)",
            )
            .bind(id)
            .bind(exchange_id)
            .bind(status)
            .bind(now)
            .execute(&pool)
            .await
            .unwrap();
        }

        apply_schema_migrations(&pool).await.unwrap();
        let states: Vec<(Uuid, String)> =
            sqlx::query_as("SELECT id,submission_state FROM orders ORDER BY id")
                .fetch_all(&pool)
                .await
                .unwrap();
        let state = |id| {
            states
                .iter()
                .find(|(candidate, _)| *candidate == id)
                .unwrap()
                .1
                .as_str()
        };
        assert_eq!(state(accepted), "Accepted");
        assert_eq!(state(rejected), "Rejected");
        assert_eq!(state(unknown), "Uncertain");
        verify_schema_in_pool(&pool).await.unwrap();
        drop_schema(&admin, pool, &schema).await;
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL"]
    async fn version_six_upgrade_preserves_unknown_legacy_rejection() {
        let (admin, pool, schema) = isolated_pools().await;
        sqlx::query(OMS_SCHEMA_MIGRATIONS_TABLE_DDL)
            .execute(&pool)
            .await
            .unwrap();
        for migration in &MIGRATIONS[..6] {
            for statement in migration.statements {
                sqlx::query(*statement).execute(&pool).await.unwrap();
            }
            sqlx::query(
                "INSERT INTO oms_schema_migrations(version,name,checksum) VALUES($1,$2,$3)",
            )
            .bind(migration.version)
            .bind(migration.name)
            .bind(migration_checksum(migration).as_slice())
            .execute(&pool)
            .await
            .unwrap();
        }
        let id = Uuid::new_v4();
        sqlx::query("INSERT INTO orders(id,symbol,venue,asset_class,side,order_type,quantity,filled_quantity,status,created_at,updated_at,submission_state) VALUES($1,'BTCUSDT','Binance','Spot','Buy','Market',1,0,'Rejected',NOW(),NOW(),'Rejected')")
            .bind(id).execute(&pool).await.unwrap();
        assert!(verify_existing_schema(&pool).await.is_err());
        apply_schema_migrations(&pool).await.unwrap();
        verify_existing_schema(&pool).await.unwrap();
        let row: (Option<String>, Option<String>, Option<chrono::DateTime<chrono::Utc>>) =
            sqlx::query_as("SELECT submission_refusal_kind,submission_refusal_sha256,submission_refused_at FROM orders WHERE id=$1")
                .bind(id).fetch_one(&pool).await.unwrap();
        assert_eq!(row, (None, None, None));
        for kind in ["local_health_gate", "gateway_definite_rejection", "unknown"] {
            assert!(
                sqlx::query("UPDATE orders SET submission_refusal_kind=$2 WHERE id=$1")
                    .bind(id)
                    .bind(kind)
                    .execute(&pool)
                    .await
                    .is_err()
            );
        }
        assert!(sqlx::query("UPDATE orders SET submission_refusal_kind='gateway_definite_rejection',submission_refused_at=updated_at,submission_refusal_sha256='invalid' WHERE id=$1")
            .bind(id).execute(&pool).await.is_err());
        drop_schema(&admin, pool, &schema).await;
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL"]
    async fn version_one_schema_upgrades_with_bounded_risk_refusal_evidence() {
        let (admin, pool, schema) = isolated_pools().await;
        sqlx::query(OMS_SCHEMA_MIGRATIONS_TABLE_DDL)
            .execute(&pool)
            .await
            .unwrap();
        for statement in BASELINE_STATEMENTS {
            sqlx::query(*statement).execute(&pool).await.unwrap();
        }
        sqlx::query("INSERT INTO oms_schema_migrations(version,name,checksum) VALUES(1,$1,$2)")
            .bind(MIGRATIONS[0].name)
            .bind(migration_checksum(&MIGRATIONS[0]).as_slice())
            .execute(&pool)
            .await
            .unwrap();
        apply_schema_migrations(&pool).await.unwrap();
        let versions: Vec<i32> =
            sqlx::query_scalar("SELECT version FROM oms_schema_migrations ORDER BY version")
                .fetch_all(&pool)
                .await
                .unwrap();
        assert_eq!(versions, vec![1, 2, 3, 4, 5, 6, 7, 8]);
        verify_schema_in_pool(&pool).await.unwrap();
        drop_schema(&admin, pool, &schema).await;
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL"]
    async fn checksum_tampering_and_external_schema_drift_refuse_startup() {
        let (admin, pool, schema) = isolated_pools().await;
        apply_schema_migrations(&pool).await.unwrap();
        sqlx::query("UPDATE oms_schema_migrations SET checksum=$1 WHERE version=1")
            .bind(vec![0_u8; 32])
            .execute(&pool)
            .await
            .unwrap();
        assert!(apply_schema_migrations(&pool).await.is_err());
        sqlx::query("UPDATE oms_schema_migrations SET checksum=$1 WHERE version=1")
            .bind(migration_checksum(&MIGRATIONS[0]).as_slice())
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("DROP INDEX idx_fills_exchange_identity")
            .execute(&pool)
            .await
            .unwrap();
        assert!(apply_schema_migrations(&pool).await.is_err());
        sqlx::query(
            "CREATE INDEX idx_fills_exchange_identity ON fills(venue,symbol,exchange_trade_id)",
        )
        .execute(&pool)
        .await
        .unwrap();
        // Quantity and filled_quantity are protected by admission constraints.
        // Drift a required delivery sequence type without removing a constraint.
        sqlx::query(
            "ALTER TABLE orders ALTER COLUMN terminal_delivery_seq TYPE NUMERIC USING terminal_delivery_seq::numeric",
        )
        .execute(&pool)
        .await
        .unwrap();
        assert!(apply_schema_migrations(&pool).await.is_err());
        drop_schema(&admin, pool, &schema).await;
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL"]
    async fn unknown_future_migration_versions_refuse_startup() {
        let (admin, pool, schema) = isolated_pools().await;
        sqlx::query(OMS_SCHEMA_MIGRATIONS_TABLE_DDL)
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO oms_schema_migrations(version,name,checksum) VALUES(8,'future',decode(repeat('00',32),'hex'))",
        )
        .execute(&pool)
        .await
        .unwrap();
        assert!(apply_schema_migrations(&pool).await.is_err());
        drop_schema(&admin, pool, &schema).await;
    }
}
