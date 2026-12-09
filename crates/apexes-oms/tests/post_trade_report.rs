use std::collections::{BTreeMap, BTreeSet};

use apexes_core::{
    AssetClass, Fill, FillId, MarginMode, Order, OrderId, OrderStatus, OrderType, Side, Venue,
};
use apexes_oms::OrderStore;
use apexes_oms::account_capital::{
    AccountCapitalStore, Amounts, CapitalCommand, CapitalOutcome, ExecutionDebit,
    MAX_REPORT_OPERATIONS,
};
use apexes_risk::portfolio::{AssetExposureLimit, PortfolioLimits};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use sqlx::PgPool;
use uuid::Uuid;

const POSTGRES_URL: &str = "postgres://apexes:apexes@localhost:5432/apexes";

async fn fixture_pool() -> PgPool {
    match std::env::var("APEXES_POST_TRADE_TEST_POSTGRES_URL") {
        Ok(url) => {
            let pool = PgPool::connect(&url).await.unwrap();
            let private: bool = sqlx::query_scalar("SELECT pg_catalog.inet_server_addr() IS NULL AND pg_catalog.current_setting('listen_addresses') = '' AND current_user = 'qualification' AND pg_catalog.current_database() = 'postgres'").fetch_one(&pool).await.unwrap();
            assert!(
                private,
                "post-trade test override requires disposable socket-only qualification cluster"
            );
            pool
        }
        Err(std::env::VarError::NotPresent) => PgPool::connect(POSTGRES_URL).await.unwrap(),
        Err(error) => panic!("invalid test database selection: {error}"),
    }
}

fn limits() -> PortfolioLimits {
    PortfolioLimits {
        assets: BTreeMap::from([
            (
                "USDT".into(),
                AssetExposureLimit {
                    max_quantity: dec!(100),
                    weight: Decimal::ZERO,
                },
            ),
            (
                "BTC".into(),
                AssetExposureLimit {
                    max_quantity: dec!(3),
                    weight: dec!(10),
                },
            ),
            (
                "BNB".into(),
                AssetExposureLimit {
                    max_quantity: dec!(2),
                    weight: dec!(1),
                },
            ),
        ]),
        max_weighted_exposure: dec!(32),
    }
}

fn reserve(order: Uuid, receive: Decimal) -> CapitalCommand {
    CapitalCommand::ReserveExposed {
        order,
        strategy: "alpha".into(),
        spend_asset: "USDT".into(),
        receive_asset: "BTC".into(),
        budget: Amounts::from([("USDT".into(), dec!(50)), ("BNB".into(), dec!(1))]),
        max_received: receive,
    }
}

async fn apply(
    store: &AccountCapitalStore,
    account: &str,
    command: &CapitalCommand,
    outcome: CapitalOutcome,
) {
    assert_eq!(
        store.apply(account, Uuid::new_v4(), command).await.unwrap(),
        outcome
    );
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn report_reconciles_native_flows_exposure_refusals_and_freeze() {
    let pool = fixture_pool().await;
    let store = AccountCapitalStore::new(pool.clone()).await.unwrap();
    let account = Uuid::new_v4().to_string();
    let opening = Amounts::from([("USDT".into(), dec!(100)), ("BNB".into(), dec!(2))]);
    store
        .initialize_with_limits(&account, opening.clone(), limits())
        .await
        .unwrap();
    let empty = store.post_trade_report(&account).await.unwrap();
    assert_eq!(empty.sequence, 0);
    assert_eq!(empty.opening, empty.closing);
    let order = Uuid::new_v4();
    apply(
        &store,
        &account,
        &reserve(order, dec!(3)),
        CapitalOutcome::Applied,
    )
    .await;
    apply(
        &store,
        &account,
        &reserve(Uuid::new_v4(), dec!(1)),
        CapitalOutcome::Refused,
    )
    .await;
    let execution = ExecutionDebit {
        fill_id: "venue/trade/1".into(),
        spent: dec!(20),
        received: dec!(2),
        fees: Amounts::from([
            ("USDT".into(), dec!(1)),
            ("BTC".into(), dec!(0.1)),
            ("BNB".into(), dec!(0.2)),
        ]),
    };
    let fill = CapitalCommand::Fill {
        order,
        strategy: "alpha".into(),
        execution: execution.clone(),
    };
    let operation = Uuid::new_v4();
    for _ in 0..2 {
        assert_eq!(
            store.apply(&account, operation, &fill).await.unwrap(),
            CapitalOutcome::Applied
        );
    }
    let (prior_evidence, prior_selection) =
        store.export_post_trade_evidence(&account).await.unwrap();
    assert_eq!(prior_selection.sequence, 3);
    apply(&store, &account, &fill, CapitalOutcome::Applied).await;
    let ids = BTreeSet::from([execution.fill_id.clone()]);
    apply(
        &store,
        &account,
        &CapitalCommand::Terminal {
            order,
            strategy: "alpha".into(),
            expected_fills: ids.clone(),
        },
        CapitalOutcome::Applied,
    )
    .await;
    let closing = Amounts::from([
        ("USDT".into(), dec!(79)),
        ("BTC".into(), dec!(1.9)),
        ("BNB".into(), dec!(1.8)),
    ]);
    apply(
        &store,
        &account,
        &CapitalCommand::Reconcile {
            balances: closing.clone(),
            working_orders: BTreeSet::new(),
            fill_ids: ids,
        },
        CapitalOutcome::Applied,
    )
    .await;
    let conflicting = CapitalCommand::Fill {
        order,
        strategy: "alpha".into(),
        execution: ExecutionDebit {
            received: dec!(1),
            ..execution
        },
    };
    apply(&store, &account, &conflicting, CapitalOutcome::Frozen).await;
    apply(&store, &account, &fill, CapitalOutcome::Frozen).await;
    let report = store.post_trade_report(&account).await.unwrap();
    assert_eq!(report.sequence, 8);
    assert_eq!(report.opening, opening);
    assert_eq!(report.closing, closing);
    assert_eq!(report.gross_spent["USDT"], dec!(20));
    assert_eq!(report.gross_received["BTC"], dec!(2));
    assert_eq!(report.fees["USDT"], dec!(1));
    assert_eq!(report.fees["BTC"], dec!(0.1));
    assert_eq!(report.fees["BNB"], dec!(0.2));
    assert_eq!(report.unique_fills, 1);
    assert_eq!(report.repeated_fills, 1);
    assert_eq!(
        (report.applied, report.refused, report.frozen_operations),
        (5, 1, 2)
    );
    assert_eq!(report.last_applied_reconciliation, Some(6));
    assert_eq!(report.working_orders, 0);
    assert!(report.frozen);
    assert_eq!(report.exceptions.len(), 3);
    assert!(report.exceptions[1].newly_frozen);
    assert!(!report.exceptions[2].newly_frozen);
    let exposure = report.exposure.as_ref().unwrap();
    assert_eq!(exposure.peak_native["BTC"], dec!(3));
    assert_eq!(exposure.peak_weighted, dec!(32));
    assert_eq!(exposure.closing.weighted_exposure, dec!(20.8));
    assert_eq!(report.journal_sha256.len(), 64);
    assert_ne!(report.journal_sha256, empty.journal_sha256);
    let reopened = AccountCapitalStore::new(pool.clone()).await.unwrap();
    assert_eq!(reopened.post_trade_report(&account).await.unwrap(), report);
    assert_eq!(
        reopened.verify(&account).await.unwrap().balances(),
        &closing
    );
    let (evidence, selected) = reopened.export_post_trade_evidence(&account).await.unwrap();
    assert_eq!(evidence.verify(&selected).unwrap(), report);
    let inventory = evidence.verify_execution_inventory(&selected).unwrap();
    assert_eq!(inventory.total.unique_fills, 1);
    assert_eq!(inventory.total.repeated_fills, 1);
    assert_eq!(inventory.total.fees, report.fees);
    assert_eq!(inventory.total.gross_spent, report.gross_spent);
    assert_eq!(inventory.total.gross_received, report.gross_received);
    assert_eq!(inventory.executions[0].first_sequence, 3);
    assert_eq!(inventory.executions[0].repeat_count, 1);
    assert_eq!(inventory.executions[0].strategy, "alpha");
    assert_eq!(inventory.occurrences[1].sequence, 4);
    assert!(inventory.occurrences[1].repeated);
    assert_eq!(inventory.non_applied_operations, 3);
    assert!(inventory.frozen);
    let interval = evidence
        .verify_interval(&selected, &prior_evidence, &prior_selection)
        .unwrap();
    assert_eq!(interval.operation_count, 5);
    assert_eq!(interval.unique_fills, 0);
    assert_eq!(interval.repeated_fills, 1);
    assert_eq!(interval.applied, 3);
    assert_eq!(interval.frozen_operations, 2);
    assert!(interval.gross_spent.is_empty());
    assert!(interval.fees.is_empty());
    assert_eq!(interval.opening, interval.closing);
    assert_eq!(interval.last_applied_reconciliation_in_interval, Some(6));
    assert_eq!(interval.exceptions.len(), 2);
    let wire = evidence.encode(&selected).unwrap();
    let decoded =
        apexes_oms::account_capital::CapitalJournalEvidence::decode(wire.as_slice(), &selected)
            .unwrap();
    assert_eq!(decoded.verify(&selected).unwrap(), report);
    let root = std::env::temp_dir().join(format!("apexes-audit-{}", Uuid::new_v4()));
    std::fs::create_dir(&root).unwrap();
    let selection_file = root.join("selected.json");
    let evidence_file = root.join("evidence.json");
    std::fs::write(&selection_file, serde_json::to_vec(&selected).unwrap()).unwrap();
    std::fs::write(&evidence_file, wire).unwrap();
    let output =
        std::process::Command::new(env!("CARGO_BIN_EXE_verify-capital-execution-inventory"))
            .args([&selection_file, &evidence_file])
            .env_clear()
            .output()
            .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        serde_json::from_slice::<apexes_oms::account_capital::CapitalExecutionInventory>(
            &output.stdout
        )
        .unwrap(),
        inventory
    );
    let output =
        std::process::Command::new(env!("CARGO_BIN_EXE_verify-capital-execution-inventory"))
            .args([&evidence_file, &selection_file])
            .output()
            .unwrap();
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());

    let prior_file = root.join("prior-selection.json");
    let prior_bundle = root.join("prior-evidence.json");
    std::fs::write(&prior_file, serde_json::to_vec(&prior_selection).unwrap()).unwrap();
    std::fs::write(
        &prior_bundle,
        prior_evidence.encode(&prior_selection).unwrap(),
    )
    .unwrap();
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_verify-capital-journal-interval"))
        .args([&prior_file, &prior_bundle, &selection_file, &evidence_file])
        .env_remove("APEXES_POST_TRADE_TEST_POSTGRES_URL")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "interval CLI refused: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        serde_json::from_slice::<apexes_oms::account_capital::CapitalJournalIntervalReport>(
            &output.stdout
        )
        .unwrap(),
        interval
    );
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_verify-capital-journal-interval"))
        .args([&selection_file, &evidence_file, &prior_file, &prior_bundle])
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());

    let run = || {
        std::process::Command::new(env!("CARGO_BIN_EXE_verify-post-trade-evidence"))
            .arg(&selection_file)
            .arg(&evidence_file)
            .output()
            .unwrap()
    };
    let output = run();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        serde_json::from_slice::<apexes_oms::account_capital::PostTradeReport>(&output.stdout)
            .unwrap(),
        report
    );
    #[cfg(unix)]
    qualify_replay_bound_export(&root, &selected, &output.stdout);
    std::fs::write(&selection_file, vec![b' '; 4097]).unwrap();
    let refused = run();
    assert!(!refused.status.success());
    assert!(refused.stdout.is_empty());
    std::fs::remove_dir_all(root).unwrap();
    let json = serde_json::to_string(&report).unwrap();
    assert_eq!(
        serde_json::from_str::<apexes_oms::account_capital::PostTradeReport>(&json).unwrap(),
        report
    );
    // Corrupting the retained outcome must fail closed, even though the
    // separately persisted closing state was not changed.
    sqlx::query("UPDATE account_capital_journal SET outcome=$2 WHERE account_id=$1 AND sequence=2")
        .bind(&account)
        .bind(serde_json::to_string(&CapitalOutcome::Applied).unwrap())
        .execute(&pool)
        .await
        .unwrap();
    assert!(reopened.post_trade_report(&account).await.is_err());
    assert!(reopened.export_post_trade_evidence(&account).await.is_err());
    assert_eq!(decoded.verify(&selected).unwrap(), report);
}

// Qualify the actual Rust verifier and Python exporter against the same
// disposable PostgreSQL fixture, not a second handwritten report.
#[cfg(unix)]
fn qualify_replay_bound_export(
    root: &std::path::Path,
    selected: &apexes_oms::account_capital::JournalSelection,
    source: &[u8],
) {
    use sha2::{Digest, Sha256};
    use std::os::unix::fs::PermissionsExt;
    let sha = |bytes: &[u8]| format!("{:x}", Sha256::digest(bytes));
    // Cargo can hard-link its build output; the offline wrapper requires
    // a singly linked executable selected by its exact digest.
    let binary = root.join("verifier");
    std::fs::copy(env!("CARGO_BIN_EXE_verify-post-trade-evidence"), &binary).unwrap();
    std::fs::set_permissions(&binary, std::fs::Permissions::from_mode(0o700)).unwrap();
    let policy = serde_json::json!({
        "schema_version": 1,
        "account": selected.account,
        "sequence": selected.sequence,
        "journal_sha256": selected.journal_sha256,
        "source_sha256": sha(source),
        "policy_id": "synthetic-review",
        "jurisdiction": "fixture-region",
        "review_reference": "synthetic-post-trade",
        "reviewer": "fixture-reviewer",
        "prepared_by": "fixture-operator",
        "purpose": "internal_review",
        "scope": "genesis_to_head",
    });
    let policy_file = root.join("policy.json");
    std::fs::write(&policy_file, serde_json::to_vec(&policy).unwrap()).unwrap();
    let script = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../scripts/replay_post_trade_export.py");
    let bundle = root.join("bundle");
    let inputs = [
        ("binary", binary),
        ("selection", root.join("selected.json")),
        ("evidence", root.join("evidence.json")),
        ("policy", policy_file),
    ];
    let hashes: Vec<_> = inputs
        .iter()
        .map(|(_, path)| sha(&std::fs::read(path).unwrap()))
        .collect();
    let run = |action: &str| {
        let mut command = std::process::Command::new("python3");
        command
            .arg("-B")
            .arg(&script)
            .arg(action)
            .arg("--destination")
            .arg(&bundle);
        for ((name, path), hash) in inputs.iter().zip(&hashes) {
            command
                .arg(format!("--{name}"))
                .arg(path)
                .arg(format!("--{name}-sha256"))
                .arg(hash);
        }
        command.output().unwrap()
    };
    let first = run("export");
    assert!(
        first.status.success(),
        "{}",
        String::from_utf8_lossy(&first.stderr)
    );
    let receipt: serde_json::Value = serde_json::from_slice(&first.stdout).unwrap();
    assert_eq!(receipt["offline_journal_reexecuted"], true);
    assert_eq!(receipt["regulatory_approval"], false);
    assert_eq!(receipt["journal_sha256"], selected.journal_sha256);
    assert_eq!(receipt["report_sha256"], sha(source));
    assert_eq!(std::fs::read(bundle.join("source.json")).unwrap(), source);
    let verified = run("verify");
    assert!(
        verified.status.success(),
        "{}",
        String::from_utf8_lossy(&verified.stderr)
    );
    assert_eq!(verified.stdout, first.stdout);
    std::fs::write(bundle.join("balances.csv"), b"substituted").unwrap();
    let refused = run("verify");
    assert!(!refused.status.success());
    assert!(refused.stdout.is_empty());
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn report_refuses_truncated_or_oversized_head() {
    let pool = fixture_pool().await;
    let store = AccountCapitalStore::new(pool.clone()).await.unwrap();
    let account = Uuid::new_v4().to_string();
    store
        .initialize(&account, Amounts::from([("USDT".into(), dec!(1))]))
        .await
        .unwrap();
    assert!(
        store
            .post_trade_report(&account)
            .await
            .unwrap()
            .exposure
            .is_none()
    );
    for sequence in [1, MAX_REPORT_OPERATIONS + 1] {
        sqlx::query("UPDATE account_capital_state SET sequence=$2 WHERE account_id=$1")
            .bind(&account)
            .bind(sequence)
            .execute(&pool)
            .await
            .unwrap();
        assert!(store.post_trade_report(&account).await.is_err());
    }
}

fn execution_order(id: Uuid, symbol: &str, status: OrderStatus, filled: Decimal) -> Order {
    let now = chrono::Utc::now();
    Order {
        reduce_only: false,
        id: OrderId(id),
        exchange_order_id: (status != OrderStatus::New).then(|| format!("report-{id}")),
        symbol: symbol.into(),
        venue: Venue::Binance,
        asset_class: AssetClass::Spot,
        side: Side::Buy,
        order_type: OrderType::Limit,
        quantity: dec!(2),
        price: Some(dec!(100)),
        stop_price: None,
        leverage: None,
        margin_mode: None::<MarginMode>,
        filled_quantity: filled,
        status,
        created_at: now - chrono::Duration::seconds(2),
        updated_at: now,
    }
}

fn execution_fill(order: &Order, quantity: Decimal) -> Fill {
    Fill {
        id: FillId(Uuid::new_v4()),
        order_id: order.id,
        symbol: order.symbol.clone(),
        venue: order.venue,
        side: order.side,
        price: dec!(100),
        quantity,
        fee: dec!(0.01),
        fee_currency: Some("USDT".into()),
        filled_at: chrono::Utc::now(),
        leverage: None,
        margin_mode: None,
    }
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn oms_execution_report_reconciles_authoritative_orders_fills_and_breaches() {
    let url = std::env::var("APEXES_POST_TRADE_TEST_POSTGRES_URL")
        .unwrap_or_else(|_| POSTGRES_URL.to_string());
    let pool = fixture_pool().await;
    let store = OrderStore::new(&url).await.unwrap();
    let before = store.post_trade_execution_report().await.unwrap();
    let filled_id = Uuid::new_v4();
    let pending_id = Uuid::new_v4();
    let symbol = format!("REPORT{}USDT", &filled_id.simple().to_string()[..8]);
    let filled = execution_order(filled_id, &symbol, OrderStatus::Filled, dec!(2));
    let pending = execution_order(pending_id, &symbol, OrderStatus::New, Decimal::ZERO);

    store.upsert_order(&filled).await.unwrap();
    store
        .insert_fill(&execution_fill(&filled, dec!(1)), "report-trade-a")
        .await
        .unwrap();
    store
        .insert_fill(&execution_fill(&filled, dec!(1)), "report-trade-b")
        .await
        .unwrap();
    store.upsert_order(&pending).await.unwrap();
    let refusal_id = Uuid::new_v4();
    sqlx::query("INSERT INTO oms_pre_trade_risk_refusals (id,occurred_at,symbol,venue,asset_class,side,order_type,quantity,violations) VALUES ($1,NOW(),$2,'Binance','Spot','Buy','Market',1,$3::jsonb)")
        .bind(refusal_id)
        .bind(&symbol)
        .bind(r#"[{"code":"symbol_blacklisted","detail":"symbol refused by local policy"}]"#)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE orders SET reservation_breached=TRUE, reserved_spend_asset='USDT', reserved_receipt_asset='BTC', reserved_amount=1, reserved_owned_quantity=0, reserved_reference_price=90, reserved_market_buy_cap=90, reserved_discount_asset='BNB', reserved_discount_amount=0.1, reserved_discount_price=300, reserved_discount_at=NOW() WHERE id=$1")
        .bind(filled_id)
        .execute(&pool)
        .await
        .unwrap();

    let report = store.post_trade_execution_report().await.unwrap();
    let window = apexes_oms::ExecutionWindow::new(
        filled.created_at - chrono::Duration::seconds(1),
        chrono::Utc::now() + chrono::Duration::seconds(1),
    )
    .unwrap();
    let activity = store.post_trade_execution_window(window).await.unwrap();
    assert_eq!(activity.snapshot_journal_sha256, report.journal_sha256);
    assert_eq!(activity.snapshot_reconciled, report.reconciled);
    assert!(activity.created_order_ids.contains(&filled_id));
    assert!(activity.created_order_ids.contains(&pending_id));
    assert!(activity.filled_order_ids.contains(&filled_id));
    assert!(
        activity
            .risk_refusals
            .iter()
            .any(|row| row.id == refusal_id)
    );
    assert!(
        activity
            .snapshot_reservation_breaches
            .iter()
            .any(|row| row.order_id == filled_id)
    );
    if let Some(amounts) = &activity.amounts {
        let row = amounts
            .quantities
            .iter()
            .find(|row| row.instrument.symbol == symbol)
            .unwrap();
        assert_eq!(row.quantity, dec!(2));
        assert_eq!(row.fill_count, 2);
    }
    assert_eq!(
        serde_json::from_slice::<apexes_oms::PostTradeExecutionWindowReport>(
            &serde_json::to_vec(&activity).unwrap()
        )
        .unwrap(),
        activity
    );
    assert_eq!(
        store.post_trade_execution_window(window).await.unwrap(),
        activity
    );
    let empty = apexes_oms::ExecutionWindow::new(
        window.end_exclusive + chrono::Duration::days(1),
        window.end_exclusive + chrono::Duration::days(2),
    )
    .unwrap();
    let empty = store.post_trade_execution_window(empty).await.unwrap();
    assert!(empty.fill_ids.is_empty());
    assert_eq!(empty.snapshot_journal_sha256, report.journal_sha256);
    assert_eq!(report.schema_version, 3);
    assert_eq!(
        report.pre_trade_risk_refusal_count,
        before.pre_trade_risk_refusal_count + 1
    );
    assert_eq!(
        report.pre_trade_risk_refusals.len(),
        before.pre_trade_risk_refusals.len() + 1
    );
    let refusal = report
        .pre_trade_risk_refusals
        .iter()
        .find(|item| item.id == refusal_id)
        .unwrap();
    assert_eq!(refusal.symbol, symbol);
    assert_eq!(refusal.violations[0].code, "symbol_blacklisted");
    assert_eq!(
        refusal.violations[0].detail,
        "symbol refused by local policy"
    );
    assert_eq!(report.order_count, before.order_count + 2);
    assert_eq!(report.fill_count, before.fill_count + 2);
    assert_eq!(report.working_orders, before.working_orders + 1);
    assert_eq!(
        report.reservation_breach_orders,
        before.reservation_breach_orders + 1
    );
    assert_eq!(
        report.unresolved_submissions,
        before.unresolved_submissions + 1
    );
    let key = apexes_oms::ExecutionQuantityKey {
        symbol: symbol.clone(),
        side: "Buy".into(),
    };
    assert_eq!(report.filled_quantity_by_symbol_side[&key], dec!(2));
    assert_eq!(
        report.fees_by_asset["USDT"]
            - before
                .fees_by_asset
                .get("USDT")
                .copied()
                .unwrap_or_default(),
        dec!(0.02)
    );
    assert!(!report.reconciled);
    assert!(report.exceptions.iter().any(|exception| {
        exception.order_id == Some(filled_id) && exception.code == "persisted_reservation_breach"
    }));
    assert_eq!(
        report.reservation_breaches.len(),
        before.reservation_breaches.len() + 1
    );
    assert_eq!(
        report
            .reservation_breaches
            .iter()
            .find(|item| item.order_id == filled_id)
            .unwrap()
            .fill_ids
            .len(),
        2
    );
    assert!(report.exceptions.iter().any(|exception| {
        exception.order_id == Some(pending_id) && exception.code == "submission_outcome_unresolved"
    }));
    assert_eq!(store.post_trade_execution_report().await.unwrap(), report);

    sqlx::query("DELETE FROM fills WHERE order_id = ANY($1)")
        .bind(vec![filled_id])
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("DELETE FROM orders WHERE id = ANY($1)")
        .bind(vec![filled_id, pending_id])
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("DELETE FROM oms_pre_trade_risk_refusals WHERE id=$1")
        .bind(refusal_id)
        .execute(&pool)
        .await
        .unwrap();
}

/// Uses a separately provisioned restricted login, not the migration principal.
/// The override is deliberately restricted to the disposable socket-only
/// cluster checked by fixture_pool(); no roles are created on shared services.
#[tokio::test]
#[ignore = "requires private socket-only PostgreSQL qualification cluster"]
async fn readonly_execution_export_binds_principal_snapshot_and_window() {
    use apexes_oms::{
        ConnectedDatabaseIdentity, ExecutionReportBody, ExecutionWindow, export_execution_report,
    };
    use sqlx::{Connection, PgConnection, postgres::PgConnectOptions};
    let url = std::env::var("APEXES_POST_TRADE_TEST_POSTGRES_URL")
        .expect("private qualification cluster required");
    let pool = fixture_pool().await;
    let store = OrderStore::new(&url).await.unwrap();
    let id = Uuid::new_v4();
    // Fixed, independently specified Spot wire fixture for the offline
    // producer-to-reviewer contract. No network or actual account access.
    let at = chrono::DateTime::from_timestamp_millis(1796601600000).unwrap();
    let mut order = execution_order(id, "BTCUSDT", OrderStatus::Filled, dec!(2));
    order.exchange_order_id = Some("42".into());
    order.created_at = at - chrono::Duration::seconds(1);
    order.updated_at = at;
    let mut fill = execution_fill(&order, dec!(2));
    fill.filled_at = at;
    store.upsert_order(&order).await.unwrap();
    store.insert_fill(&fill, "123").await.unwrap();
    let full = store.post_trade_execution_report().await.unwrap();

    sqlx::query("CREATE ROLE execution_report_reader LOGIN NOINHERIT")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("GRANT USAGE ON SCHEMA public TO execution_report_reader")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query(
        "GRANT SELECT ON orders, fills, oms_pre_trade_risk_refusals TO execution_report_reader",
    )
    .execute(&pool)
    .await
    .unwrap();
    let options = url
        .parse::<PgConnectOptions>()
        .unwrap()
        .username("execution_report_reader");
    let mut reader = PgConnection::connect_with(&options).await.unwrap();
    let reader_url = url.replacen("qualification@", "execution_report_reader@", 1);
    assert_ne!(url, reader_url);
    let identity = OrderStore::inspect_connected_database(&reader_url)
        .await
        .unwrap();
    let wrong = ConnectedDatabaseIdentity::from_sha256("0".repeat(64)).unwrap();

    assert!(
        export_execution_report(&mut reader, &wrong, None)
            .await
            .is_err()
    );
    let export = export_execution_report(&mut reader, &identity, None)
        .await
        .unwrap();
    assert_eq!(export.database_identity_sha256, identity.sha256());
    assert_eq!(export.journal_sha256(), full.journal_sha256);
    assert_eq!(export.reconciled(), full.reconciled);
    assert_eq!(export.report, ExecutionReportBody::Complete(full.clone()));
    let window = ExecutionWindow::new(
        order.created_at - chrono::Duration::seconds(1),
        at + chrono::Duration::seconds(1),
    )
    .unwrap();
    let expected = store.post_trade_execution_window(window).await.unwrap();
    let export = export_execution_report(&mut reader, &identity, Some(window))
        .await
        .unwrap();
    assert_eq!(export.report, ExecutionReportBody::Window(expected));
    assert_eq!(export.journal_sha256(), full.journal_sha256);

    // Column grants, table grants and RLS cannot silently truncate or mutate evidence.
    sqlx::query("GRANT UPDATE (quantity) ON orders TO execution_report_reader")
        .execute(&pool)
        .await
        .unwrap();
    assert!(
        export_execution_report(&mut reader, &identity, None)
            .await
            .is_err()
    );
    sqlx::query("REVOKE UPDATE (quantity) ON orders FROM execution_report_reader")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("ALTER TABLE orders ENABLE ROW LEVEL SECURITY")
        .execute(&pool)
        .await
        .unwrap();
    assert!(
        export_execution_report(&mut reader, &identity, None)
            .await
            .is_err()
    );
    sqlx::query("ALTER TABLE orders DISABLE ROW LEVEL SECURITY")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("REVOKE SELECT ON fills FROM execution_report_reader")
        .execute(&pool)
        .await
        .unwrap();
    assert!(
        export_execution_report(&mut reader, &identity, None)
            .await
            .is_err()
    );
    sqlx::query("GRANT SELECT ON fills TO execution_report_reader")
        .execute(&pool)
        .await
        .unwrap();
    let mut owner = PgConnection::connect(&url).await.unwrap();
    let owner_identity = OrderStore::inspect_connected_database(&url).await.unwrap();
    assert!(
        export_execution_report(&mut owner, &owner_identity, None)
            .await
            .is_err()
    );
    assert_eq!(
        export_execution_report(&mut reader, &identity, None)
            .await
            .unwrap()
            .report,
        ExecutionReportBody::Complete(full.clone())
    );
    assert_eq!(store.post_trade_execution_report().await.unwrap(), full);

    // Exercise the real executable, exact digest refusal, and exit status.
    // The offline attester pins both the selected leaf and its immediate
    // parent's metadata throughout verification. A selection directly in
    // shared /tmp can be refused when an unrelated CI process creates or
    // removes a sibling. Isolate this fixture without weakening pinning.
    let directory =
        std::env::temp_dir().join(format!("apexes-report-selection-{}", Uuid::new_v4()));
    let mut builder = std::fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.create(&directory).unwrap();
    struct Remove(std::path::PathBuf);
    impl Drop for Remove {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    let _cleanup = Remove(directory.clone());
    let path = directory.join("selection.json");
    let mut selection = serde_json::json!({
        "schema_version": 1,
        "database_identity_sha256": identity.sha256(),
        "window": window,
        "expected_journal_sha256": full.journal_sha256,
    });
    let run = |value: &serde_json::Value| {
        std::fs::write(&path, serde_json::to_vec(value).unwrap()).unwrap();
        std::process::Command::new(env!("CARGO_BIN_EXE_export-execution-report"))
            .arg(&path)
            .env("APEXES_EXECUTION_REPORT_POSTGRES_URL", &reader_url)
            .output()
            .unwrap()
    };
    let run_trades = |value: &serde_json::Value| {
        std::fs::write(&path, serde_json::to_vec(value).unwrap()).unwrap();
        std::process::Command::new(env!("CARGO_BIN_EXE_export-execution-report"))
            .arg("--trade-evidence")
            .arg(&path)
            .env("APEXES_EXECUTION_REPORT_POSTGRES_URL", &reader_url)
            .output()
            .unwrap()
    };
    let output = run_trades(&selection);
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let evidence: apexes_oms::WindowTradeEvidenceExport =
        serde_json::from_slice(&output.stdout).unwrap();
    evidence.validate().unwrap();
    let trade_bytes = output.stdout.clone();
    assert_eq!(evidence.trades.len(), 1);
    assert_eq!(evidence.trades[0].order_id, id);
    assert_eq!(evidence.trades[0].exchange_trade_id, "123");
    assert_eq!(evidence.trades[0].quantity, dec!(2));
    assert_eq!(
        evidence.report,
        export_execution_report(&mut reader, &identity, Some(window))
            .await
            .unwrap()
    );
    assert_eq!(
        evidence,
        apexes_oms::export_window_trade_evidence(
            &mut reader,
            &identity,
            window,
            &full.journal_sha256
        )
        .await
        .unwrap()
    );
    let mut unpinned = selection.clone();
    unpinned
        .as_object_mut()
        .unwrap()
        .remove("expected_journal_sha256");
    let output = run_trades(&unpinned);
    assert_eq!(output.status.code(), Some(1));
    assert!(output.stdout.is_empty());
    let mut unwindowed = selection.clone();
    unwindowed.as_object_mut().unwrap().remove("window");
    let output = run_trades(&unwindowed);
    assert_eq!(output.status.code(), Some(1));
    assert!(output.stdout.is_empty());

    let output = run(&selection);
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let decoded: apexes_oms::ExecutionReportExport =
        serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(
        decoded,
        export_execution_report(&mut reader, &identity, Some(window))
            .await
            .unwrap()
    );
    check_export_attestation(&path, &output.stdout, 0);
    check_spot_trade_review(&path, &output.stdout, &trade_bytes, 0, &reader_url);
    let mut complete = selection.clone();
    complete.as_object_mut().unwrap().remove("window");
    let output = run(&complete);
    assert_eq!(output.status.code(), Some(0));
    check_export_attestation(&path, &output.stdout, 0);

    // Actual PostgreSQL producer -> signed complete/window reports -> native
    // replay and partition review. The fill is exactly on the shared boundary.
    let native = NativeSignedReplay {
        directory: directory.join("native-reconciled"),
        reader_url: &reader_url,
        identity: identity.sha256(),
        order_id: order.id.0,
        fill_id: fill.id.0,
        first: window.start_inclusive,
        split: at,
        last: window.end_exclusive,
    };
    native.capture(&full.journal_sha256, 0);
    native.refuse("wrong-principal", &url);
    sqlx::query("GRANT UPDATE (quantity) ON orders TO execution_report_reader")
        .execute(&pool)
        .await
        .unwrap();
    native.refuse("write-grant", &reader_url);
    sqlx::query("REVOKE UPDATE (quantity) ON orders FROM execution_report_reader")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("ALTER TABLE orders ENABLE ROW LEVEL SECURITY")
        .execute(&pool)
        .await
        .unwrap();
    native.refuse("rls", &reader_url);
    sqlx::query("ALTER TABLE orders DISABLE ROW LEVEL SECURITY")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("REVOKE SELECT ON fills FROM execution_report_reader")
        .execute(&pool)
        .await
        .unwrap();
    native.refuse("missing-grant", &reader_url);
    sqlx::query("GRANT SELECT ON fills TO execution_report_reader")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(store.post_trade_execution_report().await.unwrap(), full);

    selection["expected_journal_sha256"] = serde_json::json!("f".repeat(64));
    let output = run_trades(&selection);
    assert_eq!(output.status.code(), Some(1));
    assert!(output.stdout.is_empty());

    let output = run(&selection);
    assert_eq!(output.status.code(), Some(1));
    assert!(output.stdout.is_empty());
    selection
        .as_object_mut()
        .unwrap()
        .remove("expected_journal_sha256");
    sqlx::query("UPDATE orders SET reservation_breached=true WHERE id=$1")
        .bind(id)
        .execute(&pool)
        .await
        .unwrap();
    let output = run(&selection);
    assert_eq!(
        output.status.code(),
        Some(2),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let decoded: apexes_oms::ExecutionReportExport =
        serde_json::from_slice(&output.stdout).unwrap();
    assert!(!decoded.reconciled());
    check_export_attestation(&path, &output.stdout, 2);
    native.refuse("journal-drift", &reader_url);
    let warning = NativeSignedReplay {
        directory: directory.join("native-warning"),
        ..native
    };
    warning.capture(decoded.journal_sha256(), 2);
    selection["expected_journal_sha256"] = serde_json::json!(decoded.journal_sha256());
    let output = run_trades(&selection);
    assert_eq!(output.status.code(), Some(2));
    let evidence: apexes_oms::WindowTradeEvidenceExport =
        serde_json::from_slice(&output.stdout).unwrap();
    assert!(!evidence.report.reconciled());
    assert_eq!(evidence.report, decoded);
    let report_bytes = run(&selection);
    assert_eq!(report_bytes.status.code(), Some(2));
    check_spot_trade_review(&path, &report_bytes.stdout, &output.stdout, 2, &reader_url);
    evidence.validate().unwrap();
    assert_eq!(evidence.trades.len(), 1);

    // Add a legacy rejected row and a retained local refusal to the disposable
    // journal. Neither has an exchange identity or fill.
    let mut legacy = order.clone();
    legacy.id = apexes_core::OrderId(Uuid::new_v4());
    legacy.exchange_order_id = None;
    legacy.status = OrderStatus::Rejected;
    legacy.filled_quantity = Decimal::ZERO;
    store.upsert_order(&legacy).await.unwrap();
    let mut retained = legacy.clone();
    retained.id = apexes_core::OrderId(Uuid::new_v4());
    store.upsert_order(&retained).await.unwrap();
    sqlx::query("UPDATE orders SET submission_refusal_kind='local_health_gate', submission_refused_at=updated_at WHERE id=$1")
        .bind(retained.id.0).execute(&pool).await.unwrap();
    let complete = store.post_trade_execution_report().await.unwrap();
    selection.as_object_mut().unwrap().remove("window");
    selection["expected_journal_sha256"] = serde_json::json!(complete.journal_sha256);
    let run_refusals = |value: &serde_json::Value| {
        std::fs::write(&path, serde_json::to_vec(value).unwrap()).unwrap();
        std::process::Command::new(env!("CARGO_BIN_EXE_export-execution-report"))
            .arg("--submission-refusals")
            .arg(&path)
            .env("APEXES_EXECUTION_REPORT_POSTGRES_URL", &reader_url)
            .output()
            .unwrap()
    };
    let result = run_refusals(&selection);
    assert_eq!(
        result.status.code(),
        Some(2),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let refusals: apexes_oms::SubmissionRefusalExport =
        serde_json::from_slice(&result.stdout).unwrap();
    check_refusal_attestation(&path, &result.stdout, &complete.journal_sha256);
    assert_eq!(refusals.report.journal_sha256(), complete.journal_sha256);
    assert_eq!(refusals.rejected_orders.len(), 2);
    assert!(
        refusals
            .rejected_orders
            .iter()
            .any(|row| row.order_id == legacy.id.0
                && row.refusal_kind.is_none()
                && row.refused_at.is_none())
    );
    assert!(
        refusals
            .rejected_orders
            .iter()
            .any(|row| row.order_id == retained.id.0
                && row.refusal_kind.as_deref() == Some("local_health_gate")
                && row.refused_at.is_some())
    );
    assert_eq!(
        refusals,
        apexes_oms::export_submission_refusals(&mut reader, &identity, &complete.journal_sha256)
            .await
            .unwrap()
    );
    let mut wrong = selection.clone();
    wrong["expected_journal_sha256"] = serde_json::json!("0".repeat(64));
    let output = run_refusals(&wrong);
    assert_eq!(output.status.code(), Some(1));
    assert!(output.stdout.is_empty());
    wrong = selection.clone();
    wrong
        .as_object_mut()
        .unwrap()
        .remove("expected_journal_sha256");
    assert_eq!(run_refusals(&wrong).status.code(), Some(1));
    wrong = selection.clone();
    wrong["window"] = serde_json::json!(window);
    assert_eq!(run_refusals(&wrong).status.code(), Some(1));

    // Distinct later window with a real native USD-M producer row. No
    // credential, network, or actual trading account is involved.
    let usdm_at = chrono::DateTime::from_timestamp_millis(1796601660000).unwrap();
    let mut usdm = execution_order(Uuid::new_v4(), "BTCUSDT", OrderStatus::Filled, dec!(2));
    usdm.asset_class = AssetClass::Perpetual;
    usdm.exchange_order_id = Some("43".into());
    usdm.leverage = Some(dec!(2));
    usdm.margin_mode = Some(MarginMode::Cross);
    usdm.created_at = usdm_at - chrono::Duration::seconds(1);
    usdm.updated_at = usdm_at;
    let mut usdm_fill = execution_fill(&usdm, dec!(2));
    usdm_fill.filled_at = usdm_at;
    usdm_fill.leverage = usdm.leverage;
    usdm_fill.margin_mode = usdm.margin_mode;
    store.upsert_order(&usdm).await.unwrap();
    store.insert_fill(&usdm_fill, "456").await.unwrap();
    let usdm_journal = store.post_trade_execution_report().await.unwrap();
    let usdm_window = ExecutionWindow::new(
        usdm.created_at - chrono::Duration::seconds(1),
        usdm_at + chrono::Duration::seconds(1),
    )
    .unwrap();
    let usdm_selection = serde_json::json!({
        "schema_version": 1,
        "database_identity_sha256": identity.sha256(),
        "window": usdm_window,
        "expected_journal_sha256": usdm_journal.journal_sha256,
    });
    let usdm_report = run(&usdm_selection);
    let usdm_trades = run_trades(&usdm_selection);
    let code = usdm_report.status.code().unwrap();
    assert!(
        matches!(code, 0 | 2),
        "{}",
        String::from_utf8_lossy(&usdm_report.stderr)
    );
    assert_eq!(
        usdm_trades.status.code(),
        Some(code),
        "{}",
        String::from_utf8_lossy(&usdm_trades.stderr)
    );
    let usdm_directory = directory.join("usdm-retained-review");
    std::fs::create_dir(&usdm_directory).unwrap();
    std::fs::copy(&path, usdm_directory.join("selection.json")).unwrap();
    std::fs::write(usdm_directory.join("report.json"), usdm_report.stdout).unwrap();
    std::fs::write(usdm_directory.join("trades.json"), usdm_trades.stdout).unwrap();
    let income_script = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../scripts/qualify_usdm_income_review.py");
    let income_result = std::process::Command::new("python3")
        .arg("-B")
        .arg(income_script)
        .arg("--directory")
        .arg(&usdm_directory)
        .arg("--code")
        .arg(code.to_string())
        .output()
        .unwrap();
    assert!(
        income_result.status.success(),
        "{}",
        String::from_utf8_lossy(&income_result.stderr)
    );
    let income_receipt: serde_json::Value = serde_json::from_slice(&income_result.stdout).unwrap();
    assert_eq!(income_receipt["native_usdm_income_review_verified"], true);
    assert_eq!(income_receipt["native_usdm_wallet_bridge_verified"], true);
    let script = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../scripts/qualify_usdm_trade_review.py");
    let result = std::process::Command::new("python3")
        .arg("-B")
        .arg(script)
        .arg("--directory")
        .arg(&usdm_directory)
        .arg("--code")
        .arg(code.to_string())
        .arg("--fill-id")
        .arg(usdm_fill.id.0.to_string())
        .arg("--order-id")
        .arg(usdm.id.0.to_string())
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let receipt: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
    assert_eq!(receipt["native_usdm_trade_review_verified"], true);
    assert_eq!(receipt["native_usdm_pnl_replay_verified"], true);
}

/// Disposable native producer contract exercised only inside the private
/// socket-only cluster. The expected journal and identity come from the
/// Rust store/connection, not from the report returned by the replay tool.
struct NativeSignedReplay<'a> {
    directory: std::path::PathBuf,
    reader_url: &'a str,
    identity: &'a str,
    order_id: Uuid,
    fill_id: Uuid,
    first: chrono::DateTime<chrono::Utc>,
    split: chrono::DateTime<chrono::Utc>,
    last: chrono::DateTime<chrono::Utc>,
}

impl NativeSignedReplay<'_> {
    fn command(&self, phase: &str, url: &str) -> std::process::Command {
        let script = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../scripts/qualify_signed_execution_replay.py");
        let mut command = std::process::Command::new("python3");
        command
            .arg("-B")
            .arg(script)
            .arg(phase)
            .arg("--directory")
            .arg(&self.directory)
            .env("APEXES_EXECUTION_REPORT_POSTGRES_URL", url);
        command
    }

    fn receipt(mut command: std::process::Command) -> serde_json::Value {
        let output = command.output().unwrap();
        assert!(
            output.status.success(),
            "native signed replay fixture failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let receipt: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(receipt["kind"], "native_signed_execution_replay_fixture");
        receipt
    }

    fn capture(&self, journal: &str, code: u32) {
        let mut command = self.command("capture", self.reader_url);
        command
            .arg("--exporter")
            .arg(env!("CARGO_BIN_EXE_export-execution-report"))
            .arg("--identity")
            .arg(self.identity)
            .arg("--journal")
            .arg(journal)
            .arg("--expected-code")
            .arg(code.to_string())
            .arg("--order-id")
            .arg(self.order_id.to_string())
            .arg("--fill-id")
            .arg(self.fill_id.to_string())
            .arg("--first")
            .arg(self.first.to_rfc3339())
            .arg("--split")
            .arg(self.split.to_rfc3339())
            .arg("--last")
            .arg(self.last.to_rfc3339());
        let receipt = Self::receipt(command);
        assert_eq!(receipt["journal_sha256"], journal);
        assert_eq!(receipt["replayed_exports"], 3);
        assert_eq!(receipt["partitioned_order_count"], 1);
        assert_eq!(receipt["partitioned_fill_count"], 1);
        assert_eq!(receipt["reported_exit_code"], code);
        assert_eq!(receipt["database_replayed"], true);
        assert_eq!(receipt["synthetic_fixture"], true);
        assert_eq!(receipt["validly_signed_altered_report_refused"], true);
        assert_eq!(receipt["external_venue_qualified"], false);
        assert!(!self.directory.join("disposable-private.pem").exists());
    }

    fn refuse(&self, label: &str, url: &str) {
        let mut command = self.command("refuse", url);
        command.arg("--label").arg(label);
        let receipt = Self::receipt(command);
        assert_eq!(receipt["refusal"], label);
        assert_eq!(receipt["refused_exports"], 3);
        for index in 0..3 {
            assert!(
                !self
                    .directory
                    .join(format!("refused-{label}-{index}.json"))
                    .exists()
            );
        }
    }
}

/// Exercise the exact restricted refusal producer bytes with the independent
/// Python admission/signature workflow using a disposable Ed25519 key.
fn check_refusal_attestation(selection: &std::path::Path, evidence: &[u8], journal: &str) {
    use sha2::{Digest, Sha256};
    let directory =
        std::env::temp_dir().join(format!("apexes-refusal-attestation-{}", Uuid::new_v4()));
    std::fs::create_dir(&directory).unwrap();
    struct Remove(std::path::PathBuf);
    impl Drop for Remove {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    let _cleanup = Remove(directory.clone());
    // Signature verification creates temporary files in the system temp
    // directory; select a dedicated private parent for all pinned inputs.
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(&directory, std::fs::Permissions::from_mode(0o700)).unwrap();
    let selection_path = directory.join("selection.json");
    std::fs::copy(selection, &selection_path).unwrap();
    let evidence_path = directory.join("evidence.json");
    let message = directory.join("message.bin");
    let private = directory.join("key.pem");
    let public = directory.join("public.pem");
    let signature = directory.join("signature.bin");
    std::fs::write(&evidence_path, evidence).unwrap();
    let script = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../scripts/attest_submission_refusals.py");
    let selection_pin = format!("{:x}", Sha256::digest(std::fs::read(selection).unwrap()));
    let evidence_pin = format!("{:x}", Sha256::digest(evidence));
    let base = |mode: &str| {
        let mut cmd = std::process::Command::new("python3");
        cmd.arg("-B")
            .arg(&script)
            .arg(mode)
            .arg("--selection")
            .arg(&selection_path)
            .arg("--selection-sha256")
            .arg(&selection_pin)
            .arg("--evidence")
            .arg(&evidence_path)
            .arg("--evidence-sha256")
            .arg(&evidence_pin);
        cmd
    };
    let prepared = base("prepare")
        .arg("--output")
        .arg(&message)
        .output()
        .unwrap();
    assert!(
        prepared.status.success(),
        "{}",
        String::from_utf8_lossy(&prepared.stderr)
    );
    let checked = |cmd: &mut std::process::Command| {
        let output = cmd.output().unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        output.stdout
    };
    checked(
        std::process::Command::new("openssl")
            .args(["genpkey", "-algorithm", "ED25519", "-out"])
            .arg(&private),
    );
    checked(
        std::process::Command::new("openssl")
            .args(["pkey", "-in"])
            .arg(&private)
            .args(["-pubout", "-out"])
            .arg(&public),
    );
    let der = checked(
        std::process::Command::new("openssl")
            .args(["pkey", "-pubin", "-in"])
            .arg(&public)
            .args(["-outform", "DER"]),
    );
    let key_pin = format!("{:x}", Sha256::digest(der));
    checked(
        std::process::Command::new("openssl")
            .args(["pkeyutl", "-sign", "-rawin", "-inkey"])
            .arg(&private)
            .arg("-in")
            .arg(&message)
            .arg("-out")
            .arg(&signature),
    );
    let verified = checked(
        base("verify")
            .arg("--public-key")
            .arg(&public)
            .arg("--signature")
            .arg(&signature)
            .arg("--signer-key-sha256")
            .arg(key_pin),
    );
    let receipt: serde_json::Value = serde_json::from_slice(&verified).unwrap();
    assert_eq!(receipt["signature_verified"], true);
    assert_eq!(receipt["statement"]["journal_sha256"], journal);
    assert_eq!(receipt["statement"]["evidence_sha256"], evidence_pin);
    assert_eq!(receipt["statement"]["reported_exit_code"], 2);
    assert_eq!(receipt["statement"]["rejected_order_count"], 2);
    assert_eq!(
        receipt["statement"]["refusal_kind_counts"]["unclassified"],
        1
    );
    assert_eq!(
        receipt["statement"]["refusal_kind_counts"]["local_health_gate"],
        1
    );
    assert_eq!(
        receipt["statement"]["refusal_kind_counts"]["gateway_definite_rejection"],
        0
    );
    assert_eq!(
        receipt["statement"]["projection_completeness_independently_verified"],
        false
    );
}

/// Real producer-to-attestation contract, exercised only in the dedicated
/// private cluster qualification step. Signature tests independently use
/// actual Ed25519 keys and detached signatures.
fn check_export_attestation(selection: &std::path::Path, report: &[u8], exit: u32) {
    use sha2::{Digest, Sha256};
    let directory =
        std::env::temp_dir().join(format!("apexes-export-attestation-{}", Uuid::new_v4()));
    std::fs::create_dir(&directory).unwrap();
    struct Remove(std::path::PathBuf);
    impl Drop for Remove {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    let _cleanup = Remove(directory.clone());
    let report_path = directory.join("report.json");
    let message = directory.join("message.bin");
    std::fs::write(&report_path, report).unwrap();
    let script = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../scripts/attest_execution_export.py");
    let selection_digest = format!("{:x}", Sha256::digest(std::fs::read(selection).unwrap()));
    let report_digest = format!("{:x}", Sha256::digest(report));
    let output = std::process::Command::new("python3")
        .arg("-B")
        .arg(script)
        .arg("prepare")
        .arg("--selection")
        .arg(selection)
        .arg("--selection-sha256")
        .arg(selection_digest)
        .arg("--report")
        .arg(report_path)
        .arg("--report-sha256")
        .arg(&report_digest)
        .arg("--output")
        .arg(&message)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let receipt: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(receipt["statement"]["report_sha256"], report_digest);
    assert_eq!(receipt["statement"]["reported_exit_code"], exit);
    assert_eq!(receipt["signature_verified"], false);
    assert!(
        std::fs::read(message)
            .unwrap()
            .starts_with(b"APEXES-RESTRICTED-EXECUTION-EXPORT-SIGNATURE-V1\n")
    );
}

/// Run the actual offline comparator and signature CLI over the exact
/// restricted producer bytes. The venue response is a controlled fixture.
fn check_spot_trade_review(
    selection: &std::path::Path,
    report: &[u8],
    evidence: &[u8],
    status: u32,
    reader_url: &str,
) {
    let directory = std::env::temp_dir().join(format!("apexes-spot-review-{}", Uuid::new_v4()));
    std::fs::create_dir(&directory).unwrap();
    struct Remove(std::path::PathBuf);
    impl Drop for Remove {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    let _cleanup = Remove(directory.clone());
    let selection_path = directory.join("selection.json");
    std::fs::copy(selection, &selection_path).unwrap();
    let report_path = directory.join("report.json");
    let evidence_path = directory.join("evidence.json");
    std::fs::write(&report_path, report).unwrap();
    std::fs::write(&evidence_path, evidence).unwrap();
    let script = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../scripts/qualify_spot_trade_review.py");
    let output = std::process::Command::new("python3")
        .arg("-B")
        .arg(script)
        .arg("--selection")
        .arg(selection_path)
        .arg("--report")
        .arg(report_path)
        .arg("--evidence")
        .arg(evidence_path)
        .arg("--expected-status")
        .arg(status.to_string())
        .arg("--exporter")
        .arg(env!("CARGO_BIN_EXE_export-execution-report"))
        .env("APEXES_EXECUTION_REPORT_POSTGRES_URL", reader_url)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}
