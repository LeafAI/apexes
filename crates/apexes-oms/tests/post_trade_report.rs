use std::collections::{BTreeMap, BTreeSet};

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
    let pool = PgPool::connect(POSTGRES_URL).await.unwrap();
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
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn report_refuses_truncated_or_oversized_head() {
    let pool = PgPool::connect(POSTGRES_URL).await.unwrap();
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
