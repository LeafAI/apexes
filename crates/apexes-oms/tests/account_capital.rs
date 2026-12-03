use std::collections::BTreeSet;

use apexes_oms::account_capital::{
    AccountCapitalStore, Amounts, CapitalCommand, CapitalOutcome, ExecutionDebit,
};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use sqlx::PgPool;
use uuid::Uuid;

const POSTGRES_URL: &str = "postgres://apexes:apexes@localhost:5432/apexes";

fn reserve(order: Uuid, strategy: &str, amount: Decimal) -> CapitalCommand {
    CapitalCommand::Reserve {
        order,
        strategy: strategy.into(),
        spend_asset: "USDT".into(),
        receive_asset: "BTC".into(),
        budget: Amounts::from([("USDT".into(), amount), ("BNB".into(), dec!(1))]),
    }
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn concurrent_admission_and_restart_preserve_account_wide_capital() {
    let url = std::env::var("APEXES_CAPITAL_REVIEW_TEST_POSTGRES_URL")
        .unwrap_or_else(|_| POSTGRES_URL.into());
    let first_pool = PgPool::connect(&url).await.unwrap();
    if std::env::var_os("APEXES_CAPITAL_REVIEW_TEST_POSTGRES_URL").is_some() {
        let isolated:bool=sqlx::query_scalar("SELECT pg_catalog.inet_server_addr() IS NULL AND pg_catalog.current_setting('listen_addresses') = '' AND current_user = 'qualification' AND pg_catalog.current_database() = 'postgres'").fetch_one(&first_pool).await.unwrap();
        assert!(
            isolated,
            "override requires disposable socket-only qualification cluster"
        );
    }
    let second_pool = PgPool::connect(&url).await.unwrap();
    let (first, second) = tokio::join!(
        AccountCapitalStore::new(first_pool.clone()),
        AccountCapitalStore::new(second_pool.clone())
    );
    let first = first.unwrap();
    let second = second.unwrap();
    let account = Uuid::new_v4().to_string();
    let opening = Amounts::from([("USDT".into(), dec!(100)), ("BNB".into(), dec!(2))]);
    let (a, b) = tokio::join!(
        first.initialize(&account, opening.clone()),
        second.initialize(&account, opening.clone())
    );
    a.unwrap();
    b.unwrap();
    let alpha = Uuid::new_v4();
    let beta = Uuid::new_v4();
    let alpha_reserve = reserve(alpha, "alpha", dec!(80));
    let beta_reserve = reserve(beta, "beta", dec!(80));
    let (a, b) = tokio::join!(
        first.apply(&account, Uuid::new_v4(), &alpha_reserve),
        second.apply(&account, Uuid::new_v4(), &beta_reserve)
    );
    let (order, strategy, other, other_strategy) = match (a.unwrap(), b.unwrap()) {
        (CapitalOutcome::Applied, CapitalOutcome::Refused) => (alpha, "alpha", beta, "beta"),
        (CapitalOutcome::Refused, CapitalOutcome::Applied) => (beta, "beta", alpha, "alpha"),
        outcomes => panic!("exactly one reservation must succeed: {outcomes:?}"),
    };
    assert_eq!(
        first.verify(&account).await.unwrap().available("USDT"),
        Some(dec!(20))
    );

    let fill = CapitalCommand::Fill {
        order,
        strategy: strategy.into(),
        execution: ExecutionDebit {
            fill_id: "venue/BTCUSDT/1".into(),
            spent: dec!(40),
            received: dec!(2),
            fees: Amounts::from([
                ("USDT".into(), dec!(1)),
                ("BTC".into(), dec!(0.1)),
                ("BNB".into(), dec!(0.2)),
            ]),
        },
    };
    let op = Uuid::new_v4();
    let (a, b) = tokio::join!(
        first.apply(&account, op, &fill),
        second.apply(&account, op, &fill)
    );
    assert_eq!(a.unwrap(), CapitalOutcome::Applied);
    assert_eq!(b.unwrap(), CapitalOutcome::Applied);
    assert_eq!(
        first
            .apply(
                &account,
                Uuid::new_v4(),
                &CapitalCommand::RequestCancel {
                    order,
                    strategy: strategy.into(),
                },
            )
            .await
            .unwrap(),
        CapitalOutcome::Applied
    );
    drop(first);
    drop(second);
    first_pool.close().await;
    second_pool.close().await;

    let restarted = AccountCapitalStore::new(PgPool::connect(&url).await.unwrap())
        .await
        .unwrap();
    restarted.initialize(&account, opening).await.unwrap();
    let state = restarted.verify(&account).await.unwrap();
    assert_eq!(state.balances()["USDT"], dec!(59));
    assert_eq!(state.balances()["BTC"], dec!(1.9));
    assert_eq!(state.balances()["BNB"], dec!(1.8));
    assert_eq!(state.available("USDT"), Some(dec!(20)));
    assert!(state.reservations()[&order].cancel_requested);
    let review = restarted.capital_review(&account).await.unwrap();
    assert_eq!(review.assets["USDT"].reserved, dec!(39));
    assert_eq!(review.assets["BNB"].cancel_pending_reserved, dec!(0.8));
    assert_eq!(review.assets["USDT"].unencumbered, Some(dec!(20)));
    assert_eq!(
        review.cancel_pending_by_strategy[strategy]["USDT"],
        dec!(39)
    );
    assert_eq!(review.cancel_pending_orders, 1);

    assert_eq!(
        restarted.apply(&account, op, &fill).await.unwrap(),
        CapitalOutcome::Applied
    );
    let incomplete = CapitalCommand::Terminal {
        order,
        strategy: strategy.into(),
        expected_fills: BTreeSet::new(),
    };
    assert!(restarted.apply(&account, op, &incomplete).await.is_err());
    assert_eq!(
        restarted
            .apply(&account, Uuid::new_v4(), &incomplete)
            .await
            .unwrap(),
        CapitalOutcome::Refused
    );
    assert_eq!(
        restarted
            .apply(
                &account,
                Uuid::new_v4(),
                &CapitalCommand::Terminal {
                    order,
                    strategy: strategy.into(),
                    expected_fills: BTreeSet::from(["venue/BTCUSDT/1".into()]),
                },
            )
            .await
            .unwrap(),
        CapitalOutcome::Applied
    );
    let released = restarted.capital_review(&account).await.unwrap();
    assert_eq!(released.cancel_pending_orders, 0);
    assert_eq!(released.assets["USDT"].unencumbered, Some(dec!(59)));
    assert_eq!(
        restarted
            .apply(
                &account,
                Uuid::new_v4(),
                &reserve(other, other_strategy, dec!(59)),
            )
            .await
            .unwrap(),
        CapitalOutcome::Applied
    );
    assert_eq!(
        restarted.verify(&account).await.unwrap().available("USDT"),
        Some(Decimal::ZERO)
    );
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn durable_breach_freezes_all_clients_and_journal_tampering_is_detected() {
    let pool = PgPool::connect(POSTGRES_URL).await.unwrap();
    let first = AccountCapitalStore::new(pool.clone()).await.unwrap();
    let account = Uuid::new_v4().to_string();
    let opening = Amounts::from([("USDT".into(), dec!(100)), ("BNB".into(), dec!(1))]);
    first.initialize(&account, opening.clone()).await.unwrap();
    assert!(
        first
            .initialize(&account, Amounts::from([("USDT".into(), dec!(200))]))
            .await
            .is_err()
    );
    let order = Uuid::new_v4();
    assert_eq!(
        first
            .apply(&account, Uuid::new_v4(), &reserve(order, "alpha", dec!(80)))
            .await
            .unwrap(),
        CapitalOutcome::Applied
    );
    let command = CapitalCommand::Fill {
        order,
        strategy: "alpha".into(),
        execution: ExecutionDebit {
            fill_id: "venue/BTCUSDT/2".into(),
            spent: dec!(80),
            received: dec!(1),
            fees: Amounts::from([("USDT".into(), dec!(1))]),
        },
    };
    assert_eq!(
        first
            .apply(&account, Uuid::new_v4(), &command)
            .await
            .unwrap(),
        CapitalOutcome::Frozen
    );
    drop(first);
    let restarted = AccountCapitalStore::new(PgPool::connect(POSTGRES_URL).await.unwrap())
        .await
        .unwrap();
    restarted.initialize(&account, opening).await.unwrap();
    assert!(restarted.verify(&account).await.unwrap().frozen());
    assert_eq!(
        restarted
            .apply(
                &account,
                Uuid::new_v4(),
                &reserve(Uuid::new_v4(), "beta", dec!(1)),
            )
            .await
            .unwrap(),
        CapitalOutcome::Frozen
    );
    sqlx::query("UPDATE account_capital_journal SET outcome=$2 WHERE account_id=$1 AND sequence=2")
        .bind(&account)
        .bind(serde_json::to_string(&CapitalOutcome::Applied).unwrap())
        .execute(&pool)
        .await
        .unwrap();
    assert!(restarted.verify(&account).await.is_err());
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn concurrent_portfolio_admission_and_reconciliation_replay() {
    use apexes_risk::portfolio::{AssetExposureLimit, PortfolioLimits};
    use std::collections::BTreeMap;

    let url =
        std::env::var("APEXES_PORTFOLIO_TEST_POSTGRES_URL").unwrap_or_else(|_| POSTGRES_URL.into());
    let first_pool = PgPool::connect(&url).await.unwrap();
    if std::env::var_os("APEXES_PORTFOLIO_TEST_POSTGRES_URL").is_some() {
        let isolated: bool = sqlx::query_scalar("SELECT pg_catalog.inet_server_addr() IS NULL AND pg_catalog.current_setting('listen_addresses') = '' AND current_user = 'qualification' AND pg_catalog.current_database() = 'postgres'").fetch_one(&first_pool).await.unwrap();
        assert!(
            isolated,
            "override requires disposable socket-only qualification cluster"
        );
    }
    let first = AccountCapitalStore::new(first_pool).await.unwrap();
    let second = AccountCapitalStore::new(PgPool::connect(&url).await.unwrap())
        .await
        .unwrap();
    let account = Uuid::new_v4().to_string();
    let opening = Amounts::from([("USDT".into(), dec!(100)), ("BTC".into(), dec!(1))]);
    let limits = PortfolioLimits {
        assets: BTreeMap::from([
            (
                "USDT".into(),
                AssetExposureLimit {
                    max_quantity: dec!(1000),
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
        ]),
        max_weighted_exposure: dec!(30),
    };
    first
        .initialize_with_limits(&account, opening.clone(), limits.clone())
        .await
        .unwrap();
    assert!(second.initialize(&account, opening.clone()).await.is_err());
    let mut changed = limits.clone();
    changed.max_weighted_exposure = dec!(40);
    assert!(
        second
            .initialize_with_limits(&account, opening.clone(), changed)
            .await
            .is_err()
    );
    let request = |order, strategy: &str| CapitalCommand::ReserveExposed {
        order,
        strategy: strategy.into(),
        spend_asset: "USDT".into(),
        receive_asset: "BTC".into(),
        budget: Amounts::from([("USDT".into(), dec!(20))]),
        max_received: dec!(2),
    };
    let a = Uuid::new_v4();
    let b = Uuid::new_v4();
    let alpha = request(a, "alpha");
    let beta = request(b, "beta");
    let (one, two) = tokio::join!(
        first.apply(&account, Uuid::new_v4(), &alpha),
        second.apply(&account, Uuid::new_v4(), &beta)
    );
    let (order, strategy) = match (one.unwrap(), two.unwrap()) {
        (CapitalOutcome::Applied, CapitalOutcome::Refused) => (a, "alpha"),
        (CapitalOutcome::Refused, CapitalOutcome::Applied) => (b, "beta"),
        outcomes => panic!("exactly one risk admission must succeed: {outcomes:?}"),
    };
    let state = first.verify(&account).await.unwrap();
    assert_eq!(state.available("USDT"), Some(dec!(80)));
    assert_eq!(
        state.exposure().unwrap().unwrap().weighted_exposure,
        dec!(30)
    );
    let review = state.exposure_review().unwrap().unwrap();
    assert_eq!(review.assets["BTC"].filled, dec!(1));
    assert_eq!(review.assets["BTC"].pending_receipts, dec!(2));
    assert_eq!(review.weighted_exposure, dec!(30));
    assert!(!review.weighted_exceeded);
    let fill = CapitalCommand::Fill {
        order,
        strategy: strategy.into(),
        execution: ExecutionDebit {
            fill_id: "venue/BTCUSDT/portfolio".into(),
            spent: dec!(10),
            received: dec!(1),
            fees: Amounts::from([("BTC".into(), dec!(0.1))]),
        },
    };
    assert_eq!(
        second.apply(&account, Uuid::new_v4(), &fill).await.unwrap(),
        CapitalOutcome::Applied
    );
    drop(first);
    drop(second);

    let restarted = AccountCapitalStore::new(PgPool::connect(&url).await.unwrap())
        .await
        .unwrap();
    restarted
        .initialize_with_limits(&account, opening, limits)
        .await
        .unwrap();
    let state = restarted.verify(&account).await.unwrap();
    assert_eq!(
        state.exposure().unwrap().unwrap().weighted_exposure,
        dec!(29)
    );
    let restored_review = state.exposure_review().unwrap().unwrap();
    assert_eq!(restored_review.assets["BTC"].filled, dec!(1.9));
    assert_eq!(restored_review.assets["BTC"].pending_receipts, dec!(1));
    assert_eq!(restored_review.weighted_exposure, dec!(29));
    let evidence = CapitalCommand::Reconcile {
        balances: state.balances().clone(),
        working_orders: BTreeSet::from([order]),
        fill_ids: BTreeSet::from(["venue/BTCUSDT/portfolio".into()]),
    };
    assert_eq!(
        restarted
            .apply(&account, Uuid::new_v4(), &evidence)
            .await
            .unwrap(),
        CapitalOutcome::Applied
    );
    let discrepancy = CapitalCommand::Reconcile {
        balances: state.balances().clone(),
        working_orders: BTreeSet::new(),
        fill_ids: BTreeSet::from(["venue/BTCUSDT/portfolio".into()]),
    };
    assert_eq!(
        restarted
            .apply(&account, Uuid::new_v4(), &discrepancy)
            .await
            .unwrap(),
        CapitalOutcome::Frozen
    );
    let frozen = restarted.verify(&account).await.unwrap();
    assert!(frozen.frozen());
    assert_eq!(frozen.exposure_review().unwrap().unwrap(), restored_review);
    assert_eq!(
        restarted
            .apply(&account, Uuid::new_v4(), &request(Uuid::new_v4(), "gamma"))
            .await
            .unwrap(),
        CapitalOutcome::Frozen
    );
}
