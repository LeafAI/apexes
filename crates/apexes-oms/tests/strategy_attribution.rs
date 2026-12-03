use std::collections::{BTreeMap, BTreeSet};

use apexes_oms::account_capital::{
    AccountCapitalState, AccountCapitalStore, Amounts, CapitalCommand, CapitalOutcome,
    ExecutionDebit, StrategyAllocations, StrategyCapitalClient, StrategyReservation,
};
use apexes_risk::portfolio::{AssetExposureLimit, PortfolioLimits};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use sqlx::PgPool;
use uuid::Uuid;

const POSTGRES_URL: &str = "postgres://apexes:apexes@localhost:5432/apexes";

async fn fixture_pool() -> PgPool {
    match std::env::var("APEXES_ATTRIBUTION_TEST_POSTGRES_URL") {
        Ok(url) => {
            let pool = PgPool::connect(&url).await.unwrap();
            let isolated:bool=sqlx::query_scalar("SELECT pg_catalog.inet_server_addr() IS NULL AND pg_catalog.current_setting('listen_addresses') = '' AND current_user = 'qualification' AND pg_catalog.current_database() = 'postgres'").fetch_one(&pool).await.unwrap();
            assert!(
                isolated,
                "override requires disposable socket-only qualification cluster"
            );
            pool
        }
        Err(std::env::VarError::NotPresent) => PgPool::connect(POSTGRES_URL).await.unwrap(),
        Err(e) => panic!("invalid database override: {e}"),
    }
}

fn opening() -> Amounts {
    Amounts::from([
        ("USDT".into(), dec!(100)),
        ("BTC".into(), dec!(1)),
        ("BNB".into(), dec!(1)),
    ])
}

fn allocations() -> StrategyAllocations {
    BTreeMap::from([
        (
            "alpha".into(),
            Amounts::from([
                ("USDT".into(), dec!(50)),
                ("BTC".into(), dec!(1)),
                ("BNB".into(), dec!(1)),
            ]),
        ),
        ("beta".into(), Amounts::from([("USDT".into(), dec!(50))])),
    ])
}

fn marks() -> Amounts {
    Amounts::from([
        ("USDT".into(), dec!(1)),
        ("BTC".into(), dec!(100)),
        ("BNB".into(), dec!(10)),
    ])
}

fn limits() -> PortfolioLimits {
    PortfolioLimits {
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
                    max_quantity: dec!(2.5),
                    weight: dec!(100),
                },
            ),
            (
                "BNB".into(),
                AssetExposureLimit {
                    max_quantity: dec!(2),
                    weight: dec!(10),
                },
            ),
        ]),
        max_weighted_exposure: dec!(260),
    }
}

fn request(order: Uuid, budget: Decimal, max_received: Decimal) -> StrategyReservation {
    StrategyReservation {
        order,
        spend_asset: "USDT".into(),
        receive_asset: "BTC".into(),
        budget: Amounts::from([("USDT".into(), budget)]),
        max_received,
    }
}

#[test]
fn genesis_rejects_unassigned_or_duplicated_inventory_and_missing_marks() {
    let mut invalid = allocations();
    invalid
        .get_mut("beta")
        .unwrap()
        .insert("BTC".into(), dec!(1));
    assert!(AccountCapitalState::new_orchestrated(opening(), limits(), invalid, marks()).is_err());
    let mut invalid = allocations();
    invalid.remove("beta");
    assert!(AccountCapitalState::new_orchestrated(opening(), limits(), invalid, marks()).is_err());
    let mut invalid = marks();
    invalid.remove("BNB");
    assert!(
        AccountCapitalState::new_orchestrated(opening(), limits(), allocations(), invalid).is_err()
    );
    let state =
        AccountCapitalState::new_orchestrated(opening(), limits(), allocations(), marks()).unwrap();
    assert_eq!(
        state.strategy_attribution("alpha").unwrap().reference_pnl,
        Decimal::ZERO
    );
    assert!(state.strategy_attribution("unknown").is_err());
    let review = state.attribution_review().unwrap();
    assert_eq!(review.opening, opening());
    assert_eq!(review.balances, opening());
    assert_eq!(review.reference_marks, marks());
    assert_eq!(review.reference_pnl, Decimal::ZERO);
    assert_eq!(review.strategies.len(), 2);
    assert!(
        AccountCapitalState::new(opening())
            .unwrap()
            .attribution_review()
            .is_err()
    );
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn strategy_isolation_fee_attribution_and_restart() {
    let store = AccountCapitalStore::new(fixture_pool().await)
        .await
        .unwrap();
    let account = Uuid::new_v4().to_string();
    store
        .initialize_orchestrated(&account, opening(), limits(), allocations(), marks())
        .await
        .unwrap();
    assert!(
        store
            .initialize_with_limits(&account, opening(), limits())
            .await
            .is_err()
    );
    let alpha = StrategyCapitalClient::bind(store.clone(), account.clone(), "alpha".into())
        .await
        .unwrap();
    let beta = StrategyCapitalClient::bind(store.clone(), account.clone(), "beta".into())
        .await
        .unwrap();
    assert!(
        StrategyCapitalClient::bind(store.clone(), account.clone(), "unknown".into())
            .await
            .is_err()
    );
    let order = Uuid::new_v4();
    let other = Uuid::new_v4();
    let mut buy = request(order, dec!(30), dec!(1));
    buy.budget.insert("BNB".into(), dec!(0.5));
    assert_eq!(
        alpha.reserve(Uuid::new_v4(), buy).await.unwrap(),
        CapitalOutcome::Applied
    );
    assert_eq!(
        beta.reserve(Uuid::new_v4(), request(other, dec!(51), dec!(0.1)))
            .await
            .unwrap(),
        CapitalOutcome::Refused
    );
    // The account has BNB, but beta does not own it.
    let mut wrong_fee_asset = request(other, dec!(20), dec!(0.1));
    wrong_fee_asset.budget.insert("BNB".into(), dec!(0.1));
    assert_eq!(
        beta.reserve(Uuid::new_v4(), wrong_fee_asset).await.unwrap(),
        CapitalOutcome::Refused
    );
    // Sufficient strategy cash, but combined pending exposure is excessive.
    assert_eq!(
        beta.reserve(Uuid::new_v4(), request(other, dec!(20), dec!(0.6)))
            .await
            .unwrap(),
        CapitalOutcome::Refused
    );
    assert_eq!(
        beta.request_cancel(Uuid::new_v4(), order).await.unwrap(),
        CapitalOutcome::Refused
    );
    let fill = CapitalCommand::Fill {
        order,
        strategy: "alpha".into(),
        execution: ExecutionDebit {
            fill_id: "venue/BTCUSDT/attribution".into(),
            spent: dec!(20),
            received: dec!(0.2),
            fees: Amounts::from([
                ("USDT".into(), dec!(1)),
                ("BTC".into(), dec!(0.01)),
                ("BNB".into(), dec!(0.1)),
            ]),
        },
    };
    for _ in 0..2 {
        assert_eq!(
            store.apply(&account, Uuid::new_v4(), &fill).await.unwrap(),
            CapitalOutcome::Applied
        );
    }
    let report = alpha.inspect().await.unwrap();
    assert_eq!(report.balances["BTC"], dec!(1.19));
    assert_eq!(report.balances["USDT"], dec!(29));
    assert_eq!(report.balances["BNB"], dec!(0.9));
    assert_eq!(report.available["USDT"], dec!(20));
    assert_eq!(report.reference_pnl, dec!(-3));
    assert_eq!(report.fills.len(), 1);
    assert_eq!(report.fees["BNB"], dec!(0.1));
    let untouched = beta.inspect().await.unwrap();
    assert_eq!(untouched.balances, untouched.opening);
    assert!(untouched.orders.is_empty());
    assert!(untouched.fills.is_empty());
    assert_eq!(untouched.reference_pnl, Decimal::ZERO);
    assert_eq!(
        alpha.request_cancel(Uuid::new_v4(), order).await.unwrap(),
        CapitalOutcome::Applied
    );
    assert_eq!(
        beta.reserve(Uuid::new_v4(), request(other, dec!(20), dec!(0.6)))
            .await
            .unwrap(),
        CapitalOutcome::Refused
    );
    assert_eq!(
        store
            .apply(
                &account,
                Uuid::new_v4(),
                &CapitalCommand::Terminal {
                    order,
                    strategy: "alpha".into(),
                    expected_fills: BTreeSet::from(["venue/BTCUSDT/attribution".into()]),
                }
            )
            .await
            .unwrap(),
        CapitalOutcome::Applied
    );
    assert_eq!(
        beta.reserve(Uuid::new_v4(), request(other, dec!(20), dec!(0.6)))
            .await
            .unwrap(),
        CapitalOutcome::Applied
    );
    let expected_alpha = alpha.inspect().await.unwrap();
    let expected_beta = beta.inspect().await.unwrap();
    let review = store.attribution_review(&account).await.unwrap();
    assert_eq!(review.strategies["alpha"], expected_alpha);
    assert_eq!(review.strategies["beta"], expected_beta);
    assert_eq!(review.reference_pnl, dec!(-3));
    assert_eq!(
        review.native_fees,
        Amounts::from([
            ("USDT".into(), dec!(1)),
            ("BTC".into(), dec!(0.01)),
            ("BNB".into(), dec!(0.1))
        ])
    );

    drop(alpha);
    drop(beta);
    drop(store);
    let restarted = AccountCapitalStore::new(fixture_pool().await)
        .await
        .unwrap();
    restarted
        .initialize_orchestrated(&account, opening(), limits(), allocations(), marks())
        .await
        .unwrap();
    let state = restarted.verify(&account).await.unwrap();
    assert_eq!(state.strategy_attribution("alpha").unwrap(), expected_alpha);
    assert_eq!(
        restarted.attribution_review(&account).await.unwrap(),
        review
    );
    assert_eq!(state.strategy_attribution("beta").unwrap(), expected_beta);
    assert_eq!(state.balances()["BTC"], dec!(1.19));
    assert_eq!(state.balances()["USDT"], dec!(79));
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn independent_clients_race_under_shared_portfolio_limit() {
    let store = AccountCapitalStore::new(fixture_pool().await)
        .await
        .unwrap();
    let independent = AccountCapitalStore::new(fixture_pool().await)
        .await
        .unwrap();
    let account = Uuid::new_v4().to_string();
    store
        .initialize_orchestrated(&account, opening(), limits(), allocations(), marks())
        .await
        .unwrap();
    let alpha = StrategyCapitalClient::bind(store.clone(), account.clone(), "alpha".into())
        .await
        .unwrap();
    let beta = StrategyCapitalClient::bind(independent, account.clone(), "beta".into())
        .await
        .unwrap();
    let (a, b) = tokio::join!(
        alpha.reserve(Uuid::new_v4(), request(Uuid::new_v4(), dec!(20), dec!(1))),
        beta.reserve(Uuid::new_v4(), request(Uuid::new_v4(), dec!(20), dec!(1)))
    );
    assert!(matches!(
        (a.unwrap(), b.unwrap()),
        (CapitalOutcome::Applied, CapitalOutcome::Refused)
            | (CapitalOutcome::Refused, CapitalOutcome::Applied)
    ));
    let state = store.verify(&account).await.unwrap();
    assert_eq!(state.reservations().len(), 1);
    assert_eq!(
        state.exposure().unwrap().unwrap().worst_case["BTC"],
        dec!(2)
    );
}
