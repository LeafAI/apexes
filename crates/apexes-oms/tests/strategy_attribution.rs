use std::collections::{BTreeMap, BTreeSet};

use apexes_oms::account_capital::{
    AccountCapitalState, AccountCapitalStore, Amounts, CapitalOutcome, ExecutionDebit,
    StrategyAllocations, StrategyCapitalClient, StrategyReservation,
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
    let wrong_fee_order = Uuid::new_v4();
    let exposure_order = Uuid::new_v4();
    let final_order = Uuid::new_v4();
    let mut buy = request(order, dec!(30), dec!(1));
    buy.budget.insert("BNB".into(), dec!(0.5));
    let reservation_operation = alpha.reservation_operation_id(order);
    assert_eq!(
        alpha.reserve(buy.clone()).await.unwrap(),
        CapitalOutcome::Applied
    );
    assert_eq!(
        alpha.reserve(buy.clone()).await.unwrap(),
        CapitalOutcome::Applied
    );
    let mut changed_budget = buy;
    changed_budget.budget.insert("USDT".into(), dec!(31));
    assert!(alpha.reserve(changed_budget).await.is_err());
    assert_ne!(
        alpha.fill_batch_operation_id(
            order,
            &[ExecutionDebit {
                fill_id: "venue/BTCUSDT/attribution".into(),
                spent: dec!(1),
                received: dec!(0.1),
                fees: Amounts::new(),
            }]
        ),
        beta.fill_batch_operation_id(
            order,
            &[ExecutionDebit {
                fill_id: "venue/BTCUSDT/attribution".into(),
                spent: dec!(1),
                received: dec!(0.1),
                fees: Amounts::new(),
            }]
        )
    );
    assert_eq!(
        beta.reserve(request(other, dec!(51), dec!(0.1)))
            .await
            .unwrap(),
        CapitalOutcome::Refused
    );
    // The account has BNB, but beta does not own it.
    let mut wrong_fee_asset = request(wrong_fee_order, dec!(20), dec!(0.1));
    wrong_fee_asset.budget.insert("BNB".into(), dec!(0.1));
    assert_eq!(
        beta.reserve(wrong_fee_asset).await.unwrap(),
        CapitalOutcome::Refused
    );
    // Sufficient strategy cash, but combined pending exposure is excessive.
    assert_eq!(
        beta.reserve(request(exposure_order, dec!(20), dec!(0.6)))
            .await
            .unwrap(),
        CapitalOutcome::Refused
    );
    assert_eq!(
        beta.request_cancel(order).await.unwrap(),
        CapitalOutcome::Refused
    );
    let fills = vec![
        ExecutionDebit {
            fill_id: "venue/BTCUSDT/attribution-1".into(),
            spent: dec!(10),
            received: dec!(0.1),
            fees: Amounts::from([
                ("USDT".into(), dec!(0.5)),
                ("BTC".into(), dec!(0.005)),
                ("BNB".into(), dec!(0.05)),
            ]),
        },
        ExecutionDebit {
            fill_id: "venue/BTCUSDT/attribution-2".into(),
            spent: dec!(10),
            received: dec!(0.1),
            fees: Amounts::from([
                ("USDT".into(), dec!(0.5)),
                ("BTC".into(), dec!(0.005)),
                ("BNB".into(), dec!(0.05)),
            ]),
        },
    ];
    let fill_operation = alpha.fill_batch_operation_id(order, &fills);
    let reversed_fills = fills.iter().cloned().rev().collect::<Vec<_>>();
    assert_eq!(
        fill_operation,
        alpha.fill_batch_operation_id(order, &reversed_fills)
    );
    for _ in 0..2 {
        assert_eq!(
            alpha.record_fills(order, fills.clone()).await.unwrap(),
            CapitalOutcome::Applied
        );
    }
    let report = alpha.inspect().await.unwrap();
    assert_eq!(report.balances["BTC"], dec!(1.19));
    assert_eq!(report.balances["USDT"], dec!(29));
    assert_eq!(report.balances["BNB"], dec!(0.9));
    assert_eq!(report.available["USDT"], dec!(20));
    assert_eq!(report.reference_pnl, dec!(-3));
    assert_eq!(report.fills.len(), 2);
    assert_eq!(report.fees["BNB"], dec!(0.1));
    let untouched = beta.inspect().await.unwrap();
    assert_eq!(untouched.balances, untouched.opening);
    assert!(untouched.orders.is_empty());
    assert!(untouched.fills.is_empty());
    assert_eq!(untouched.reference_pnl, Decimal::ZERO);
    assert_eq!(
        alpha.request_cancel(order).await.unwrap(),
        CapitalOutcome::Applied
    );
    assert_eq!(
        beta.reserve(request(exposure_order, dec!(20), dec!(0.6)))
            .await
            .unwrap(),
        CapitalOutcome::Refused
    );
    let incomplete_fills = BTreeSet::new();
    assert_eq!(
        alpha
            .confirm_terminal(order, incomplete_fills)
            .await
            .unwrap(),
        CapitalOutcome::Refused
    );
    assert_eq!(alpha.inspect().await.unwrap().available["USDT"], dec!(20));
    let expected_fills = BTreeSet::from([
        "venue/BTCUSDT/attribution-1".into(),
        "venue/BTCUSDT/attribution-2".into(),
    ]);
    let terminal_operation = alpha.terminal_operation_id(order, &expected_fills);
    assert_eq!(
        alpha
            .confirm_terminal(order, expected_fills.clone())
            .await
            .unwrap(),
        CapitalOutcome::Applied
    );
    let settled = alpha.reservation(order).await.unwrap().unwrap();
    assert!(settled.terminal);
    assert!(settled.remaining.is_empty());
    assert_eq!(settled.fills, expected_fills);
    assert!(beta.reservation(order).await.unwrap().is_none());
    assert_eq!(
        beta.reserve(request(final_order, dec!(20), dec!(0.6)))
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
    let restarted_alpha =
        StrategyCapitalClient::bind(restarted.clone(), account.clone(), "alpha".into())
            .await
            .unwrap();
    assert_eq!(
        restarted_alpha.reservation_operation_id(order),
        reservation_operation
    );
    assert_eq!(
        restarted_alpha.fill_batch_operation_id(order, &fills),
        fill_operation
    );
    assert_eq!(
        restarted_alpha.terminal_operation_id(order, &expected_fills),
        terminal_operation
    );
    assert_eq!(
        restarted_alpha
            .record_fills(order, reversed_fills.clone())
            .await
            .unwrap(),
        CapitalOutcome::Applied
    );
    assert_eq!(
        restarted_alpha
            .confirm_terminal(order, expected_fills.clone())
            .await
            .unwrap(),
        CapitalOutcome::Applied
    );
    assert_eq!(restarted.verify(&account).await.unwrap(), state);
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
        alpha.reserve(request(Uuid::new_v4(), dec!(20), dec!(1))),
        beta.reserve(request(Uuid::new_v4(), dec!(20), dec!(1)))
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
