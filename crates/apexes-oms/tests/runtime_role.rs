//! Positive least-privilege runtime-role qualification. The CI harness creates
//! and migrates a disposable dedicated schema with a separate owner login.
use apexes_core::{AssetClass, Order, OrderId, OrderStatus, OrderType, Side, Venue};
use apexes_oms::{
    OrderStore,
    account_capital::{AccountCapitalStore, Amounts},
};
use chrono::{Timelike, Utc};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use sqlx::PgPool;
use std::collections::BTreeMap;
use uuid::Uuid;

#[tokio::test]
#[ignore = "requires a separately provisioned restricted PostgreSQL runtime login"]
async fn restricted_runtime_role_accepts_oms_dml_without_ddl() {
    let Ok(url) = std::env::var("APEXES_POST_TRADE_RUNTIME_TEST_POSTGRES_URL") else {
        // The workspace-wide `--include-ignored` pass has no dedicated
        // restricted login; the qualification harness reruns this test with
        // the separately provisioned owner/runtime URLs.
        return;
    };
    let expected = OrderStore::inspect_connected_database(&url).await.unwrap();
    let store = OrderStore::new_runtime(&url, &expected).await.unwrap();
    let id = OrderId(Uuid::new_v4());
    // PostgreSQL TIMESTAMPTZ persists microseconds, not nanoseconds.
    let now = Utc::now();
    let now = now
        .with_nanosecond((now.nanosecond() / 1_000) * 1_000)
        .expect("microsecond-aligned timestamp");
    let order = Order {
        reduce_only: false,
        id,
        exchange_order_id: None,
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        asset_class: AssetClass::Spot,
        side: Side::Buy,
        order_type: OrderType::Limit,
        quantity: dec!(0.01),
        price: Some(dec!(50000)),
        stop_price: None,
        leverage: None,
        margin_mode: None,
        filled_quantity: dec!(0),
        status: OrderStatus::New,
        created_at: now,
        updated_at: now,
    };
    store.upsert_order(&order).await.unwrap();
    assert_eq!(store.get_order(id).await.unwrap(), Some(order));

    let pool = PgPool::connect(&url).await.unwrap();
    let capital = AccountCapitalStore::new_runtime(pool.clone())
        .await
        .unwrap();
    let balances: Amounts = BTreeMap::from([("USDT".to_string(), Decimal::new(100_000, 2))]);
    capital
        .initialize("runtime-role-account", balances)
        .await
        .unwrap();
    capital.verify("runtime-role-account").await.unwrap();
    assert!(
        sqlx::query("CREATE TABLE apexes_runtime_ddl_probe(id integer)")
            .execute(&pool)
            .await
            .is_err()
    );
    pool.close().await;
}

#[tokio::test]
#[ignore = "requires a separately provisioned restricted PostgreSQL runtime login"]
async fn restricted_runtime_role_refuses_missing_object_privilege() {
    let Ok(url) = std::env::var("APEXES_POST_TRADE_RUNTIME_TEST_POSTGRES_URL") else {
        // The workspace-wide `--include-ignored` pass has no dedicated
        // restricted login; the qualification harness reruns this test with
        // the separately provisioned owner/runtime URLs.
        return;
    };
    let expected = OrderStore::inspect_connected_database(&url).await.unwrap();
    assert!(OrderStore::new_runtime(&url, &expected).await.is_err());
}
