//! F02.02: managed fill journal, atomic reconciliation and delivery gate.
//! Uses independent PostgreSQL schemas on the test database only.
use apexes_core::registry::Registry;
use apexes_core::{AssetClass, OrderStatus, OrderType, Side, Venue};
use apexes_oms::{
    ExchangeFill, ExecutionGateway, KillSwitch, MockExecutionGateway, OmsError, OrderManager,
    OrderStore,
};
use apexes_strategy::{OrderIntent, OrderRouting};
use chrono::Utc;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use sqlx::PgPool;
use std::collections::HashMap;
use std::sync::Arc;
use uuid::Uuid;

const URL: &str = "postgres://apexes:apexes@localhost:5432/apexes";

struct Fixture {
    admin: PgPool,
    schema: String,
    url: String,
    gateway: Arc<MockExecutionGateway>,
    registry: Registry,
    health: Arc<KillSwitch>,
}

impl Fixture {
    async fn new() -> Self {
        let base_url = match std::env::var("APEXES_POST_TRADE_TEST_POSTGRES_URL") {
            Ok(url) => url,
            Err(std::env::VarError::NotPresent) => URL.into(),
            Err(error) => panic!("invalid private test database selection: {error}"),
        };
        let admin = PgPool::connect(&base_url).await.unwrap();
        if base_url != URL {
            let private: bool = sqlx::query_scalar("SELECT pg_catalog.inet_server_addr() IS NULL AND pg_catalog.current_setting('listen_addresses') = '' AND current_user = 'qualification' AND pg_catalog.current_database() = 'postgres'")
                .fetch_one(&admin).await.unwrap();
            assert!(
                private,
                "test override requires private socket-only qualification cluster"
            );
        }
        // Generated exclusively from a fixed prefix and UUID hex.
        let schema = format!("fill_test_{}", Uuid::new_v4().simple());
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
            .execute(&admin)
            .await
            .unwrap();
        let separator = if base_url.contains('?') { "&" } else { "?" };
        let url = format!("{base_url}{separator}options[search_path]={schema}");
        let registry = Registry::new();
        let gateway = Arc::new(MockExecutionGateway::new());
        registry
            .register::<Arc<dyn ExecutionGateway>, ()>((), gateway.clone())
            .unwrap();
        let health = Arc::new(KillSwitch::managed());
        Self {
            admin,
            schema,
            url,
            gateway,
            registry,
            health,
        }
    }

    async fn manager(&self) -> OrderManager {
        let mut store = OrderStore::new(&self.url).await.unwrap();
        store.bind_spot_inventory("fixture-owner").await.unwrap();
        let mut manager = OrderManager::new(store, &self.registry)
            .await
            .unwrap()
            .with_kill_switch(self.health.clone());
        manager.spot_inventory_fills().await.unwrap();
        self.health.begin_reconciliation();
        self.health.startup_ready();
        manager
    }

    async fn cleanup(self) {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "DROP SCHEMA {} CASCADE",
            self.schema
        )))
        .execute(&self.admin)
        .await
        .unwrap();
    }
}

fn intent() -> OrderIntent {
    OrderIntent {
        reduce_only: false,
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        asset_class: AssetClass::Spot,
        side: Side::Buy,
        order_type: OrderType::Market,
        quantity: dec!(3),
        price: None,
        stop_price: None,
        execution_algo: None,
        routing: OrderRouting::Fixed,
        leverage: None,
        margin_mode: None,
    }
}

fn fill(id: &str, quantity: Decimal, offset: i64) -> ExchangeFill {
    ExchangeFill {
        exchange_trade_id: id.into(),
        price: dec!(100),
        quantity,
        fee: dec!(0.01),
        fee_currency: Some("BTC".into()),
        filled_at: Utc::now() + chrono::Duration::seconds(offset),
    }
}

async fn submit(manager: &mut OrderManager) -> apexes_core::OrderId {
    manager
        .submit_order(intent(), &HashMap::new(), &HashMap::new())
        .await
        .unwrap()
}

async fn acknowledge(manager: &mut OrderManager, expected: usize) {
    let batch = manager.durable_fill_batch().await.unwrap();
    assert_eq!(batch.len(), expected);
    manager
        .acknowledge_fill_batch(&batch.iter().map(|f| f.id).collect::<Vec<_>>(), true)
        .await;
}

#[tokio::test]
#[ignore]
async fn managed_spot_sale_requires_durable_owned_free_inventory_and_no_working_order() {
    let fixture = Fixture::new().await;
    let mut manager = fixture.manager().await;
    fixture.gateway.set_spot_sell_inventory("BTC", dec!(10));
    let mut exit = intent();
    exit.side = Side::Sell;
    exit.quantity = dec!(1);
    // Caller-supplied position and a large account wallet do not prove ownership.
    let positions = HashMap::from([(
        "BTCUSDT".into(),
        apexes_strategy::Position {
            symbol: "BTCUSDT".into(),
            quantity: dec!(10),
            average_entry_price: dec!(100),
            leverage: None,
            margin_mode: None,
            allocated_margin: Decimal::ZERO,
        },
    )]);
    assert!(
        manager
            .submit_order(exit.clone(), &positions, &HashMap::new())
            .await
            .is_err()
    );
    let id = submit(&mut manager).await;
    fixture.gateway.set_exchange_state(id, OrderStatus::Filled);
    fixture
        .gateway
        .set_fills_for_order(id, vec![fill("1", dec!(3), 0)]);
    manager.reconcile().await.unwrap();
    assert!(
        manager
            .submit_order(exit.clone(), &positions, &HashMap::new())
            .await
            .is_err()
    );
    acknowledge(&mut manager, 1).await;
    exit.quantity = dec!(3);
    assert!(
        manager
            .submit_order(exit.clone(), &positions, &HashMap::new())
            .await
            .is_err()
    ); // base fee
    exit.quantity = dec!(2);
    let accepted = manager
        .submit_order(exit.clone(), &positions, &HashMap::new())
        .await
        .unwrap();
    assert!(
        manager
            .submit_order(exit.clone(), &positions, &HashMap::new())
            .await
            .is_err()
    ); // pending sell
    manager.cancel_order(accepted).await.unwrap();
    fixture.gateway.set_spot_sell_inventory("BTC", dec!(1));
    assert!(
        manager
            .submit_order(exit.clone(), &positions, &HashMap::new())
            .await
            .is_err()
    );
    assert!(fixture.health.is_engaged());
    fixture.gateway.set_spot_sell_inventory("BTC", dec!(10));
    assert!(
        manager
            .submit_order(exit.clone(), &positions, &HashMap::new())
            .await
            .is_err()
    );
    assert!(manager.submit_flatten_order(exit).await.is_err());
    drop(manager);
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore]
async fn durable_reservation_restores_after_manager_restart_and_releases_on_terminal() {
    let fixture = Fixture::new().await;
    let mut manager = fixture.manager().await;
    let id = submit(&mut manager).await;
    drop(manager);
    let mut restarted = fixture.manager().await;
    let mut other = intent();
    other.symbol = "ETHUSDT".into();
    assert!(
        restarted
            .submit_child_order(other.clone())
            .await
            .unwrap_err()
            .to_string()
            .contains("reserved or awaiting receipt")
    );
    restarted.cancel_order(id).await.unwrap();
    assert!(restarted.submit_child_order(other).await.is_ok());
    let pool = PgPool::connect(&fixture.url).await.unwrap();
    let evidence: (String,String,Decimal,bool,Option<Decimal>) = sqlx::query_as("SELECT reserved_spend_asset,reserved_receipt_asset,reserved_amount,reservation_breached,reserved_market_buy_cap FROM orders WHERE id=$1")
        .bind(id.0).fetch_one(&pool).await.unwrap();
    assert_eq!(
        evidence,
        (
            "USDT".into(),
            "BTC".into(),
            dec!(303),
            false,
            Some(dec!(100))
        )
    );
    drop(restarted);
    pool.close().await;
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore]
async fn actual_spend_including_quote_fee_breaches_budget_without_losing_fill() {
    let fixture = Fixture::new().await;
    let mut manager = fixture.manager().await;
    let id = submit(&mut manager).await;
    let mut execution = fill("1", dec!(3), 0);
    // A fee-only breach at the capped execution price, independent of a price breach.
    execution.price = dec!(100);
    execution.fee = dec!(3.01);
    execution.fee_currency = Some("USDT".into());
    fixture.gateway.set_exchange_state(id, OrderStatus::Filled);
    fixture.gateway.set_fills_for_order(id, vec![execution]);
    manager.reconcile().await.unwrap();
    assert!(fixture.health.is_engaged());
    assert!(!manager.open_orders().contains_key(&id));
    acknowledge(&mut manager, 1).await;
    let pool = PgPool::connect(&fixture.url).await.unwrap();
    let breached: bool = sqlx::query_scalar("SELECT reservation_breached FROM orders WHERE id=$1")
        .bind(id.0)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(breached);
    let store = OrderStore::new(&fixture.url).await.unwrap();
    assert_eq!(store.get_fills_for_order(id).await.unwrap().len(), 1);
    drop(store);
    drop(manager);
    let mut store = OrderStore::new(&fixture.url).await.unwrap();
    store.bind_spot_inventory("fixture-owner").await.unwrap();
    let mut restarted = OrderManager::new(store, &fixture.registry).await.unwrap();
    assert!(restarted.spot_inventory_fills().await.is_err());
    assert!(matches!(
        restarted.submit_child_order(intent()).await,
        Err(OmsError::TradingHalted { .. })
    ));
    drop(restarted);
    pool.close().await;
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore]
async fn bounded_ioc_partial_expiry_releases_capital_after_delivery() {
    let fixture = Fixture::new().await;
    let mut manager = fixture.manager().await;
    let id = submit(&mut manager).await;
    let mut execution = fill("1", dec!(1), 0);
    execution.price = dec!(99);
    fixture
        .gateway
        .set_exchange_state(id, OrderStatus::Cancelled);
    fixture.gateway.set_fills_for_order(id, vec![execution]);
    manager.reconcile().await.unwrap();
    assert!(!manager.open_orders().contains_key(&id));
    assert!(!fixture.health.is_engaged());
    let mut other = intent();
    other.symbol = "ETHUSDT".into();
    assert!(manager.submit_child_order(other.clone()).await.is_err());
    acknowledge(&mut manager, 1).await;
    assert!(manager.submit_child_order(other).await.is_ok());
    drop(manager);
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore]
async fn fill_above_cap_latches_breach_even_when_total_spend_is_under_budget() {
    let fixture = Fixture::new().await;
    let mut manager = fixture.manager().await;
    let id = submit(&mut manager).await;
    let mut execution = fill("1", dec!(1), 0);
    execution.price = dec!(100.01);
    fixture
        .gateway
        .set_exchange_state(id, OrderStatus::Cancelled);
    fixture.gateway.set_fills_for_order(id, vec![execution]);
    manager.reconcile().await.unwrap();
    assert!(fixture.health.is_engaged());
    acknowledge(&mut manager, 1).await;
    let pool = PgPool::connect(&fixture.url).await.unwrap();
    let evidence: (Decimal, bool) = sqlx::query_as(
        "SELECT reserved_market_buy_cap,reservation_breached FROM orders WHERE id=$1",
    )
    .bind(id.0)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(evidence, (dec!(100), true));
    let store = OrderStore::new(&fixture.url).await.unwrap();
    assert_eq!(store.get_fills_for_order(id).await.unwrap().len(), 1);
    drop(store);
    drop(manager);
    pool.close().await;
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore]
async fn parent_budget_reuses_unspent_child_reservation_after_partial_cancel() {
    let fixture = Fixture::new().await;
    let mut manager = fixture.manager().await;
    let parent = Uuid::new_v4();
    fixture.gateway.set_spot_free_quote(dec!(302));
    assert!(manager.reserve_ems_parent(parent, intent()).await.is_err());
    fixture.gateway.set_spot_free_quote(dec!(1000));
    manager.reserve_ems_parent(parent, intent()).await.unwrap();
    let mut other = intent();
    other.symbol = "ETHUSDT".into();
    assert!(
        manager
            .reserve_ems_parent(Uuid::new_v4(), other.clone())
            .await
            .unwrap_err()
            .to_string()
            .contains("EMS parent")
    );
    assert!(
        manager
            .submit_child_order(other.clone())
            .await
            .unwrap_err()
            .to_string()
            .contains("EMS parent")
    );
    let mut child = intent();
    child.quantity = dec!(1);
    let mut rejected_child = child.clone();
    rejected_child.quantity = dec!(0.5);
    fixture
        .gateway
        .program_next_submit_outcome(apexes_oms::GatewayOutcome::Rejected {
            reason: "definite local refusal".into(),
        });
    assert!(
        manager
            .submit_allocated_child(parent, rejected_child)
            .await
            .is_err()
    );
    manager
        .verify_ems_parent(parent, "BTCUSDT", Side::Buy, dec!(3), Decimal::ZERO)
        .await
        .unwrap();
    let id = manager
        .submit_allocated_child(parent, child.clone())
        .await
        .unwrap();
    let mut partial = fill("parent-partial", dec!(0.4), 0);
    partial.fee = dec!(0.004);
    partial.fee_currency = Some("USDT".into());
    fixture
        .gateway
        .set_exchange_state(id, OrderStatus::PartiallyFilled);
    fixture.gateway.set_fills_for_order(id, vec![partial]);
    manager.cancel_order(id).await.unwrap();
    // Simulate a crash after the terminal order write but before settlement.
    // Startup migration must settle the still-marked terminal reservation once.
    let recovery_pool = PgPool::connect(&fixture.url).await.unwrap();
    sqlx::query(
        "UPDATE spot_parent_allocations SET allocated_amount=reserved_amount
         FROM orders WHERE spot_parent_allocations.id=orders.parent_allocation_id AND orders.id=$1",
    )
    .bind(id.0)
    .execute(&recovery_pool)
    .await
    .unwrap();
    sqlx::query(
        "UPDATE orders SET parent_budget_settled=FALSE,parent_consumed_quantity=NULL,
         parent_consumed_amount=NULL,parent_consumed_discount_amount=NULL WHERE id=$1",
    )
    .bind(id.0)
    .execute(&recovery_pool)
    .await
    .unwrap();
    recovery_pool.close().await;
    drop(manager);
    let mut manager = fixture.manager().await;
    let settled: Decimal =
        sqlx::query_scalar("SELECT allocated_amount FROM spot_parent_allocations WHERE id=$1")
            .bind(parent)
            .fetch_one(&PgPool::connect(&fixture.url).await.unwrap())
            .await
            .unwrap();
    assert_eq!(settled, dec!(40.004));
    // Terminal settlement keeps actual spend but releases unused reservation.
    manager
        .verify_ems_parent(parent, "BTCUSDT", Side::Buy, dec!(3), dec!(1))
        .await
        .unwrap();
    assert!(
        manager
            .verify_ems_parent(parent, "BTCUSDT", Side::Buy, dec!(3), dec!(0))
            .await
            .is_err()
    );
    assert!(
        manager
            .submit_allocated_child(Uuid::new_v4(), child.clone())
            .await
            .is_err()
    );
    fixture.gateway.set_spot_commission(dec!(0.06), None);
    child.quantity = dec!(2);
    child.order_type = apexes_core::OrderType::Limit;
    child.price = Some(dec!(125));
    assert!(
        manager
            .submit_allocated_child(parent, child.clone())
            .await
            .unwrap_err()
            .to_string()
            .contains("parent allocation")
    );
    fixture.gateway.set_spot_commission(dec!(0.05), None);
    let second = manager.submit_allocated_child(parent, child).await.unwrap();
    let pool = PgPool::connect(&fixture.url).await.unwrap();
    let allocation:(Decimal,Decimal,Decimal) = sqlx::query_as("SELECT budget,allocated_amount,allocated_quantity FROM spot_parent_allocations WHERE id=$1")
        .bind(parent).fetch_one(&pool).await.unwrap();
    assert_eq!(allocation, (dec!(303), dec!(302.504), dec!(3)));
    let link: Uuid = sqlx::query_scalar("SELECT parent_allocation_id FROM orders WHERE id=$1")
        .bind(second.0)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(link, parent);
    manager.release_ems_parent(parent).await.unwrap();
    assert!(manager.submit_child_order(other.clone()).await.is_err());
    manager.cancel_order(second).await.unwrap();
    assert!(manager.submit_child_order(other).await.is_ok());
    drop(manager);
    pool.close().await;
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore]
async fn third_asset_parent_budget_tracks_child_fee_reservations_durably() {
    let fixture = Fixture::new().await;
    let mut manager = fixture.manager().await;
    let parent = Uuid::new_v4();
    fixture
        .gateway
        .set_spot_commission(dec!(0.002), Some("BNB"));
    fixture.gateway.set_spot_discounted_rate(dec!(0.0015));
    fixture
        .gateway
        .set_spot_discount_balance(dec!(1), dec!(300), Utc::now());
    manager.reserve_ems_parent(parent, intent()).await.unwrap();

    let child = intent();
    fixture
        .gateway
        .set_spot_commission(dec!(0.003), Some("BNB"));
    fixture.gateway.set_spot_discounted_rate(dec!(0.002));
    fixture
        .gateway
        .set_spot_discount_balance(dec!(1), dec!(300), Utc::now());
    assert!(
        manager
            .submit_allocated_child(parent, child.clone())
            .await
            .unwrap_err()
            .to_string()
            .contains("parent allocation")
    );

    fixture
        .gateway
        .set_spot_commission(dec!(0.002), Some("BNB"));
    fixture.gateway.set_spot_discounted_rate(dec!(0.0015));
    fixture
        .gateway
        .set_spot_discount_balance(dec!(1), dec!(300), Utc::now());
    let id = manager
        .submit_allocated_child(parent, child.clone())
        .await
        .unwrap();
    let pool = PgPool::connect(&fixture.url).await.unwrap();
    let allocation: (Decimal, Decimal, Decimal, chrono::DateTime<Utc>) = sqlx::query_as(
        "SELECT discount_budget,allocated_discount_amount,discount_price,discount_at FROM spot_parent_allocations WHERE id=$1",
    ).bind(parent).fetch_one(&pool).await.unwrap();
    assert_eq!(allocation.0, dec!(0.0015));
    assert_eq!(allocation.1, dec!(0.0015));
    assert_eq!(allocation.2, dec!(300));
    assert!(allocation.3 <= Utc::now());
    manager
        .verify_ems_parent(parent, "BTCUSDT", Side::Buy, dec!(3), dec!(3))
        .await
        .unwrap();
    manager.cancel_order(id).await.unwrap();
    let released: Decimal = sqlx::query_scalar(
        "SELECT allocated_discount_amount FROM spot_parent_allocations WHERE id=$1",
    )
    .bind(parent)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(released, Decimal::ZERO);
    manager.release_ems_parent(parent).await.unwrap();
    drop(manager);
    pool.close().await;
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore]
async fn orphan_parent_reservation_survives_restart_and_missing_parent_refuses_dispatch() {
    let fixture = Fixture::new().await;
    let mut manager = fixture.manager().await;
    let parent = Uuid::new_v4();
    manager.reserve_ems_parent(parent, intent()).await.unwrap();
    // Simulate a crash before the EMS scheduling row is written.
    drop(manager);
    let mut restarted = fixture.manager().await;
    assert!(
        restarted
            .submit_child_order(intent())
            .await
            .unwrap_err()
            .to_string()
            .contains("EMS parent")
    );
    assert!(
        restarted
            .submit_allocated_child(Uuid::new_v4(), intent())
            .await
            .is_err()
    );
    let pool = PgPool::connect(&fixture.url).await.unwrap();
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM orders")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(count, 0);
    drop(restarted);
    pool.close().await;
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore]
async fn commission_rate_drives_buy_reservation_and_is_persisted() {
    let fixture = Fixture::new().await;
    let mut manager = fixture.manager().await;
    fixture.gateway.set_spot_free_quote(dec!(305));
    fixture.gateway.set_spot_commission(dec!(0.02), None);
    assert!(
        manager
            .submit_child_order(intent())
            .await
            .unwrap_err()
            .to_string()
            .contains("insufficient")
    );
    fixture.gateway.set_spot_commission(dec!(-0.01), None);
    assert!(
        manager
            .submit_child_order(intent())
            .await
            .unwrap_err()
            .to_string()
            .contains("commission evidence")
    );
    fixture
        .gateway
        .set_spot_commission(dec!(0.002), Some("BNB"));
    fixture
        .gateway
        .set_spot_discount_balance(dec!(1), dec!(300), Utc::now());
    let id = submit(&mut manager).await;
    let pool = PgPool::connect(&fixture.url).await.unwrap();
    let evidence: (Decimal,Decimal,chrono::DateTime<Utc>,String,Decimal,Decimal,chrono::DateTime<Utc>) = sqlx::query_as(
        "SELECT reserved_amount,reserved_commission_rate,reserved_commission_at,reserved_discount_asset,reserved_discount_amount,reserved_discount_price,reserved_discount_at FROM orders WHERE id=$1")
        .bind(id.0).fetch_one(&pool).await.unwrap();
    assert_eq!(evidence.0, dec!(300.6));
    assert_eq!(evidence.1, dec!(0.002));
    assert!(evidence.2 <= Utc::now());
    assert_eq!(evidence.3, "BNB");
    assert_eq!(evidence.4, dec!(0.002));
    assert_eq!(evidence.5, dec!(300));
    assert!(evidence.6 <= Utc::now());
    drop(manager);
    pool.close().await;
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore]
async fn third_asset_fee_reservation_is_fresh_conservative_and_persisted() {
    let fixture = Fixture::new().await;
    let mut manager = fixture.manager().await;
    fixture
        .gateway
        .set_spot_commission(dec!(0.002), Some("BNB"));
    fixture
        .gateway
        .set_spot_discount_balance(dec!(0.001), dec!(300), Utc::now());
    assert!(
        manager
            .submit_child_order(intent())
            .await
            .unwrap_err()
            .to_string()
            .contains("insufficient free third-asset")
    );
    fixture.gateway.set_spot_discount_balance(
        dec!(1),
        dec!(300),
        Utc::now() - chrono::Duration::seconds(6),
    );
    assert!(
        manager
            .submit_child_order(intent())
            .await
            .unwrap_err()
            .to_string()
            .contains("stale third-asset")
    );
    fixture.gateway.set_spot_discounted_rate(dec!(0.0015));
    fixture
        .gateway
        .set_spot_discount_balance(dec!(1), dec!(300), Utc::now());
    let id = submit(&mut manager).await;
    let pool = PgPool::connect(&fixture.url).await.unwrap();
    let evidence: (Decimal, Decimal, Decimal) = sqlx::query_as(
        "SELECT reserved_amount,reserved_discount_amount,reserved_discount_price FROM orders WHERE id=$1",
    ).bind(id.0).fetch_one(&pool).await.unwrap();
    assert_eq!(evidence, (dec!(300.6), dec!(0.0015), dec!(300)));
    drop(manager);
    let mut restarted = fixture.manager().await;
    let mut exact = fill("bnb-exact", dec!(3), 0);
    exact.fee = dec!(0.0015);
    exact.fee_currency = Some("BNB".into());
    fixture.gateway.set_exchange_state(id, OrderStatus::Filled);
    fixture.gateway.set_fills_for_order(id, vec![exact]);
    restarted.reconcile().await.unwrap();
    let breached: bool = sqlx::query_scalar("SELECT reservation_breached FROM orders WHERE id=$1")
        .bind(id.0)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(!breached);
    drop(restarted);
    pool.close().await;
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore]
async fn third_asset_sell_fee_requires_and_reserves_maker_execution_price_cap() {
    let fixture = Fixture::new().await;
    let mut manager = fixture.manager().await;
    fixture
        .gateway
        .set_spot_commission(dec!(0.002), Some("BNB"));
    fixture
        .gateway
        .set_spot_discount_balance(dec!(1), dec!(300), Utc::now());
    fixture.gateway.set_spot_sell_inventory("BTC", dec!(10));
    let mut sell = intent();
    sell.side = Side::Sell;
    assert!(
        manager
            .submit_child_order(sell.clone())
            .await
            .unwrap_err()
            .to_string()
            .contains("post-only LimitMaker maximum execution-price bound")
    );
    // An ordinary LIMIT sell has a minimum execution price, not a maximum.
    sell.order_type = OrderType::Limit;
    sell.price = Some(dec!(110));
    assert!(manager.submit_child_order(sell.clone()).await.is_err());

    // Seed strategy-owned BTC from an authoritative buy fill, then require
    // the post-only price itself to bound the possible third-asset fee.
    fixture.gateway.set_spot_discounted_rate(dec!(0.0015));
    let bought = submit(&mut manager).await;
    fixture
        .gateway
        .set_exchange_state(bought, OrderStatus::Filled);
    let mut seed = fill("maker-seed", dec!(3), 0);
    seed.fee = dec!(0.001);
    seed.fee_currency = Some("BNB".into());
    fixture.gateway.set_fills_for_order(bought, vec![seed]);
    manager.reconcile().await.unwrap();
    acknowledge(&mut manager, 1).await;

    sell.order_type = OrderType::LimitMaker;
    sell.quantity = dec!(2);
    let sold = manager.submit_child_order(sell).await.unwrap();
    let pool = PgPool::connect(&fixture.url).await.unwrap();
    let reservation: (String, Decimal, Decimal, Decimal) = sqlx::query_as(
        "SELECT order_type,price,reserved_reference_price,reserved_discount_amount FROM orders WHERE id=$1",
    )
    .bind(sold.0)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        reservation,
        ("LimitMaker".into(), dec!(110), dec!(110), dec!(0.0011))
    );
    let mut exact_cap_fill = fill("maker-exact-cap", dec!(2), 0);
    exact_cap_fill.price = dec!(110);
    exact_cap_fill.fee = dec!(0.001);
    exact_cap_fill.fee_currency = Some("BNB".into());
    fixture
        .gateway
        .set_exchange_state(sold, OrderStatus::Filled);
    fixture
        .gateway
        .set_fills_for_order(sold, vec![exact_cap_fill]);
    manager.reconcile().await.unwrap();
    let exact_cap_breach: bool =
        sqlx::query_scalar("SELECT reservation_breached FROM orders WHERE id=$1")
            .bind(sold.0)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(!exact_cap_breach);
    drop(manager);
    pool.close().await;
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore]
async fn limit_maker_sell_fill_above_price_cap_latches_durable_reservation_breach() {
    let fixture = Fixture::new().await;
    let mut manager = fixture.manager().await;
    fixture
        .gateway
        .set_spot_commission(dec!(0.002), Some("BNB"));
    fixture.gateway.set_spot_discounted_rate(dec!(0.0015));
    fixture
        .gateway
        .set_spot_discount_balance(dec!(1), dec!(300), Utc::now());
    fixture.gateway.set_spot_sell_inventory("BTC", dec!(10));

    let bought = submit(&mut manager).await;
    fixture
        .gateway
        .set_exchange_state(bought, OrderStatus::Filled);
    let mut seed = fill("cap-seed", dec!(3), 0);
    seed.fee = dec!(0.001);
    seed.fee_currency = Some("BNB".into());
    fixture.gateway.set_fills_for_order(bought, vec![seed]);
    manager.reconcile().await.unwrap();
    acknowledge(&mut manager, 1).await;

    let mut sell = intent();
    sell.side = Side::Sell;
    sell.order_type = OrderType::LimitMaker;
    sell.quantity = dec!(2);
    sell.price = Some(dec!(110));
    let id = manager.submit_child_order(sell).await.unwrap();
    let mut execution = fill("cap-overrun", dec!(2), 0);
    execution.price = dec!(110.01);
    execution.fee = dec!(0.001);
    execution.fee_currency = Some("BNB".into());
    fixture.gateway.set_exchange_state(id, OrderStatus::Filled);
    fixture.gateway.set_fills_for_order(id, vec![execution]);
    manager.reconcile().await.unwrap();

    let pool = PgPool::connect(&fixture.url).await.unwrap();
    let breached: bool = sqlx::query_scalar("SELECT reservation_breached FROM orders WHERE id=$1")
        .bind(id.0)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(breached);
    assert!(fixture.health.is_engaged());
    drop(manager);
    pool.close().await;
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore]
async fn third_asset_fee_overrun_latches_durable_reservation_breach() {
    let fixture = Fixture::new().await;
    let mut manager = fixture.manager().await;
    fixture
        .gateway
        .set_spot_commission(dec!(0.002), Some("BNB"));
    fixture
        .gateway
        .set_spot_discount_balance(dec!(1), dec!(300), Utc::now());
    let id = submit(&mut manager).await;
    let mut execution = fill("bnb-overrun", dec!(3), 0);
    execution.fee = dec!(0.0021);
    execution.fee_currency = Some("BNB".into());
    fixture.gateway.set_exchange_state(id, OrderStatus::Filled);
    fixture.gateway.set_fills_for_order(id, vec![execution]);
    manager.reconcile().await.unwrap();
    let pool = PgPool::connect(&fixture.url).await.unwrap();
    let breached: bool = sqlx::query_scalar("SELECT reservation_breached FROM orders WHERE id=$1")
        .bind(id.0)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(breached);
    drop(manager);
    pool.close().await;
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore]
async fn third_asset_fee_currency_mismatch_latches_durable_reservation_breach() {
    let fixture = Fixture::new().await;
    let mut manager = fixture.manager().await;
    fixture
        .gateway
        .set_spot_commission(dec!(0.002), Some("BNB"));
    fixture
        .gateway
        .set_spot_discount_balance(dec!(1), dec!(300), Utc::now());
    let id = submit(&mut manager).await;
    let mut execution = fill("bnb-wrong-currency", dec!(3), 0);
    execution.fee = dec!(0.001);
    execution.fee_currency = Some("USDT".into());
    fixture.gateway.set_exchange_state(id, OrderStatus::Filled);
    fixture.gateway.set_fills_for_order(id, vec![execution]);
    manager.reconcile().await.unwrap();
    let pool = PgPool::connect(&fixture.url).await.unwrap();
    let breached: bool = sqlx::query_scalar("SELECT reservation_breached FROM orders WHERE id=$1")
        .bind(id.0)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(breached);
    drop(manager);
    pool.close().await;
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore]
async fn possible_discount_asset_is_exclusive_across_restart_and_released_at_terminal() {
    let fixture = Fixture::new().await;
    let mut manager = fixture.manager().await;
    let mut eth = intent();
    eth.symbol = "ETHUSDT".into();
    let eth_id = manager.submit_child_order(eth.clone()).await.unwrap();
    let mut execution = fill("1", dec!(3), 0);
    execution.fee_currency = Some("ETH".into());
    fixture
        .gateway
        .set_exchange_state(eth_id, OrderStatus::Filled);
    fixture.gateway.set_fills_for_order(eth_id, vec![execution]);
    manager.reconcile().await.unwrap();
    acknowledge(&mut manager, 1).await;
    fixture
        .gateway
        .set_spot_commission(dec!(0.002), Some("BNB"));
    fixture
        .gateway
        .set_spot_discount_balance(dec!(1), dec!(300), Utc::now());
    let id = submit(&mut manager).await;
    drop(manager);
    let mut restarted = fixture.manager().await;
    eth.side = Side::Buy;
    eth.quantity = dec!(1);
    assert!(
        restarted
            .submit_child_order(eth.clone())
            .await
            .unwrap_err()
            .to_string()
            .contains("reserved or awaiting receipt")
    );
    restarted.cancel_order(id).await.unwrap();
    fixture
        .gateway
        .set_spot_discount_balance(dec!(1), dec!(300), Utc::now());
    assert!(restarted.submit_child_order(eth).await.is_ok());
    drop(restarted);
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore]
async fn possible_base_discount_fee_cannot_consume_unowned_inventory() {
    let fixture = Fixture::new().await;
    let mut manager = fixture.manager().await;
    let mut bnb = intent();
    bnb.symbol = "BNBUSDT".into();
    let id = manager.submit_child_order(bnb.clone()).await.unwrap();
    let mut execution = fill("1", dec!(3), 0);
    execution.fee_currency = Some("BNB".into());
    fixture.gateway.set_exchange_state(id, OrderStatus::Filled);
    fixture.gateway.set_fills_for_order(id, vec![execution]);
    manager.reconcile().await.unwrap();
    acknowledge(&mut manager, 1).await;
    fixture.gateway.set_spot_sell_inventory("BNB", dec!(2.99));
    fixture.gateway.set_spot_commission(dec!(0.02), Some("BNB"));
    bnb.side = Side::Sell;
    bnb.quantity = dec!(2.99);
    assert!(
        manager
            .submit_child_order(bnb.clone())
            .await
            .unwrap_err()
            .to_string()
            .contains("possible base fee")
    );
    bnb.quantity = dec!(2.9);
    let id = manager.submit_child_order(bnb).await.unwrap();
    let pool = PgPool::connect(&fixture.url).await.unwrap();
    let amount: Decimal = sqlx::query_scalar("SELECT reserved_amount FROM orders WHERE id=$1")
        .bind(id.0)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(amount, dec!(2.958));
    drop(manager);
    pool.close().await;
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore]
async fn shared_quote_reservation_survives_partial_fill_until_terminal_reconciliation() {
    let fixture = Fixture::new().await;
    let mut manager = fixture.manager().await;
    fixture.gateway.set_spot_free_quote(dec!(302));
    assert!(
        manager
            .submit_order(intent(), &HashMap::new(), &HashMap::new())
            .await
            .is_err()
    );
    assert!(manager.open_orders().is_empty());
    fixture.gateway.set_spot_free_quote(dec!(1000));
    let first = submit(&mut manager).await;
    let mut other = intent();
    other.symbol = "ETHUSDT".into();
    let error = manager.submit_child_order(other.clone()).await.unwrap_err();
    assert!(error.to_string().contains("reserved"));
    fixture
        .gateway
        .set_exchange_state(first, OrderStatus::PartiallyFilled);
    fixture
        .gateway
        .set_fills_for_order(first, vec![fill("1", dec!(1), 0)]);
    manager.reconcile().await.unwrap();
    acknowledge(&mut manager, 1).await;
    assert!(
        manager
            .submit_child_order(other.clone())
            .await
            .unwrap_err()
            .to_string()
            .contains("reserved")
    );
    manager.cancel_order(first).await.unwrap();
    assert!(!manager.open_orders().contains_key(&first));
    let second = manager.submit_child_order(other).await.unwrap();
    assert!(manager.open_orders().contains_key(&second));
    drop(manager);
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore]
async fn managed_buy_risk_uses_durable_position_and_fresh_notional_without_caller_snapshot() {
    let fixture = Fixture::new().await;
    let checker = apexes_risk::CompositeRiskChecker::new().with_pre_trade_check(Box::new(
        apexes_risk::LimitChecker::new(apexes_risk::RiskLimits {
            max_position_per_symbol: Some(dec!(4)),
            max_order_notional: Some(dec!(350)),
            ..Default::default()
        }),
    ));
    fixture
        .registry
        .register::<Arc<apexes_risk::CompositeRiskChecker>, ()>((), Arc::new(checker))
        .unwrap();
    let mut manager = fixture.manager().await;
    let mut too_large = intent();
    too_large.quantity = dec!(3.6);
    assert!(matches!(
        manager.submit_child_order(too_large).await,
        Err(OmsError::RiskCheckFailed { .. })
    ));
    let id = submit(&mut manager).await;
    fixture.gateway.set_exchange_state(id, OrderStatus::Filled);
    fixture
        .gateway
        .set_fills_for_order(id, vec![fill("1", dec!(3), 0)]);
    manager.reconcile().await.unwrap();
    acknowledge(&mut manager, 1).await;
    let mut next = intent();
    next.quantity = dec!(2);
    assert!(matches!(
        manager.submit_child_order(next).await,
        Err(OmsError::RiskCheckFailed { .. })
    ));
    assert!(manager.open_orders().is_empty());
    drop(manager);
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore]
async fn repeated_partial_and_cancel_deliver_each_execution_once() {
    let fixture = Fixture::new().await;
    let mut manager = fixture.manager().await;
    let id = submit(&mut manager).await;
    let first = fill("1", dec!(1), 0);
    let second = fill("2", dec!(1), 1);
    let third = fill("3", dec!(0.5), 2);
    fixture
        .gateway
        .set_exchange_state(id, OrderStatus::PartiallyFilled);
    fixture.gateway.set_fills_for_order(id, vec![first.clone()]);
    manager.reconcile().await.unwrap();
    assert!(matches!(
        manager
            .submit_order(intent(), &HashMap::new(), &HashMap::new())
            .await,
        Err(OmsError::TradingHalted { .. })
    ));
    acknowledge(&mut manager, 1).await;
    assert!(manager.durable_fill_batch().await.unwrap().is_empty());

    fixture
        .gateway
        .set_fills_for_order(id, vec![second.clone(), first.clone()]);
    manager.reconcile().await.unwrap();
    assert_eq!(manager.open_orders()[&id].filled_quantity, dec!(2));
    acknowledge(&mut manager, 1).await;
    // An old NEW push must not regress the authoritative partial state.
    manager
        .apply_exchange_update(id, None, OrderStatus::New)
        .await
        .unwrap();
    assert_eq!(
        manager.open_orders()[&id].status,
        OrderStatus::PartiallyFilled
    );
    assert!(manager.durable_fill_batch().await.unwrap().is_empty());

    fixture
        .gateway
        .set_fills_for_order(id, vec![first, second, third]);
    // Cancel returns no fill payload to its caller; the durable journal
    // still delivers the execution that raced with cancellation.
    manager.cancel_order(id).await.unwrap();
    assert!(!manager.open_orders().contains_key(&id));
    acknowledge(&mut manager, 1).await;
    assert!(manager.durable_fill_batch().await.unwrap().is_empty());
    let store = OrderStore::new(&fixture.url).await.unwrap();
    let order = store.get_order(id).await.unwrap().unwrap();
    assert_eq!(order.status, OrderStatus::Cancelled);
    assert_eq!(order.filled_quantity, dec!(2.5));
    assert_eq!(store.get_fills_for_order(id).await.unwrap().len(), 3);
    assert!(!fixture.health.is_engaged());
    drop(manager);
    drop(store);
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore]
async fn contradictory_trade_rolls_back_entire_update_and_latches_fault() {
    let fixture = Fixture::new().await;
    let mut manager = fixture.manager().await;
    let id = submit(&mut manager).await;
    let first = fill("1", dec!(1), 0);
    fixture
        .gateway
        .set_exchange_state(id, OrderStatus::PartiallyFilled);
    fixture.gateway.set_fills_for_order(id, vec![first.clone()]);
    manager.reconcile().await.unwrap();
    acknowledge(&mut manager, 1).await;
    let mut conflicting = first;
    conflicting.price = dec!(200);
    fixture
        .gateway
        .set_fills_for_order(id, vec![fill("2", dec!(1), 1), conflicting]);
    assert!(manager.reconcile().await.is_err());
    assert!(fixture.health.is_engaged());
    let store = OrderStore::new(&fixture.url).await.unwrap();
    assert_eq!(store.get_fills_for_order(id).await.unwrap().len(), 1);
    assert_eq!(
        store.get_order(id).await.unwrap().unwrap().filled_quantity,
        dec!(1)
    );
    drop(manager);
    drop(store);
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore]
async fn incomplete_terminal_execution_cannot_retire_order() {
    let fixture = Fixture::new().await;
    let mut manager = fixture.manager().await;
    let id = submit(&mut manager).await;
    fixture.gateway.set_exchange_state(id, OrderStatus::Filled);
    fixture
        .gateway
        .set_fills_for_order(id, vec![fill("1", dec!(1), 0)]);
    assert!(manager.reconcile().await.is_err());
    assert!(fixture.health.is_engaged());
    assert!(manager.open_orders().contains_key(&id));
    let store = OrderStore::new(&fixture.url).await.unwrap();
    assert!(store.get_fills_for_order(id).await.unwrap().is_empty());
    assert_eq!(
        store.get_order(id).await.unwrap().unwrap().status,
        OrderStatus::New
    );
    drop(manager);
    drop(store);
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore]
async fn late_execution_is_durable_but_cannot_change_applied_basis() {
    let fixture = Fixture::new().await;
    let mut manager = fixture.manager().await;
    let id = submit(&mut manager).await;
    let later = fill("2", dec!(1), 10);
    let earlier = fill("1", dec!(1), 0);
    fixture
        .gateway
        .set_exchange_state(id, OrderStatus::PartiallyFilled);
    fixture.gateway.set_fills_for_order(id, vec![later.clone()]);
    manager.reconcile().await.unwrap();
    acknowledge(&mut manager, 1).await;
    fixture
        .gateway
        .set_fills_for_order(id, vec![later, earlier]);
    manager.reconcile().await.unwrap();
    assert!(manager.durable_fill_batch().await.unwrap().is_empty());
    assert!(fixture.health.is_engaged());
    let store = OrderStore::new(&fixture.url).await.unwrap();
    assert_eq!(store.get_fills_for_order(id).await.unwrap().len(), 2);
    assert!(matches!(
        manager
            .submit_order(intent(), &HashMap::new(), &HashMap::new())
            .await,
        Err(OmsError::TradingHalted { .. })
    ));
    drop(manager);
    drop(store);
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore]
async fn failed_ledger_acknowledgement_blocks_replay_and_new_exposure() {
    let fixture = Fixture::new().await;
    let mut manager = fixture.manager().await;
    let id = submit(&mut manager).await;
    fixture
        .gateway
        .set_exchange_state(id, OrderStatus::PartiallyFilled);
    fixture
        .gateway
        .set_fills_for_order(id, vec![fill("1", dec!(1), 0)]);
    manager.reconcile().await.unwrap();
    let batch = manager.durable_fill_batch().await.unwrap();
    assert_eq!(batch.len(), 1);
    manager.acknowledge_fill_batch(&[batch[0].id], false).await;
    assert!(fixture.health.is_engaged());
    assert!(manager.durable_fill_batch().await.unwrap().is_empty());
    let store = OrderStore::new(&fixture.url).await.unwrap();
    assert_eq!(store.get_fills_for_order(id).await.unwrap().len(), 1);
    drop(manager);
    drop(store);
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore]
async fn durable_fill_identity_and_notification_progress_survive_only_as_evidence() {
    use apexes_oms::IntentLink;
    use apexes_strategy::IntentId;
    let fixture = Fixture::new().await;
    let mut manager = fixture.manager().await;
    let link = IntentLink {
        run_scope: Uuid::new_v4(),
        intent_id: IntentId(u64::MAX),
    };
    let order_id = manager
        .submit_correlated_order(intent(), &HashMap::new(), &HashMap::new(), link)
        .await
        .unwrap();
    fixture
        .gateway
        .set_exchange_state(order_id, OrderStatus::Filled);
    fixture
        .gateway
        .set_fills_for_order(order_id, vec![fill("1", dec!(3), 0)]);
    manager.reconcile().await.unwrap();
    let batch = manager.durable_fill_batch().await.unwrap();
    assert_eq!(batch.len(), 1);
    let fill_id = batch[0].id;
    let evidence = manager.fill_identity(fill_id).await.unwrap().unwrap();
    assert_eq!(evidence.fill.order_id, order_id);
    assert_eq!(evidence.fill.id, fill_id);
    assert_eq!(evidence.intent_link, Some(link));
    assert_eq!(evidence.child_link, None);
    assert_eq!(evidence.exchange_trade_id, "1");
    assert!(
        manager
            .fill_identity(apexes_core::FillId(Uuid::new_v4()))
            .await
            .unwrap()
            .is_none()
    );
    let high = evidence.delivery_sequence;
    let baseline = manager.fill_delivery_progress().unwrap();
    assert_eq!(
        baseline.ledger_acknowledged_through,
        baseline.recovered_through
    );
    assert!(high > baseline.recovered_through);
    manager.acknowledge_fill_batch(&[fill_id], true).await;
    let progress = manager.fill_delivery_progress().unwrap();
    assert_eq!(progress.ledger_acknowledged_through, high);
    assert_eq!(progress.notifications_returned_through, None);
    manager.acknowledge_fill_notifications(&[fill_id], true);
    let progress = manager.fill_delivery_progress().unwrap();
    assert_eq!(progress.notifications_returned_through, Some(high));
    assert!(!progress.ledger_failed && !progress.notification_failed);
    assert!(manager.durable_fill_batch().await.unwrap().is_empty());
    drop(manager);
    let manager = fixture.manager().await;
    let reopened = manager.fill_identity(fill_id).await.unwrap().unwrap();
    assert_eq!(reopened.intent_link, Some(link));
    assert_eq!(reopened.delivery_sequence, high);
    // Recovery establishes a new inventory baseline, not proof that the
    // previous process delivered callbacks or persisted strategy state.
    let progress = manager.fill_delivery_progress().unwrap();
    assert_eq!(progress.recovered_through, high);
    assert_eq!(progress.notifications_returned_through, None);
    assert!(!progress.ledger_failed && !progress.notification_failed);
    drop(manager);
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore]
async fn mismatched_notification_receipt_does_not_advance_and_latches_health() {
    let fixture = Fixture::new().await;
    let mut manager = fixture.manager().await;
    let id = submit(&mut manager).await;
    fixture
        .gateway
        .set_exchange_state(id, OrderStatus::PartiallyFilled);
    let first = fill("1", dec!(1), 0);
    fixture.gateway.set_fills_for_order(id, vec![first.clone()]);
    manager.reconcile().await.unwrap();
    let batch = manager.durable_fill_batch().await.unwrap();
    manager.acknowledge_fill_batch(&[batch[0].id], true).await;
    manager.acknowledge_fill_notifications(&[apexes_core::FillId(Uuid::new_v4())], true);
    let progress = manager.fill_delivery_progress().unwrap();
    assert!(progress.ledger_acknowledged_through > progress.recovered_through);
    assert_eq!(progress.notifications_returned_through, None);
    assert!(progress.notification_failed);
    assert!(!progress.ledger_failed);
    assert!(fixture.health.is_engaged());
    // A strategy notification receipt failure must not strand later
    // authoritative executions outside the ledger.
    fixture
        .gateway
        .set_fills_for_order(id, vec![first, fill("2", dec!(1), 1)]);
    manager.reconcile().await.unwrap();
    let next = manager.durable_fill_batch().await.unwrap();
    assert_eq!(next.len(), 1);
    manager.acknowledge_fill_batch(&[next[0].id], true).await;
    manager.acknowledge_fill_notifications(&[next[0].id], true);
    let later = manager.fill_delivery_progress().unwrap();
    assert!(later.ledger_acknowledged_through > progress.ledger_acknowledged_through);
    assert_eq!(later.notifications_returned_through, None);
    assert!(later.notification_failed && !later.ledger_failed);
    assert!(matches!(
        manager
            .submit_order(intent(), &HashMap::new(), &HashMap::new())
            .await,
        Err(OmsError::TradingHalted { .. })
    ));
    drop(manager);
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore]
async fn terminal_evidence_waits_for_fill_callbacks_and_survives_restart_without_replay() {
    let fixture = Fixture::new().await;
    let mut manager = fixture.manager().await;
    let link = apexes_oms::IntentLink {
        run_scope: Uuid::new_v4(),
        intent_id: apexes_strategy::IntentId(42),
    };
    let first = manager
        .submit_correlated_order(intent(), &HashMap::new(), &HashMap::new(), link)
        .await
        .unwrap();
    assert!(manager.terminal_evidence(first).await.unwrap().is_none());
    assert!(manager.ready_terminal_batch().await.is_empty());
    fixture
        .gateway
        .set_exchange_state(first, OrderStatus::Cancelled);
    fixture
        .gateway
        .set_fills_for_order(first, vec![fill("1", dec!(1), 0)]);
    let exchange_id = manager
        .open_orders()
        .get(&first)
        .unwrap()
        .exchange_order_id
        .clone();
    manager
        .apply_exchange_update(first, exchange_id.clone(), OrderStatus::Cancelled)
        .await
        .unwrap();
    let evidence = manager.terminal_evidence(first).await.unwrap().unwrap();
    assert_eq!(evidence.order.filled_quantity, dec!(1));
    assert_eq!(evidence.order.status, OrderStatus::Cancelled);
    assert_eq!(evidence.intent_link, Some(link));
    let fills = manager.durable_fill_batch().await.unwrap();
    let ids = fills.iter().map(|f| f.id).collect::<Vec<_>>();
    assert_eq!(ids.len(), 1);
    manager.acknowledge_fill_batch(&ids, true).await;
    let second = submit(&mut manager).await;
    fixture
        .gateway
        .set_exchange_state(second, OrderStatus::Rejected);
    let exchange_second = manager
        .open_orders()
        .get(&second)
        .unwrap()
        .exchange_order_id
        .clone();
    manager
        .apply_exchange_update(second, exchange_second, OrderStatus::Rejected)
        .await
        .unwrap();
    let rejected = manager.terminal_evidence(second).await.unwrap().unwrap();
    assert_eq!(rejected.order.status, OrderStatus::Rejected);
    assert_eq!(rejected.required_fill_sequence, 0);
    assert!(rejected.sequence > evidence.sequence);
    assert!(
        manager.ready_terminal_batch().await.is_empty(),
        "do not overtake first terminal"
    );
    assert!(
        manager.ready_terminal_batch().await.is_empty(),
        "ledger alone is not notification evidence"
    );
    manager.acknowledge_fill_notifications(&ids, true);
    let batch = manager.ready_terminal_batch().await;
    assert_eq!(
        batch.iter().map(|e| e.order.id).collect::<Vec<_>>(),
        vec![first, second]
    );
    assert_eq!(batch[0].order, evidence.order);
    manager.acknowledge_terminal_batch(&[first, second]);
    // Force a distinct database timestamp on a subsequent reconciliation.
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    manager
        .apply_exchange_update(first, exchange_id, OrderStatus::Cancelled)
        .await
        .unwrap();
    assert!(manager.ready_terminal_batch().await.is_empty());
    let repeated = manager.terminal_evidence(first).await.unwrap().unwrap();
    assert_eq!(repeated.sequence, evidence.sequence);
    assert_eq!(repeated.order, evidence.order);
    assert_eq!(
        repeated.required_fill_sequence,
        evidence.required_fill_sequence
    );
    assert_eq!(repeated.intent_link, evidence.intent_link);
    drop(manager);
    let mut reopened = fixture.manager().await;
    assert!(
        reopened.ready_terminal_batch().await.is_empty(),
        "startup baseline is not callback replay"
    );
    assert_eq!(
        reopened
            .terminal_evidence(first)
            .await
            .unwrap()
            .unwrap()
            .sequence,
        evidence.sequence
    );
    assert_eq!(
        reopened
            .terminal_evidence(second)
            .await
            .unwrap()
            .unwrap()
            .sequence,
        rejected.sequence
    );
    drop(reopened);
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore]
async fn terminal_marker_requires_successful_authoritative_execution_commit() {
    let fixture = Fixture::new().await;
    let mut manager = fixture.manager().await;
    let id = submit(&mut manager).await;
    let exchange_id = manager
        .open_orders()
        .get(&id)
        .unwrap()
        .exchange_order_id
        .clone();
    // An unverified terminal push cannot supersede a positive open snapshot.
    manager
        .apply_exchange_update(id, exchange_id.clone(), OrderStatus::Cancelled)
        .await
        .unwrap();
    assert!(manager.terminal_evidence(id).await.unwrap().is_none());
    assert!(manager.open_orders().contains_key(&id));
    // A missing execution page prevents retirement and the terminal marker.
    fixture.gateway.set_exchange_state(id, OrderStatus::Filled);
    fixture
        .gateway
        .set_fills_for_order(id, vec![fill("1", dec!(3), 0)]);
    fixture.gateway.fail_next_fill_queries(1);
    manager
        .apply_exchange_update(id, exchange_id.clone(), OrderStatus::Filled)
        .await
        .unwrap();
    assert!(manager.terminal_evidence(id).await.unwrap().is_none());
    assert!(manager.open_orders().contains_key(&id));
    manager
        .apply_exchange_update(id, exchange_id, OrderStatus::Filled)
        .await
        .unwrap();
    assert!(manager.terminal_evidence(id).await.unwrap().is_some());
    assert!(manager.ready_terminal_batch().await.is_empty());
    drop(manager);
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore]
async fn terminal_receipt_failure_halts_new_orders_but_preserves_fill_delivery() {
    let fixture = Fixture::new().await;
    let mut manager = fixture.manager().await;
    let first = submit(&mut manager).await;
    fixture
        .gateway
        .set_exchange_state(first, OrderStatus::Cancelled);
    let exchange = manager
        .open_orders()
        .get(&first)
        .unwrap()
        .exchange_order_id
        .clone();
    manager
        .apply_exchange_update(first, exchange, OrderStatus::Cancelled)
        .await
        .unwrap();
    let second = submit(&mut manager).await;
    assert_eq!(manager.ready_terminal_batch().await.len(), 1);
    manager.acknowledge_terminal_batch(&[second]);
    assert!(fixture.health.is_engaged());
    assert!(manager.ready_terminal_batch().await.is_empty());
    fixture
        .gateway
        .set_exchange_state(second, OrderStatus::Filled);
    fixture
        .gateway
        .set_fills_for_order(second, vec![fill("2", dec!(3), 0)]);
    let exchange = manager
        .open_orders()
        .get(&second)
        .unwrap()
        .exchange_order_id
        .clone();
    manager
        .apply_exchange_update(second, exchange, OrderStatus::Filled)
        .await
        .unwrap();
    let batch = manager.durable_fill_batch().await.unwrap();
    assert_eq!(batch.len(), 1);
    assert_eq!(batch[0].order_id, second);
    manager.acknowledge_fill_batch(&[batch[0].id], true).await;
    manager.acknowledge_fill_notifications(&[batch[0].id], true);
    assert!(manager.ready_terminal_batch().await.is_empty());
    assert!(matches!(
        manager
            .submit_order(intent(), &HashMap::new(), &HashMap::new())
            .await,
        Err(OmsError::TradingHalted { .. })
    ));
    drop(manager);
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore]
async fn revised_terminal_quantity_delivers_fill_without_second_terminal() {
    let fixture = Fixture::new().await;
    let mut manager = fixture.manager().await;
    let id = submit(&mut manager).await;
    let exchange = manager
        .open_orders()
        .get(&id)
        .unwrap()
        .exchange_order_id
        .clone();
    fixture
        .gateway
        .set_exchange_state(id, OrderStatus::Cancelled);
    manager
        .apply_exchange_update(id, exchange.clone(), OrderStatus::Cancelled)
        .await
        .unwrap();
    let batch = manager.ready_terminal_batch().await;
    assert_eq!(batch.len(), 1);
    assert_eq!(batch[0].order.filled_quantity, dec!(0));
    let sequence = batch[0].sequence;
    manager.acknowledge_terminal_batch(&[id]);
    fixture
        .gateway
        .set_fills_for_order(id, vec![fill("late", dec!(1), 0)]);
    manager
        .apply_exchange_update(id, exchange, OrderStatus::Cancelled)
        .await
        .unwrap();
    assert!(fixture.health.is_engaged());
    let batch = manager.durable_fill_batch().await.unwrap();
    assert_eq!(batch.len(), 1);
    manager.acknowledge_fill_batch(&[batch[0].id], true).await;
    manager.acknowledge_fill_notifications(&[batch[0].id], true);
    assert!(manager.ready_terminal_batch().await.is_empty());
    let evidence = manager.terminal_evidence(id).await.unwrap().unwrap();
    assert_eq!(evidence.sequence, sequence);
    assert_eq!(evidence.order.filled_quantity, dec!(1));
    drop(manager);
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore]
async fn immediate_submission_refusal_is_not_reconciled_terminal_evidence() {
    let fixture = Fixture::new().await;
    let mut manager = fixture.manager().await;
    fixture
        .gateway
        .program_next_submit_outcome(apexes_oms::GatewayOutcome::Rejected {
            reason: "mock definite submission refusal".into(),
        });
    assert!(matches!(
        manager
            .submit_order(intent(), &HashMap::new(), &HashMap::new())
            .await,
        Err(OmsError::OrderRejected { .. })
    ));
    let pool = PgPool::connect(&fixture.url).await.unwrap();
    let id: Uuid = sqlx::query_scalar("SELECT id FROM orders WHERE status='Rejected'")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(
        manager
            .terminal_evidence(apexes_core::OrderId(id))
            .await
            .unwrap()
            .is_none()
    );
    assert!(manager.ready_terminal_batch().await.is_empty());
    let (kind, digest, refused_at): (String, String, chrono::DateTime<Utc>) =
        sqlx::query_as("SELECT submission_refusal_kind, submission_refusal_sha256, submission_refused_at FROM orders WHERE id=$1")
            .bind(id).fetch_one(&pool).await.unwrap();
    assert_eq!(kind, "gateway_definite_rejection");
    use sha2::{Digest, Sha256};
    assert_eq!(
        digest,
        format!(
            "{:x}",
            Sha256::digest(
                b"apexes-gateway-submission-refusal-v1\0mock definite submission refusal"
            )
        )
    );
    let updated: chrono::DateTime<Utc> =
        sqlx::query_scalar("SELECT updated_at FROM orders WHERE id=$1")
            .bind(id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(refused_at, updated);
    assert!(
        sqlx::query("UPDATE orders SET status='New' WHERE id=$1")
            .bind(id)
            .execute(&pool)
            .await
            .is_err()
    );
    let reader = OrderStore::new(&fixture.url).await.unwrap();
    let report = reader.post_trade_execution_report().await.unwrap();
    assert!(report.reconciled);
    assert_eq!(report.order_status_counts["Rejected"], 1);
    assert!(manager.open_orders().is_empty());
    drop(reader);

    drop(manager);
    pool.close().await;
    fixture.cleanup().await;
}

#[path = "lifecycle_recovery/mod.rs"]
mod lifecycle_recovery;

#[tokio::test]
#[ignore]
async fn managed_refusals_are_journaled_without_order_or_fill_side_effects() {
    use apexes_oms::ExecutionWindow;
    let fixture = Fixture::new().await;
    let mut manager = fixture.manager().await;
    let start = Utc::now() - chrono::Duration::seconds(1);
    let positions = HashMap::new();
    let balances = HashMap::new();

    // The caller's wallet does not establish strategy-owned inventory.
    fixture.gateway.set_spot_sell_inventory("BTC", dec!(10));
    let mut sell = intent();
    sell.side = Side::Sell;
    assert!(matches!(
        manager.submit_order(sell, &positions, &balances).await,
        Err(OmsError::OrderRejected { .. })
    ));
    fixture.gateway.set_spot_free_quote(dec!(1));
    assert!(matches!(
        manager.submit_order(intent(), &positions, &balances).await,
        Err(OmsError::OrderRejected { .. })
    ));
    fixture.gateway.set_spot_free_quote(dec!(100000));

    let mut unsupported = intent();
    unsupported.symbol = "BTCOTHER".into();
    assert!(
        matches!(manager.submit_order(unsupported, &positions, &balances).await,
        Err(OmsError::OrderRejected { reason }) if reason == "unknown mock pair")
    );
    fixture.gateway.set_spot_commission(dec!(-1), None);
    assert!(matches!(
        manager.submit_order(intent(), &positions, &balances).await,
        Err(OmsError::OrderRejected { .. })
    ));
    fixture.gateway.set_spot_commission(dec!(0.01), None);

    let mut malformed = intent();
    malformed.quantity = Decimal::ZERO;
    assert!(
        manager
            .submit_order(malformed, &positions, &balances)
            .await
            .is_err()
    );
    fixture.health.engage("private operator detail");
    assert!(matches!(
        manager.submit_order(intent(), &positions, &balances).await,
        Err(OmsError::TradingHalted { .. })
    ));
    assert!(matches!(
        manager.reserve_ems_parent(Uuid::new_v4(), intent()).await,
        Err(OmsError::TradingHalted { .. })
    ));

    assert!(manager.open_orders().is_empty());
    assert!(
        fixture
            .gateway
            .query_all_open_orders(AssetClass::Spot)
            .await
            .unwrap()
            .is_empty()
    );

    let reader = OrderStore::new(&fixture.url).await.unwrap();
    let report = reader.post_trade_execution_report().await.unwrap();
    assert_eq!(report.order_count, 0);
    assert_eq!(report.fill_count, 0);
    assert_eq!(report.pre_trade_risk_refusal_count, 6);
    assert!(report.reconciled);
    let codes: std::collections::BTreeSet<_> = report
        .pre_trade_risk_refusals
        .iter()
        .map(|r| {
            assert_eq!(r.violations.len(), 1);
            assert_eq!(r.quantity, dec!(3));
            assert!(!r.violations[0].detail.contains("private operator detail"));
            assert!(!r.violations[0].detail.contains("unknown mock pair"));
            r.violations[0].code.as_str()
        })
        .collect();
    assert_eq!(
        codes,
        std::collections::BTreeSet::from([
            "managed_spot_health_blocked",
            "managed_spot_parent_health_blocked",
            "managed_spot_owned_inventory_insufficient",
            "managed_spot_free_balance_insufficient",
            "managed_spot_preflight_unavailable",
            "managed_spot_commission_evidence",
        ])
    );
    let window = ExecutionWindow::new(start, Utc::now() + chrono::Duration::seconds(1)).unwrap();
    let selected = reader.post_trade_execution_window(window).await.unwrap();
    assert_eq!(selected.snapshot_journal_sha256, report.journal_sha256);
    assert_eq!(selected.risk_refusals.len(), 6);
    assert!(
        selected
            .risk_refusal_counts_by_code
            .values()
            .all(|count| *count == 1)
    );
    assert!(selected.fill_ids.is_empty());
    assert!(selected.created_order_ids.is_empty());
    drop(reader);
    drop(manager);
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore]
async fn managed_refusal_audit_write_failure_latches_health_without_submission() {
    let fixture = Fixture::new().await;
    let mut manager = fixture.manager().await;
    fixture.gateway.set_spot_free_quote(dec!(1));
    // The generated fixture schema is isolated. Force only new audit
    // inserts to fail; no production tables or services are touched.
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "ALTER TABLE {}.oms_pre_trade_risk_refusals ADD CONSTRAINT refuse_test_insert CHECK (false) NOT VALID",
        fixture.schema
    ))).execute(&fixture.admin).await.unwrap();
    assert!(matches!(
        manager
            .submit_order(intent(), &HashMap::new(), &HashMap::new())
            .await,
        Err(OmsError::QueryFailed { .. })
    ));
    assert!(fixture.health.blocks_submissions());
    assert!(manager.open_orders().is_empty());
    assert!(
        fixture
            .gateway
            .query_all_open_orders(AssetClass::Spot)
            .await
            .unwrap()
            .is_empty()
    );
    let reader = OrderStore::new(&fixture.url).await.unwrap();
    let report = reader.post_trade_execution_report().await.unwrap();
    assert_eq!(report.order_count, 0);
    assert_eq!(report.fill_count, 0);
    assert_eq!(report.pre_trade_risk_refusal_count, 0);
    drop(reader);
    drop(manager);
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore]
async fn authenticated_wallet_request_requires_exact_managed_spot_scope() {
    use apexes_core::{Instrument, MarketType, SpotWalletBalance, SpotWalletSnapshot};
    let fixture = Fixture::new().await;
    let pair = Instrument::new(
        "BTCUSDT",
        MarketType::Crypto,
        Venue::Binance,
        AssetClass::Spot,
        Some("BTC".into()),
        Some("USDT".into()),
        dec!(0.01),
        dec!(0.001),
        Decimal::ONE,
    )
    .unwrap();
    let scope = [pair.clone()];
    let manager = fixture.manager().await;
    assert!(manager.spot_wallet_request(&scope).is_none());
    let manager = manager.with_spot_scope(&scope);
    assert!(manager.spot_wallet_request(&[]).is_none());
    assert!(
        manager
            .spot_wallet_request(&[pair.clone(), pair.clone()])
            .is_none()
    );
    let mut wrong = pair.clone();
    wrong.base_currency = Some("ETH".into());
    assert!(manager.spot_wallet_request(&[wrong]).is_none());
    assert!(manager.spot_wallet_request(&scope).unwrap().await.is_err());
    let now = Utc::now();
    fixture.gateway.set_spot_wallet(Some(
        SpotWalletSnapshot::new(
            now,
            now,
            [
                (
                    "BTC".into(),
                    SpotWalletBalance {
                        free: dec!(0),
                        locked: dec!(2),
                    },
                ),
                (
                    "USDT".into(),
                    SpotWalletBalance {
                        free: dec!(100),
                        locked: dec!(3),
                    },
                ),
            ],
        )
        .unwrap(),
    ));
    let request = manager.spot_wallet_request(&scope).unwrap();
    // The request owns the gateway and does not borrow the manager.
    drop(manager);
    let wallet = request.await.unwrap();
    let view = wallet.observation(&pair, Utc::now()).unwrap();
    assert_eq!(view.base().free, Decimal::ZERO);
    assert_eq!(view.base().locked, dec!(2));
    assert_eq!(view.quote().free, dec!(100));
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore]
async fn definite_submission_refusal_write_failure_preserves_unresolved_guard() {
    let fixture = Fixture::new().await;
    let mut manager = fixture.manager().await;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "ALTER TABLE {}.orders ADD CONSTRAINT test_refusal_write_failure CHECK (submission_refusal_kind IS NULL) NOT VALID", fixture.schema
    ))).execute(&fixture.admin).await.unwrap();
    fixture
        .gateway
        .program_next_submit_outcome(apexes_oms::GatewayOutcome::Rejected {
            reason: "mock definite gateway refusal".into(),
        });
    assert!(matches!(
        manager
            .submit_order(intent(), &HashMap::new(), &HashMap::new())
            .await,
        Err(OmsError::QueryFailed { .. })
    ));
    assert!(fixture.health.blocks_submissions());
    assert_eq!(manager.open_orders().len(), 1);
    let pool = PgPool::connect(&fixture.url).await.unwrap();
    let (state, status, kind): (String, String, Option<String>) =
        sqlx::query_as("SELECT submission_state,status,submission_refusal_kind FROM orders")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(state, "Submitting");
    assert_eq!(status, "New");
    assert!(kind.is_none());
    assert!(
        fixture
            .gateway
            .query_all_open_orders(AssetClass::Spot)
            .await
            .unwrap()
            .is_empty()
    );
    drop(manager);
    pool.close().await;
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore]
async fn third_asset_limit_maker_sell_parent_budget_reuses_unspent_base_and_fee_after_partial_cancel()
 {
    let fixture = Fixture::new().await;
    let pool = PgPool::connect(&fixture.url).await.unwrap();
    let mut manager = fixture.manager().await;
    // Seed 3 BTC of durable owned Spot inventory via a confirmed initial buy.
    let mut buy = intent();
    buy.order_type = apexes_core::OrderType::Limit;
    buy.quantity = dec!(3);
    buy.price = Some(dec!(90));
    let buy_id = manager
        .submit_order(buy, &HashMap::new(), &HashMap::new())
        .await
        .unwrap();
    let mut buy_fill = fill("seed-buy", dec!(3), 0);
    buy_fill.price = dec!(90);
    buy_fill.fee = Decimal::ZERO;
    fixture
        .gateway
        .set_exchange_state(buy_id, OrderStatus::Filled);
    fixture.gateway.set_fills_for_order(buy_id, vec![buy_fill]);
    manager.reconcile().await.unwrap();
    acknowledge(&mut manager, 1).await;

    fixture.gateway.set_spot_sell_inventory("BTC", dec!(3));
    fixture
        .gateway
        .set_spot_commission(dec!(0.002), Some("BNB"));
    fixture.gateway.set_spot_discounted_rate(dec!(0.0015));
    fixture
        .gateway
        .set_spot_discount_balance(dec!(1), dec!(300), Utc::now());

    let parent = Uuid::new_v4();
    let mut sell_parent = intent();
    sell_parent.side = Side::Sell;
    sell_parent.order_type = apexes_core::OrderType::LimitMaker;
    sell_parent.quantity = dec!(3);
    sell_parent.price = Some(dec!(100));
    manager
        .reserve_ems_parent(parent, sell_parent)
        .await
        .unwrap();

    // Ordinary LIMIT sells remain refused even under an active third-asset LIMIT_MAKER parent.
    let mut non_maker_child = intent();
    non_maker_child.side = Side::Sell;
    non_maker_child.order_type = apexes_core::OrderType::Limit;
    non_maker_child.quantity = dec!(1);
    non_maker_child.price = Some(dec!(100));
    assert!(
        manager
            .submit_allocated_child(parent, non_maker_child)
            .await
            .is_err()
    );

    let mut first_child = intent();
    first_child.side = Side::Sell;
    first_child.order_type = apexes_core::OrderType::LimitMaker;
    first_child.quantity = dec!(1);
    first_child.price = Some(dec!(100));
    let first_id = manager
        .submit_allocated_child(parent, first_child)
        .await
        .unwrap();

    // Partially fill 0.4 BTC with 0.0002 BNB fee, then cancel the remainder.
    let mut partial = fill("sell-maker-partial", dec!(0.4), 1);
    partial.price = dec!(100);
    partial.fee = dec!(0.0002);
    partial.fee_currency = Some("BNB".into());
    fixture
        .gateway
        .set_exchange_state(first_id, OrderStatus::PartiallyFilled);
    fixture.gateway.set_fills_for_order(first_id, vec![partial]);
    manager.cancel_order(first_id).await.unwrap();
    acknowledge(&mut manager, 1).await;

    let after_cancel: (Decimal, Decimal, Decimal) = sqlx::query_as(
        "SELECT allocated_quantity, allocated_amount, allocated_discount_amount
         FROM spot_parent_allocations WHERE id=$1",
    )
    .bind(parent)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(after_cancel, (dec!(1), dec!(0.4), dec!(0.0002)));

    // Second LIMIT_MAKER child reuses the released 0.6 BTC and 0.0003 BNB budget.
    fixture.gateway.set_spot_sell_inventory("BTC", dec!(2.6));
    let mut second_child = intent();
    second_child.side = Side::Sell;
    second_child.order_type = apexes_core::OrderType::LimitMaker;
    second_child.quantity = dec!(2);
    second_child.price = Some(dec!(100));
    let second_id = manager
        .submit_allocated_child(parent, second_child)
        .await
        .unwrap();
    let after_second: (Decimal, Decimal, Decimal) = sqlx::query_as(
        "SELECT allocated_quantity, allocated_amount, allocated_discount_amount
         FROM spot_parent_allocations WHERE id=$1",
    )
    .bind(parent)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(after_second, (dec!(3), dec!(2.4), dec!(0.0012)));

    manager.cancel_order(second_id).await.unwrap();
    manager.release_ems_parent(parent).await.unwrap();
    drop(manager);
    pool.close().await;
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore]
async fn managed_parent_capital_projection_tracks_reserve_child_release_and_cancel() {
    use apexes_core::{Instrument, MarketType};
    use apexes_strategy::{ParentOrderId, ParentOrderStatus};
    let fixture = Fixture::new().await;
    fixture.gateway.set_spot_free_quote(dec!(1000));
    fixture.gateway.set_spot_commission(dec!(0.001), None);
    let instruments = vec![
        Instrument::new(
            "BTCUSDT",
            MarketType::Crypto,
            Venue::Binance,
            AssetClass::Spot,
            Some("BTC".into()),
            Some("USDT".into()),
            dec!(0.01),
            dec!(0.001),
            Decimal::ONE,
        )
        .unwrap(),
    ];
    let balances = HashMap::from([("BTC".into(), Decimal::ZERO), ("USDT".into(), dec!(1000))]);
    let mut manager = fixture.manager().await.with_spot_scope(&instruments);
    let no_parents = HashMap::new();
    let empty = manager
        .callback_local_capital(&instruments, &balances, &no_parents)
        .await
        .unwrap();
    assert_eq!(empty["USDT"].reserved, Decimal::ZERO);
    let parent = Uuid::new_v4();
    let parents = HashMap::from([(ParentOrderId(parent), ParentOrderStatus::Scheduling)]);
    manager.reserve_ems_parent(parent, intent()).await.unwrap();
    let reserved = manager
        .callback_local_capital(&instruments, &balances, &parents)
        .await
        .unwrap();
    assert_eq!(reserved["USDT"].reserved, dec!(300.3));
    assert_eq!(reserved["USDT"].unreserved, dec!(699.7));
    assert!(
        manager
            .callback_local_capital(&instruments, &balances, &no_parents)
            .await
            .is_none()
    );

    let mut child = intent();
    child.quantity = dec!(1);
    let id = manager
        .submit_allocated_child(parent, child.clone())
        .await
        .unwrap();
    let held = manager
        .callback_local_capital(&instruments, &balances, &parents)
        .await
        .unwrap();
    assert_eq!(held["USDT"].reserved, dec!(300.3));
    assert_eq!(manager.open_orders().len(), 1);
    // Released parent has no remaining discretionary hold; the working
    // child must still be fully reserved until authoritative terminal.
    manager.release_ems_parent(parent).await.unwrap();
    assert!(
        manager
            .callback_local_capital(&instruments, &balances, &parents)
            .await
            .is_none()
    );
    let released = manager
        .callback_local_capital(&instruments, &balances, &no_parents)
        .await
        .unwrap();
    assert_eq!(released["USDT"].reserved, dec!(100.1));
    manager.cancel_order(id).await.unwrap();
    let cancelled = manager
        .callback_local_capital(&instruments, &balances, &no_parents)
        .await
        .unwrap();
    assert_eq!(cancelled["USDT"].reserved, Decimal::ZERO);
    assert!(manager.open_orders().is_empty());
    drop(manager);
    fixture.cleanup().await;
}
