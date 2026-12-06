//! Credentialed, read-only qualification of missing-order reconciliation against Binance Spot Testnet.
//!
//! Requires a local `apexes` PostgreSQL database and the two API variables below.
//! Credentials are supplied by the caller and are never printed or persisted.
//! This test queries one deliberately nonexistent exchange order ID; its gateway
//! adapter rejects submit/cancel and isolates open-order enumeration.
//!
//! ```sh
//! APEXES_BINANCE_TESTNET_API_KEY=... APEXES_BINANCE_TESTNET_API_SECRET=... \
//!   cargo test -p apexes-engine --test real_testnet_reconciliation -- --ignored
//! ```

use apexes_core::{
    AssetClass, Order, OrderId, OrderStatus, OrderType, Side, Venue, registry::Registry,
};
use apexes_gateway_binance::{BinanceExecutionGateway, BinanceNetwork};
use apexes_oms::{ExecutionGateway, GatewayOutcome, OrderManager, OrderStore};
use async_trait::async_trait;
use chrono::Utc;
use rust_decimal_macros::dec;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use uuid::Uuid;

// Only the order-status lookup reaches Binance. All order mutation is rejected,
// and open-order enumeration is isolated to this single synthetic local order.
struct ReadOnlyTestnetStatusGateway {
    inner: BinanceExecutionGateway,
    status_queries: Arc<AtomicUsize>,
    mutation_attempts: Arc<AtomicUsize>,
}

#[async_trait]
impl ExecutionGateway for ReadOnlyTestnetStatusGateway {
    async fn submit_order(&self, _: &Order) -> GatewayOutcome {
        self.mutation_attempts.fetch_add(1, Ordering::Relaxed);
        GatewayOutcome::Rejected {
            reason: "read-only qualification".into(),
        }
    }
    async fn cancel_order(&self, _: &Order) -> GatewayOutcome {
        self.mutation_attempts.fetch_add(1, Ordering::Relaxed);
        GatewayOutcome::Rejected {
            reason: "read-only qualification".into(),
        }
    }
    async fn query_order_status(&self, order: &Order) -> Result<Option<OrderStatus>, String> {
        self.status_queries.fetch_add(1, Ordering::Relaxed);
        self.inner.query_order_status(order).await
    }
    async fn query_all_open_orders(
        &self,
        _: AssetClass,
    ) -> Result<Vec<(OrderId, Option<String>, OrderStatus)>, String> {
        Ok(Vec::new())
    }
    async fn query_fills_for_order(
        &self,
        _: &Order,
    ) -> Result<Vec<apexes_oms::ExchangeFill>, String> {
        Ok(Vec::new())
    }
}

#[tokio::test]
#[ignore = "requires credentialed Binance Spot Testnet"]
async fn credentialed_testnet_missing_order_does_not_terminalize_local_oms_order() {
    let api_key = std::env::var("APEXES_BINANCE_TESTNET_API_KEY").expect("testnet API key");
    let api_secret =
        std::env::var("APEXES_BINANCE_TESTNET_API_SECRET").expect("testnet API secret");
    let inner = BinanceExecutionGateway::for_network(BinanceNetwork::Testnet, api_key, api_secret);

    let now = Utc::now();
    let orders = [
        "9223372036854775807",
        "9223372036854775806",
        "9223372036854775805",
    ]
    .into_iter()
    .map(|exchange_order_id| Order {
        reduce_only: false,
        id: OrderId(Uuid::new_v4()),
        exchange_order_id: Some(exchange_order_id.into()),
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        asset_class: AssetClass::Spot,
        side: Side::Buy,
        order_type: OrderType::Limit,
        quantity: dec!(0.001),
        price: Some(dec!(1000)),
        stop_price: None,
        leverage: None,
        margin_mode: None,
        filled_quantity: dec!(0),
        status: OrderStatus::New,
        created_at: now,
        updated_at: now,
    })
    .collect::<Vec<_>>();

    // Verify each external lookup independently before invoking the OMS.
    for order in &orders {
        assert_eq!(
            inner.query_order_status(order).await.unwrap(),
            None,
            "credentialed Binance Testnet lookup must positively return no order record"
        );
    }
    let status_queries = Arc::new(AtomicUsize::new(0));
    let mutation_attempts = Arc::new(AtomicUsize::new(0));
    let gateway: Arc<dyn ExecutionGateway> = Arc::new(ReadOnlyTestnetStatusGateway {
        inner,
        status_queries: status_queries.clone(),
        mutation_attempts: mutation_attempts.clone(),
    });

    let admin_url = "postgres://apexes:apexes@localhost:5432/apexes";
    let admin = sqlx::PgPool::connect(admin_url).await.unwrap();
    let schema = format!("testnet_reconcile_{}", Uuid::new_v4().simple());
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
        .execute(&admin)
        .await
        .unwrap();
    let url = format!("{admin_url}?options[search_path]={schema}");
    let store = OrderStore::new(&url).await.unwrap();
    for order in &orders {
        store.upsert_order(order).await.unwrap();
    }

    let registry = Registry::new();
    registry.register((), gateway).unwrap();
    let mut manager = OrderManager::new(store, &registry).await.unwrap();
    for generation in 1..=2 {
        let changes = manager.reconcile().await.unwrap();
        assert!(
            changes.is_empty(),
            "reconcile generation {generation} must not infer a terminal transition"
        );
        for order in &orders {
            assert_eq!(
                manager.open_orders().get(&order.id).unwrap().status,
                OrderStatus::New,
                "in-memory order {} changed after generation {generation}",
                order.id.0
            );
            assert_eq!(
                manager
                    .persisted_order(order.id)
                    .await
                    .unwrap()
                    .unwrap()
                    .status,
                OrderStatus::New,
                "persisted order {} changed after generation {generation}",
                order.id.0
            );
        }
    }
    assert_eq!(status_queries.load(Ordering::Relaxed), orders.len() * 2);
    assert_eq!(
        mutation_attempts.load(Ordering::Relaxed),
        0,
        "read-only adapter must never attempt order mutation"
    );

    drop(manager);
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
        .execute(&admin)
        .await
        .unwrap();
    admin.close().await;
}
