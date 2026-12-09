//! [`MockExecutionGateway`]: an in-memory `ExecutionGateway` for tests.
//! Lets a test pre-program specific `GatewayOutcome`s per call and
//! simulate exchange-side state changes that occur "during a
//! disconnect" for `OrderManager::reconcile` tests.

use std::collections::HashMap;
use std::sync::Mutex;

use apexes_core::{AssetClass, Order, OrderId, OrderStatus, OrderType};
use async_trait::async_trait;
use uuid::Uuid;

use crate::gateway::{ExecutionGateway, GatewayOutcome, OrderAmend};

pub struct MockExecutionGateway {
    /// Programmed outcome for the next `submit_order` call, consumed
    /// (removed) on use. `None` means "accept with a freshly generated
    /// exchange_order_id" (the convenient default for tests that don't
    /// care about submission failure paths).
    next_submit_outcome: Mutex<Option<GatewayOutcome>>,
    next_cancel_outcome: Mutex<Option<GatewayOutcome>>,
    next_amend_outcome: Mutex<Option<GatewayOutcome>>,
    /// Exchange-side authoritative state, keyed by OUR client order ID
    /// (`OrderId`). Each entry stores the exchange-assigned ID string,
    /// current status, and the order's `asset_class` (needed so
    /// `query_all_open_orders` can filter by the caller-requested
    /// asset class, matching the real `ExecutionGateway` contract).
    exchange_state: Mutex<HashMap<OrderId, (String, OrderStatus, AssetClass)>>,
    /// Programmable fills returned by `query_fills_for_order`, keyed by
    /// client order ID. Tests populate this via `set_fills_for_order`.
    fills: Mutex<HashMap<OrderId, Vec<crate::gateway::ExchangeFill>>>,
    /// Number of upcoming `query_fills_for_order` calls that must fail.
    failing_fill_queries: Mutex<u32>,
    shutdown_query_fixture: Mutex<Option<ShutdownQueryFixture>>,
    spot_inventory: Mutex<Option<(String, rust_decimal::Decimal)>>,
    free_quote: Mutex<rust_decimal::Decimal>,
    spot_commission: Mutex<(rust_decimal::Decimal, Option<String>)>,
    spot_discounted_rate: Mutex<Option<rust_decimal::Decimal>>,
    spot_discount_balance: Mutex<Option<crate::SpotDiscountBalance>>,
    spot_fee_schedule: Mutex<Option<crate::SpotFeeSchedule>>,
    futures_fee_schedule: Mutex<Option<apexes_core::FuturesFeeSchedule>>,
    spot_wallet: Mutex<Option<apexes_core::SpotWalletSnapshot>>,
}

/// Explicit test-only evidence capabilities. Default mock query fallbacks
/// remain unqualified.
struct ShutdownQueryFixture {
    products: Vec<AssetClass>,
    fail: bool,
    foreign: usize,
}

impl Default for MockExecutionGateway {
    fn default() -> Self {
        Self::new()
    }
}

impl MockExecutionGateway {
    pub fn new() -> Self {
        Self {
            next_submit_outcome: Mutex::new(None),
            next_cancel_outcome: Mutex::new(None),
            next_amend_outcome: Mutex::new(None),
            exchange_state: Mutex::new(HashMap::new()),
            fills: Mutex::new(HashMap::new()),
            failing_fill_queries: Mutex::new(0),
            shutdown_query_fixture: Mutex::new(None),
            spot_inventory: Mutex::new(None),
            free_quote: Mutex::new(rust_decimal::Decimal::from(100000)),
            spot_commission: Mutex::new((rust_decimal::Decimal::new(1, 2), None)),
            spot_discounted_rate: Mutex::new(None),
            spot_discount_balance: Mutex::new(None),
            spot_fee_schedule: Mutex::new(None),
            futures_fee_schedule: Mutex::new(None),
            spot_wallet: Mutex::new(None),
        }
    }

    pub fn set_spot_sell_inventory(&self, asset: &str, free: rust_decimal::Decimal) {
        *self.spot_inventory.lock().unwrap() = Some((asset.into(), free));
    }

    pub fn set_spot_free_quote(&self, free: rust_decimal::Decimal) {
        *self.free_quote.lock().unwrap() = free;
    }

    pub fn set_spot_commission(&self, rate: rust_decimal::Decimal, discount_asset: Option<&str>) {
        *self.spot_commission.lock().unwrap() = (rate, discount_asset.map(str::to_owned));
        *self.spot_discounted_rate.lock().unwrap() = None;
        *self.spot_discount_balance.lock().unwrap() = None;
    }

    pub fn set_spot_discounted_rate(&self, rate: rust_decimal::Decimal) {
        *self.spot_discounted_rate.lock().unwrap() = Some(rate);
    }

    pub fn set_spot_wallet(&self, snapshot: Option<apexes_core::SpotWalletSnapshot>) {
        *self.spot_wallet.lock().unwrap() = snapshot;
    }

    pub fn set_next_amend_outcome(&self, outcome: GatewayOutcome) {
        *self.next_amend_outcome.lock().unwrap() = Some(outcome);
    }

    pub fn set_futures_fee_schedule(&self, schedule: apexes_core::FuturesFeeSchedule) {
        *self.futures_fee_schedule.lock().unwrap() = Some(schedule);
    }

    pub fn set_spot_fee_schedule(&self, schedule: crate::SpotFeeSchedule) {
        *self.spot_fee_schedule.lock().unwrap() = Some(schedule);
    }

    pub fn set_spot_discount_balance(
        &self,
        free: rust_decimal::Decimal,
        quote_price: rust_decimal::Decimal,
        observed_at: chrono::DateTime<chrono::Utc>,
    ) {
        *self.spot_discount_balance.lock().unwrap() = Some(crate::SpotDiscountBalance {
            free,
            quote_price,
            observed_at,
        });
    }

    pub fn set_shutdown_query_fixture(
        &self,
        products: Vec<AssetClass>,
        fail: bool,
        foreign: usize,
    ) {
        *self.shutdown_query_fixture.lock().unwrap() = Some(ShutdownQueryFixture {
            products,
            fail,
            foreign,
        });
    }

    pub fn program_next_submit_outcome(&self, outcome: GatewayOutcome) {
        *self.next_submit_outcome.lock().unwrap() = Some(outcome);
    }

    /// Makes the next `n` `query_fills_for_order` calls return `Err`.
    pub fn fail_next_fill_queries(&self, n: u32) {
        *self.failing_fill_queries.lock().unwrap() = n;
    }

    pub fn program_next_cancel_outcome(&self, outcome: GatewayOutcome) {
        *self.next_cancel_outcome.lock().unwrap() = Some(outcome);
    }

    /// Directly sets the exchange-side status for the order previously
    /// submitted as `client_order_id`, simulating a state change a test
    /// wants `reconcile()` to discover. Panics if `client_order_id` was
    /// never submitted through this mock (a test setup error).
    pub fn set_exchange_state(&self, client_order_id: OrderId, status: OrderStatus) {
        let mut state = self.exchange_state.lock().unwrap();
        let entry = state
            .get_mut(&client_order_id)
            .expect("set_exchange_state called for an order never submitted through this mock");
        entry.1 = status;
    }

    /// Directly registers exchange-side state for `client_order_id`
    /// WITHOUT requiring a prior `submit_order` call to have gone
    /// through this mock -- needed because a programmed `Uncertain`
    /// `submit_order` outcome does NOT itself populate `exchange_state`.
    pub fn force_register_exchange_order(
        &self,
        client_order_id: OrderId,
        exchange_order_id: &str,
        status: OrderStatus,
        asset_class: AssetClass,
    ) {
        self.exchange_state.lock().unwrap().insert(
            client_order_id,
            (exchange_order_id.to_string(), status, asset_class),
        );
    }

    /// Programs the fills `query_fills_for_order` returns for
    /// `client_order_id`. Returns the full `Vec` every call (matching
    /// the real trait contract's "full trade history every call"
    /// semantics) -- does not accumulate across multiple calls to this
    /// setter; the last call wins.
    pub fn set_fills_for_order(
        &self,
        client_order_id: OrderId,
        fills: Vec<crate::gateway::ExchangeFill>,
    ) {
        self.fills.lock().unwrap().insert(client_order_id, fills);
    }
}

#[async_trait]
impl ExecutionGateway for MockExecutionGateway {
    fn supports_reduce_only(&self) -> bool {
        true
    }

    async fn spot_wallet_snapshot(&self) -> Result<apexes_core::SpotWalletSnapshot, String> {
        self.spot_wallet
            .lock()
            .unwrap()
            .clone()
            .ok_or_else(|| "mock wallet unavailable".into())
    }

    async fn futures_fee_schedule(
        &self,
        instrument: &apexes_core::Instrument,
    ) -> Result<apexes_core::FuturesFeeSchedule, String> {
        self.futures_fee_schedule
            .lock()
            .unwrap()
            .clone()
            .filter(|schedule| schedule.symbol == instrument.symbol)
            .ok_or_else(|| "mock USD-M fee schedule unavailable".into())
    }

    async fn spot_fee_schedule(
        &self,
        instrument: &apexes_core::Instrument,
    ) -> Result<crate::SpotFeeSchedule, String> {
        self.spot_fee_schedule
            .lock()
            .unwrap()
            .clone()
            .filter(|schedule| schedule.symbol == instrument.symbol && schedule.valid())
            .ok_or_else(|| "mock Spot fee schedule unavailable".into())
    }

    async fn spot_preflight(
        &self,
        intent: &apexes_strategy::OrderIntent,
    ) -> Result<crate::SpotPreflight, String> {
        let base = intent
            .symbol
            .strip_suffix("USDT")
            .ok_or("unknown mock pair")?
            .to_string();
        let free_base = self
            .spot_inventory
            .lock()
            .unwrap()
            .as_ref()
            .filter(|(asset, _)| asset == &base)
            .map_or(rust_decimal::Decimal::ZERO, |(_, free)| *free);
        let (rate, discount_asset) = self.spot_commission.lock().unwrap().clone();
        let discounted_rate = self.spot_discounted_rate.lock().unwrap().unwrap_or(rate);
        Ok(crate::SpotPreflight {
            commission: crate::SpotCommission {
                rate,
                discounted_rate,
                discount_asset,
                observed_at: chrono::Utc::now(),
            },
            base,
            quote: "USDT".into(),
            free_base,
            free_quote: *self.free_quote.lock().unwrap(),
            reference_price: intent.price.unwrap_or(rust_decimal::Decimal::from(100)),
            market_buy_cap: (intent.side == apexes_core::Side::Buy
                && intent.order_type == apexes_core::OrderType::Market)
                .then_some(rust_decimal::Decimal::from(100)),
            quantity: intent.quantity,
            price: intent.price,
            discount_balance: *self.spot_discount_balance.lock().unwrap(),
        })
    }
    async fn spot_sell_inventory(
        &self,
        _symbol: &str,
    ) -> Result<(String, rust_decimal::Decimal), String> {
        self.spot_inventory
            .lock()
            .unwrap()
            .clone()
            .ok_or_else(|| "mock spot inventory unavailable".into())
    }
    async fn submit_bounded_spot_buy(
        &self,
        order: &Order,
        cap: rust_decimal::Decimal,
    ) -> GatewayOutcome {
        if cap <= rust_decimal::Decimal::ZERO {
            return GatewayOutcome::Rejected {
                reason: "invalid mock cap".into(),
            };
        }
        self.submit_order(order).await
    }

    async fn submit_order(&self, order: &Order) -> GatewayOutcome {
        if let Some(outcome) = self.next_submit_outcome.lock().unwrap().take() {
            // Even for a programmed Accepted outcome, record the
            // exchange-side state so query_all_open_orders/reconcile
            // tests can find it.
            if let GatewayOutcome::Accepted { exchange_order_id } = &outcome {
                self.exchange_state.lock().unwrap().insert(
                    order.id,
                    (
                        exchange_order_id.clone(),
                        OrderStatus::New,
                        order.asset_class,
                    ),
                );
            }
            return outcome;
        }

        let exchange_order_id = Uuid::new_v4().to_string();
        self.exchange_state.lock().unwrap().insert(
            order.id,
            (
                exchange_order_id.clone(),
                OrderStatus::New,
                order.asset_class,
            ),
        );
        GatewayOutcome::Accepted { exchange_order_id }
    }

    fn supports_amend_order(&self, order: &Order) -> bool {
        order.order_type == OrderType::Limit
            && order.price.is_some()
            && order.exchange_order_id.is_some()
    }

    async fn amend_order(&self, order: &Order, amend: &OrderAmend) -> GatewayOutcome {
        if let Some(outcome) = self.next_amend_outcome.lock().unwrap().take() {
            return outcome;
        }
        if order.order_type != OrderType::Limit || order.price.is_none() {
            return GatewayOutcome::Rejected {
                reason: "only limit orders with a price can be amended".into(),
            };
        }
        if amend.new_quantity.is_none() && amend.new_price.is_none() {
            return GatewayOutcome::Rejected {
                reason: "amend requires new_quantity or new_price".into(),
            };
        }
        let state = self.exchange_state.lock().unwrap();
        let exchange_order_id = order.exchange_order_id.as_deref().unwrap_or_default();
        if let Some((id, status, _)) = state.values().find(|(id, _, _)| id == exchange_order_id) {
            if matches!(status, OrderStatus::New | OrderStatus::PartiallyFilled) {
                GatewayOutcome::Accepted {
                    exchange_order_id: id.clone(),
                }
            } else {
                GatewayOutcome::Rejected {
                    reason: format!("cannot amend order in status {status:?}"),
                }
            }
        } else {
            GatewayOutcome::Rejected {
                reason: format!("no such exchange_order_id: {exchange_order_id}"),
            }
        }
    }

    async fn cancel_order(&self, order: &Order) -> GatewayOutcome {
        if let Some(outcome) = self.next_cancel_outcome.lock().unwrap().take() {
            return outcome;
        }

        let mut state = self.exchange_state.lock().unwrap();
        let exchange_order_id = order.exchange_order_id.as_deref().unwrap_or_default();
        if let Some((_, status, _)) = state
            .values_mut()
            .find(|(id, _, _)| id == exchange_order_id)
        {
            *status = OrderStatus::Cancelled;
            GatewayOutcome::Accepted {
                exchange_order_id: exchange_order_id.to_string(),
            }
        } else {
            GatewayOutcome::Rejected {
                reason: format!("no such exchange_order_id: {exchange_order_id}"),
            }
        }
    }

    async fn query_order_status(&self, order: &Order) -> Result<Option<OrderStatus>, String> {
        let exchange_order_id = order.exchange_order_id.as_deref().unwrap_or_default();
        let state = self.exchange_state.lock().unwrap();
        Ok(state
            .values()
            .find(|(id, _, _)| id == exchange_order_id)
            .map(|(_, status, _)| *status))
    }

    async fn query_order_execution(
        &self,
        order: &Order,
    ) -> Result<crate::OrderExecutionSnapshot, String> {
        let status = self
            .query_order_status(order)
            .await?
            .ok_or("unknown mock order")?;
        let fills = self.fills.lock().unwrap();
        let mut seen = std::collections::HashSet::new();
        let executed_quantity = fills
            .get(&order.id)
            .into_iter()
            .flatten()
            .filter(|fill| seen.insert(&fill.exchange_trade_id))
            .map(|fill| fill.quantity)
            .sum();
        Ok(crate::OrderExecutionSnapshot {
            status,
            executed_quantity,
        })
    }

    async fn query_order_by_client_id(
        &self,
        order: &Order,
    ) -> Result<Option<(String, OrderStatus)>, String> {
        Ok(self
            .exchange_state
            .lock()
            .unwrap()
            .get(&order.id)
            .map(|(exchange_order_id, status, _)| (exchange_order_id.clone(), *status)))
    }

    fn supports_open_order_query(&self, product: AssetClass) -> bool {
        self.shutdown_query_fixture
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|fixture| fixture.products.contains(&product))
    }

    fn supports_foreign_open_order_query(&self, product: AssetClass) -> bool {
        self.supports_open_order_query(product)
    }

    async fn count_foreign_open_orders(&self, product: AssetClass) -> Result<usize, String> {
        match self.shutdown_query_fixture.lock().unwrap().as_ref() {
            Some(fixture) if fixture.products.contains(&product) => {
                if fixture.fail {
                    Err("fixture query unavailable".into())
                } else {
                    Ok(fixture.foreign)
                }
            }
            _ => Ok(0),
        }
    }

    async fn query_all_open_orders(
        &self,
        asset_class: AssetClass,
    ) -> Result<Vec<(OrderId, Option<String>, OrderStatus)>, String> {
        if self
            .shutdown_query_fixture
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|fixture| fixture.products.contains(&asset_class) && fixture.fail)
        {
            return Err("fixture query unavailable".into());
        }
        let state = self.exchange_state.lock().unwrap();
        Ok(state
            .iter()
            .filter(|(_, (_, status, order_asset_class))| {
                *order_asset_class == asset_class
                    && matches!(status, OrderStatus::New | OrderStatus::PartiallyFilled)
            })
            .map(|(client_order_id, (exchange_order_id, status, _))| {
                (*client_order_id, Some(exchange_order_id.clone()), *status)
            })
            .collect())
    }

    async fn query_fills_for_order(
        &self,
        order: &Order,
    ) -> Result<Vec<crate::gateway::ExchangeFill>, String> {
        {
            let mut failing = self.failing_fill_queries.lock().unwrap();
            if *failing > 0 {
                *failing -= 1;
                return Err("injected fill query failure".to_string());
            }
        }
        Ok(self
            .fills
            .lock()
            .unwrap()
            .get(&order.id)
            .cloned()
            .unwrap_or_default())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_core::{AssetClass, Order, OrderType, Side, Venue};
    use chrono::Utc;
    use rust_decimal_macros::dec;

    fn sample_order() -> Order {
        Order {
            reduce_only: false,
            id: OrderId(Uuid::new_v4()),
            exchange_order_id: None,
            symbol: "BTCUSDT".to_string(),
            venue: Venue::Binance,
            asset_class: AssetClass::Spot,
            side: Side::Buy,
            order_type: OrderType::Market,
            quantity: dec!(1),
            price: None,
            stop_price: None,
            leverage: None,
            margin_mode: None,
            filled_quantity: dec!(0),
            status: OrderStatus::New,
            created_at: Utc::now(),
            updated_at: Utc::now(),
        }
    }

    #[tokio::test]
    async fn submit_order_defaults_to_accepted_with_a_generated_exchange_order_id() {
        let gateway = MockExecutionGateway::new();
        let order = sample_order();
        let outcome = gateway.submit_order(&order).await;
        assert!(matches!(outcome, GatewayOutcome::Accepted { .. }));
    }

    #[tokio::test]
    async fn programmed_submit_outcome_is_consumed_once() {
        let gateway = MockExecutionGateway::new();
        gateway.program_next_submit_outcome(GatewayOutcome::Rejected {
            reason: "insufficient balance".to_string(),
        });
        let order = sample_order();

        let first = gateway.submit_order(&order).await;
        assert_eq!(
            first,
            GatewayOutcome::Rejected {
                reason: "insufficient balance".to_string()
            }
        );

        // Second call: no programmed outcome left, defaults to Accepted.
        let second = gateway.submit_order(&sample_order()).await;
        assert!(matches!(second, GatewayOutcome::Accepted { .. }));
    }

    #[tokio::test]
    async fn set_exchange_state_and_query_all_open_orders_reflect_it() {
        let gateway = MockExecutionGateway::new();
        let order = sample_order();
        gateway.submit_order(&order).await;

        gateway.set_exchange_state(order.id, OrderStatus::Filled);

        let open_orders = gateway
            .query_all_open_orders(AssetClass::Spot)
            .await
            .unwrap();
        // Filled is a terminal state -- no longer "open".
        assert!(open_orders.iter().all(|(id, _, _)| *id != order.id));
    }

    #[tokio::test]
    async fn query_all_open_orders_includes_new_and_partially_filled_only() {
        let gateway = MockExecutionGateway::new();
        let order1 = sample_order();
        let order2 = sample_order();
        gateway.submit_order(&order1).await;
        gateway.submit_order(&order2).await;
        gateway.set_exchange_state(order2.id, OrderStatus::PartiallyFilled);

        let open_orders = gateway
            .query_all_open_orders(AssetClass::Spot)
            .await
            .unwrap();
        assert_eq!(open_orders.len(), 2);
        assert!(open_orders.iter().any(|(id, _, _)| *id == order1.id));
        assert!(open_orders.iter().any(|(id, _, _)| *id == order2.id));
    }

    #[tokio::test]
    async fn query_order_status_returns_none_for_unknown_exchange_order_id() {
        let gateway = MockExecutionGateway::new();
        let mut order = sample_order();
        order.exchange_order_id = Some("never-submitted".to_string());
        let result = gateway.query_order_status(&order).await.unwrap();
        assert_eq!(result, None);
    }

    #[tokio::test]
    async fn amend_order_accepts_open_limit_order_and_rejects_terminal() {
        let gateway = MockExecutionGateway::new();
        let mut order = sample_order();
        order.order_type = OrderType::Limit;
        order.price = Some(dec!(50000));
        let GatewayOutcome::Accepted { exchange_order_id } = gateway.submit_order(&order).await
        else {
            panic!("expected Accepted");
        };
        let mut order_with_id = order.clone();
        order_with_id.exchange_order_id = Some(exchange_order_id.clone());
        assert!(gateway.supports_amend_order(&order_with_id));

        let amend = OrderAmend {
            new_quantity: Some(rust_decimal::Decimal::new(2, 0)),
            new_price: Some(rust_decimal::Decimal::new(51000, 0)),
        };
        let outcome = gateway.amend_order(&order_with_id, &amend).await;
        assert_eq!(
            outcome,
            GatewayOutcome::Accepted {
                exchange_order_id: exchange_order_id.clone()
            }
        );

        gateway.set_next_amend_outcome(GatewayOutcome::Uncertain {
            reason: "timeout".into(),
        });
        assert!(matches!(
            gateway.amend_order(&order_with_id, &amend).await,
            GatewayOutcome::Uncertain { .. }
        ));

        let _ = gateway.cancel_order(&order_with_id).await;
        assert!(matches!(
            gateway.amend_order(&order_with_id, &amend).await,
            GatewayOutcome::Rejected { .. }
        ));
    }

    #[tokio::test]
    async fn cancel_order_marks_it_cancelled_by_default() {
        let gateway = MockExecutionGateway::new();
        let order = sample_order();
        let outcome = gateway.submit_order(&order).await;
        let GatewayOutcome::Accepted { exchange_order_id } = outcome else {
            panic!("expected Accepted");
        };
        let mut order_with_id = order.clone();
        order_with_id.exchange_order_id = Some(exchange_order_id.clone());

        let cancel_outcome = gateway.cancel_order(&order_with_id).await;
        assert!(matches!(cancel_outcome, GatewayOutcome::Accepted { .. }));

        let status = gateway.query_order_status(&order_with_id).await.unwrap();
        assert_eq!(status, Some(OrderStatus::Cancelled));
    }

    #[tokio::test]
    async fn query_fills_for_order_returns_programmed_fills() {
        use crate::gateway::ExchangeFill;

        let gateway = MockExecutionGateway::new();
        let order = sample_order();
        gateway.submit_order(&order).await;

        let fill = ExchangeFill {
            exchange_trade_id: "T1".to_string(),
            price: dec!(65000),
            quantity: dec!(0.5),
            fee: dec!(1.2),
            fee_currency: Some("USDT".to_string()),
            filled_at: Utc::now(),
        };
        gateway.set_fills_for_order(order.id, vec![fill.clone()]);

        let fills = gateway.query_fills_for_order(&order).await.unwrap();
        assert_eq!(fills, vec![fill]);
    }

    #[tokio::test]
    async fn query_fills_for_order_returns_empty_when_none_programmed() {
        let gateway = MockExecutionGateway::new();
        let order = sample_order();
        gateway.submit_order(&order).await;

        let fills = gateway.query_fills_for_order(&order).await.unwrap();
        assert!(fills.is_empty());
    }

    #[tokio::test]
    async fn query_all_open_orders_filters_by_asset_class() {
        let gateway = MockExecutionGateway::new();
        let mut spot_order = sample_order();
        spot_order.asset_class = AssetClass::Spot;
        let mut perp_order = sample_order();
        perp_order.asset_class = AssetClass::Perpetual;
        gateway.submit_order(&spot_order).await;
        gateway.submit_order(&perp_order).await;

        let spot_open = gateway
            .query_all_open_orders(AssetClass::Spot)
            .await
            .unwrap();
        assert_eq!(spot_open.len(), 1);
        assert_eq!(spot_open[0].0, spot_order.id);

        let perp_open = gateway
            .query_all_open_orders(AssetClass::Perpetual)
            .await
            .unwrap();
        assert_eq!(perp_open.len(), 1);
        assert_eq!(perp_open[0].0, perp_order.id);
    }
}
