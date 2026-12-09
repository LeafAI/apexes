//! Manual, opt-in integration test against real Binance Testnet
//! (https://testnet.binance.vision). NOT run by default `cargo test` --
//! requires real testnet API credentials, which this codebase never
//! auto-loads (see `apexes-gateway-binance`'s design: `BinanceGatewayConfig`
//! has no env-var/config-file loading in production code). Run with:
//!
//!   export APEXES_BINANCE_TESTNET_API_KEY=...
//!   export APEXES_BINANCE_TESTNET_API_SECRET=...
//!   cargo test -p apexes-gateway-binance --test live_testnet -- --ignored

use apexes_core::{AssetClass, Order, OrderId, OrderStatus, OrderType, Side, Venue};
use apexes_gateway_binance::{
    ApiFamily, BinanceExecutionGateway, BinanceGatewayConfig, BinanceNetwork, BinanceRestClient,
};
use apexes_oms::{ExecutionGateway, GatewayOutcome, SpotEvidenceSource};
use apexes_strategy::{OrderIntent, OrderRouting};
use chrono::Utc;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use uuid::Uuid;

fn testnet_config() -> BinanceGatewayConfig {
    BinanceGatewayConfig {
        api_key: std::env::var("APEXES_BINANCE_TESTNET_API_KEY")
            .expect("set APEXES_BINANCE_TESTNET_API_KEY to run this ignored test"),
        api_secret: std::env::var("APEXES_BINANCE_TESTNET_API_SECRET")
            .expect("set APEXES_BINANCE_TESTNET_API_SECRET to run this ignored test"),
        spot_base_url: "https://testnet.binance.vision".to_string(),
        futures_base_url: "https://testnet.binancefuture.com".to_string(),
        recv_window_ms: 5000,
    }
}

/// Fetches the current BTCUSDT price from Binance Testnet's public,
/// unauthenticated `ticker/price` endpoint and derives a limit price
/// far enough below it to rest indefinitely without filling, while
/// staying inside Binance's `PERCENT_PRICE_BY_SIDE` filter (a buy must
/// be >= 0.5x the 5-minute weighted average price) and above the
/// `NOTIONAL` filter's minimum (`price * quantity >= 5 USDT`, checked
/// against the `qty` this function is called with).
///
/// A fixed price literal (e.g. `1000`) would be rejected outright:
/// Binance Testnet's BTCUSDT `NOTIONAL` filter requires >= 5 USDT
/// notional, and `PERCENT_PRICE_BY_SIDE`'s buy-side floor is ~0.5x the
/// live average price (tens of thousands of dollars at any point since
/// 2017) -- both filters reject at submission time, which is why these
/// tests previously failed when actually run with credentials (see
/// Task 21's review). Using 0.6x of the live price stays safely above
/// the 0.5x floor (leaving margin for the average price moving between
/// this fetch and order submission) while remaining far enough below
/// market to avoid filling during a test run.
async fn safe_resting_limit_price(spot_base_url: &str, qty: rust_decimal::Decimal) -> Decimal {
    let url = format!("{spot_base_url}/api/v3/ticker/price?symbol=BTCUSDT");
    let body = reqwest::get(&url)
        .await
        .expect("failed to reach Binance Testnet's public ticker/price endpoint")
        .text()
        .await
        .expect("failed to read ticker/price response body");

    #[derive(serde::Deserialize)]
    struct TickerPrice {
        price: String,
    }
    let ticker: TickerPrice = serde_json::from_str(&body)
        .unwrap_or_else(|error| panic!("parse error: {error}; body={body}"));
    let last_price: Decimal = ticker
        .price
        .parse()
        .unwrap_or_else(|error| panic!("could not parse ticker price {:?}: {error}", ticker.price));

    let price = (last_price * dec!(0.6)).round_dp(2);
    let notional = price * qty;
    assert!(
        notional >= dec!(5),
        "derived price {price} * qty {qty} = {notional} notional, below Binance's 5 USDT NOTIONAL minimum -- increase qty"
    );
    price
}

#[tokio::test]
#[ignore]
async fn submit_and_cancel_a_limit_order_far_from_market_price_on_spot_testnet() {
    let gateway = BinanceExecutionGateway::new(testnet_config());
    assert!(
        gateway
            .last_prices(&["BTCUSDT".to_string()])
            .await
            .contains_key("BTCUSDT")
    );

    // A limit price derived from the live testnet price (see
    // `safe_resting_limit_price`'s doc comment): far enough below
    // market to rest indefinitely without filling, but not so far that
    // Binance's own PERCENT_PRICE_BY_SIDE/NOTIONAL submission filters
    // reject it outright (a fixed literal like 1000 would be rejected
    // -- see Task 21's review).
    let quantity = dec!(0.001);
    let price = safe_resting_limit_price("https://testnet.binance.vision", quantity).await;
    let order = Order {
        reduce_only: false,
        id: OrderId(Uuid::new_v4()),
        exchange_order_id: None,
        symbol: "BTCUSDT".to_string(),
        venue: Venue::Binance,
        asset_class: AssetClass::Spot,
        side: Side::Buy,
        order_type: OrderType::Limit,
        quantity,
        price: Some(price),
        stop_price: None,
        leverage: None,
        margin_mode: None,
        filled_quantity: dec!(0),
        status: OrderStatus::New,
        created_at: Utc::now(),
        updated_at: Utc::now(),
    };

    let outcome = gateway.submit_order(&order).await;
    let GatewayOutcome::Accepted { exchange_order_id } = outcome else {
        panic!("expected Accepted, got {outcome:?}");
    };

    let mut order_with_id = order.clone();
    order_with_id.exchange_order_id = Some(exchange_order_id.clone());

    // The testnet's order lookup can lag a moment behind placement (it
    // sometimes answers "Order does not exist" for an order it just
    // accepted), so poll briefly. Production reconcile treats that answer as
    // "log and retry", never as an order that is gone.
    let mut status = Ok(None);
    for _ in 0..10 {
        status = gateway.query_order_status(&order_with_id).await;
        if matches!(status, Ok(Some(_))) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    }
    // Cancel on every path, including a failed assertion below: a resting
    // order left on the shared testnet account makes the next live engine
    // refuse to start ("exchange has open orders with no local record").
    let cancel_outcome = gateway.cancel_order(&order_with_id).await;
    println!("exchange_order_id={exchange_order_id} status={status:?} cancel={cancel_outcome:?}");
    assert_eq!(status.unwrap(), Some(OrderStatus::New));
    assert!(matches!(cancel_outcome, GatewayOutcome::Accepted { .. }));
}

#[tokio::test]
#[ignore]
async fn query_all_open_orders_returns_the_order_just_placed() {
    let gateway = BinanceExecutionGateway::new(testnet_config());
    assert!(
        gateway
            .last_prices(&["BTCUSDT".to_string()])
            .await
            .contains_key("BTCUSDT")
    );

    let quantity = dec!(0.001);
    let price = safe_resting_limit_price("https://testnet.binance.vision", quantity).await;
    let order = Order {
        reduce_only: false,
        id: OrderId(Uuid::new_v4()),
        exchange_order_id: None,
        symbol: "BTCUSDT".to_string(),
        venue: Venue::Binance,
        asset_class: AssetClass::Spot,
        side: Side::Buy,
        order_type: OrderType::Limit,
        quantity,
        price: Some(price),
        stop_price: None,
        leverage: None,
        margin_mode: None,
        filled_quantity: dec!(0),
        status: OrderStatus::New,
        created_at: Utc::now(),
        updated_at: Utc::now(),
    };

    let outcome = gateway.submit_order(&order).await;
    assert!(matches!(outcome, GatewayOutcome::Accepted { .. }));

    let open_orders = gateway
        .query_all_open_orders(AssetClass::Spot)
        .await
        .unwrap();
    assert!(open_orders.iter().any(|(id, _, _)| *id == order.id));

    // Clean up: cancel it so it doesn't linger on the testnet account
    // across repeated runs of this test.
    let exchange_order_id = open_orders
        .iter()
        .find(|(id, _, _)| *id == order.id)
        .and_then(|(_, exchange_id, _)| exchange_id.clone());
    let mut order_with_id = order.clone();
    order_with_id.exchange_order_id = exchange_order_id;
    gateway.cancel_order(&order_with_id).await;
}

/// The Spot user-data stream over the WebSocket API, against the real
/// testnet and through the real gateway: subscribing must succeed, and the
/// updates for an order this test places and cancels must arrive keyed by
/// OUR client order id (including the cancel, which Binance reports under a
/// different `c` and puts our id in `C`).
#[tokio::test]
#[ignore]
async fn spot_user_data_stream_delivers_updates_for_our_order_through_the_gateway() {
    use apexes_core::binance_network::BinanceNetwork;
    use futures::StreamExt;

    let gateway = BinanceExecutionGateway::for_network(
        BinanceNetwork::Testnet,
        std::env::var("APEXES_BINANCE_TESTNET_API_KEY")
            .expect("set APEXES_BINANCE_TESTNET_API_KEY to run this ignored test"),
        std::env::var("APEXES_BINANCE_TESTNET_API_SECRET")
            .expect("set APEXES_BINANCE_TESTNET_API_SECRET to run this ignored test"),
    );
    assert!(
        gateway
            .last_prices(&["BTCUSDT".to_string()])
            .await
            .contains_key("BTCUSDT")
    );
    let (_handle, stream) = gateway
        .start_user_data_stream()
        .await
        .expect("the Spot user-data subscription must succeed on testnet");
    futures::pin_mut!(stream);

    let quantity = dec!(0.001);
    let price =
        safe_resting_limit_price(BinanceNetwork::Testnet.endpoints().spot_rest, quantity).await;
    let order = Order {
        reduce_only: false,
        id: OrderId(Uuid::new_v4()),
        exchange_order_id: None,
        symbol: "BTCUSDT".to_string(),
        venue: Venue::Binance,
        asset_class: AssetClass::Spot,
        side: Side::Buy,
        order_type: OrderType::Limit,
        quantity,
        price: Some(price),
        stop_price: None,
        leverage: None,
        margin_mode: None,
        filled_quantity: dec!(0),
        status: OrderStatus::New,
        created_at: Utc::now(),
        updated_at: Utc::now(),
    };
    let outcome = gateway.submit_order(&order).await;
    let GatewayOutcome::Accepted { exchange_order_id } = outcome else {
        panic!("the resting order must be accepted, got {outcome:?}");
    };

    let wait = std::time::Duration::from_secs(15);
    let new_update = tokio::time::timeout(wait, async {
        while let Some(update) = stream.next().await {
            if update.client_order_id == order.id && update.status == OrderStatus::New {
                return update;
            }
        }
        panic!("stream ended");
    })
    .await
    .expect("a NEW update for our order within 15s");
    assert_eq!(
        new_update.exchange_order_id.as_deref(),
        Some(exchange_order_id.as_str())
    );

    let mut with_id = order.clone();
    with_id.exchange_order_id = Some(exchange_order_id);
    gateway.cancel_order(&with_id).await;

    tokio::time::timeout(wait, async {
        while let Some(update) = stream.next().await {
            if update.client_order_id == order.id && update.status == OrderStatus::Cancelled {
                return;
            }
        }
        panic!("stream ended");
    })
    .await
    .expect("a CANCELED update keyed by OUR order id within 15s");
}

/// Qualifies managed Spot fee/order-type preflight against the real Testnet
/// account and the exchange's order-test endpoint. POST /api/v3/order/test
/// validates exact order parameters and returns per-order commission evidence,
/// but Binance does not send the order to its matching engine. These tests
/// never call POST /api/v3/order, so they cannot create or fill an order.
async fn safe_maker_sell_price(spot_base_url: &str, qty: Decimal) -> Decimal {
    let url = format!("{spot_base_url}/api/v3/ticker/bookTicker?symbol=BTCUSDT");
    let body = reqwest::get(&url)
        .await
        .expect("read Testnet best bid")
        .error_for_status()
        .expect("successful Testnet best-bid response")
        .text()
        .await
        .expect("read Testnet best-bid body");
    let ticker: serde_json::Value = serde_json::from_str(&body).expect("valid book ticker JSON");
    let bid: Decimal = ticker["bidPrice"]
        .as_str()
        .expect("best bid price")
        .parse()
        .expect("decimal best bid");
    // Place the post-only sell just above the observed bid. Ceiling to a
    // whole USDT is aligned with BTCUSDT's finer price tick and avoids a
    // rounded-down price that could cross the bid during the test.
    let cap = (bid * dec!(1.001)).ceil();
    assert!(cap > bid, "maker sell cap must rest above the observed bid");
    assert!(
        cap * qty >= dec!(5),
        "maker sell notional below Testnet minimum"
    );
    cap
}

#[tokio::test]
#[ignore]
async fn spot_limit_maker_sell_testnet_order_test_accepts_post_only_cap_without_order() {
    let config = testnet_config();
    let gateway = BinanceExecutionGateway::for_network(
        BinanceNetwork::Testnet,
        config.api_key.clone(),
        config.api_secret.clone(),
    );
    let rest = BinanceRestClient::new(config);
    let quantity = dec!(0.001);
    let price = safe_maker_sell_price("https://testnet.binance.vision", quantity).await;
    let intent = OrderIntent {
        reduce_only: false,
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        asset_class: AssetClass::Spot,
        side: Side::Sell,
        order_type: OrderType::LimitMaker,
        quantity,
        price: Some(price),
        stop_price: None,
        execution_algo: None,
        routing: OrderRouting::Fixed,
        leverage: None,
        margin_mode: None,
    };
    let warmup = gateway.last_prices(&["BTCUSDT".to_string()]).await;
    assert!(warmup.contains_key("BTCUSDT"));
    rest.public_get("/api/v3/ticker/price", "symbol=BTCUSDT")
        .await
        .expect("warm Testnet REST TLS connection");
    let open_before = gateway
        .account_open_order_count()
        .await
        .expect("read open orders before");
    let (maker_quantity, maker_price) = match gateway.spot_preflight(&intent).await {
        Ok(evidence) => {
            assert_eq!(evidence.price, Some(price));
            assert_eq!(evidence.reference_price, price);
            assert_eq!(evidence.market_buy_cap, None);
            (evidence.quantity, evidence.price.expect("maker price"))
        }
        Err(reason)
            if reason.contains("invalid discount asset for enabled discount")
                && reason.contains("account=true, symbol=true") =>
        {
            // Some Testnet accounts advertise an unusable discount asset.
            // Keep the exchange's post-only order-test independent of that
            // known account-commission fixture limitation.
            (quantity, price)
        }
        Err(reason) => panic!("unexpected maker sell preflight refusal: {reason}"),
    };

    let params = format!(
        "symbol=BTCUSDT&side=SELL&type=LIMIT_MAKER&quantity={}&price={}&newClientOrderId={}&computeCommissionRates=true",
        maker_quantity.normalize(),
        maker_price.normalize(),
        Uuid::new_v4()
    );
    let (status, body) = rest
        .signed_request("POST", ApiFamily::Spot, "/api/v3/order/test", &params)
        .await
        .expect("validate LIMIT_MAKER through Testnet order-test");
    assert!(
        status.is_success(),
        "LIMIT_MAKER order-test returned {status}: {body}"
    );
    let response: serde_json::Value = serde_json::from_str(&body).expect("order-test JSON");
    for key in [
        "standardCommissionForOrder",
        "specialCommissionForOrder",
        "taxCommissionForOrder",
    ] {
        assert!(
            response[key]["maker"].as_str().is_some(),
            "missing maker {key}"
        );
        assert!(
            response[key]["taker"].as_str().is_some(),
            "missing taker {key}"
        );
    }
    let open_after = gateway
        .account_open_order_count()
        .await
        .expect("read open orders after");
    assert_eq!(
        open_before, open_after,
        "order-test must not create or cancel an order"
    );
}

#[tokio::test]
#[ignore]
async fn spot_fee_preflight_matches_testnet_order_test_without_creating_an_order() {
    let config = testnet_config();
    let gateway = BinanceExecutionGateway::for_network(
        BinanceNetwork::Testnet,
        config.api_key.clone(),
        config.api_secret.clone(),
    );
    let rest = BinanceRestClient::new(config);
    let quantity = dec!(0.001);
    let price = safe_resting_limit_price("https://testnet.binance.vision", quantity).await;
    let intent = OrderIntent {
        reduce_only: false,
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        asset_class: AssetClass::Spot,
        side: Side::Buy,
        order_type: OrderType::Limit,
        quantity,
        price: Some(price),
        stop_price: None,
        execution_algo: None,
        routing: OrderRouting::Fixed,
        leverage: None,
        margin_mode: None,
    };

    // Warm the shared HTTP client's Testnet TLS connection before the
    // signed clock preflight; a cold handshake can exceed the client's
    // deliberately strict one-second clock-sample deadline.
    let warmup_prices = gateway.last_prices(&["BTCUSDT".to_string()]).await;
    assert!(
        warmup_prices.contains_key("BTCUSDT"),
        "fetch a public Testnet price before signed clock sampling"
    );

    rest.public_get("/api/v3/ticker/price", "symbol=BTCUSDT")
        .await
        .expect("warm Testnet REST TLS connection");
    let open_before = gateway
        .account_open_order_count()
        .await
        .expect("read account-wide open-order count before qualification");
    let preflight = gateway.spot_preflight(&intent).await;

    let (status, commission_body) = rest
        .signed_request(
            "GET",
            ApiFamily::Spot,
            "/api/v3/account/commission",
            "symbol=BTCUSDT",
        )
        .await
        .expect("read the authenticated Testnet commission schedule");
    assert!(status.is_success(), "commission query returned {status}");
    let account_commission: serde_json::Value =
        serde_json::from_str(&commission_body).expect("valid account commission JSON");

    match preflight {
        Ok(evidence) => {
            assert_eq!(evidence.base, "BTC");
            assert_eq!(evidence.quote, "USDT");
            assert_eq!(evidence.quantity, quantity);
            assert_eq!(evidence.price, Some(price));
            let discount = &account_commission["discount"];
            let discount_enabled =
                discount["enabledForAccount"] == true && discount["enabledForSymbol"] == true;
            if discount_enabled {
                let asset = discount["discountAsset"]
                    .as_str()
                    .expect("enabled discount has an asset");
                assert_eq!(evidence.commission.discount_asset.as_deref(), Some(asset));
                assert!(evidence.discount_balance.is_some());
            } else {
                assert!(evidence.commission.discount_asset.is_none());
                assert!(evidence.discount_balance.is_none());
            }
        }
        Err(reason)
            if reason.contains("invalid discount asset for enabled discount")
                && reason.contains("account=true, symbol=true") =>
        {
            // Some Testnet accounts advertise discount eligibility without
            // returning a usable asset. The managed gateway must refuse this
            // evidence rather than guess which third-asset balance to reserve.
        }
        Err(reason) => panic!("unexpected managed Spot preflight refusal: {reason}"),
    }

    // Mirror a managed bounded LIMIT IOC. The order-test endpoint validates
    // the exact parameters and returns commissions without matching or
    // creating an exchange order.
    let params = format!(
        "symbol=BTCUSDT&side=BUY&type=LIMIT&timeInForce=IOC&quantity={}&price={}&newClientOrderId={}&computeCommissionRates=true",
        quantity.normalize(),
        price.normalize(),
        Uuid::new_v4(),
    );
    let (status, order_test_body) = rest
        .signed_request("POST", ApiFamily::Spot, "/api/v3/order/test", &params)
        .await
        .expect("validate the bounded LIMIT IOC using Testnet order-test");
    assert!(
        status.is_success(),
        "order-test returned {status}: {order_test_body}"
    );
    let order_test: serde_json::Value =
        serde_json::from_str(&order_test_body).expect("valid order-test commission JSON");

    for (account_key, order_key) in [
        ("standardCommission", "standardCommissionForOrder"),
        ("specialCommission", "specialCommissionForOrder"),
        ("taxCommission", "taxCommissionForOrder"),
    ] {
        for role in ["maker", "taker"] {
            // Binance's order-test response folds the side-specific buyer
            // component into each maker/taker rate; the account endpoint
            // reports those components separately.
            let liquidity_rate = account_commission[account_key][role]
                .as_str()
                .expect("account liquidity commission rate")
                .parse::<Decimal>()
                .expect("decimal account commission");
            let buyer_rate = account_commission[account_key]["buyer"]
                .as_str()
                .expect("account buyer commission rate")
                .parse::<Decimal>()
                .expect("decimal buyer commission");
            let account_rate = liquidity_rate + buyer_rate;
            let order_rate = order_test[order_key][role]
                .as_str()
                .expect("order-test commission rate")
                .parse::<Decimal>()
                .expect("decimal order-test commission");
            assert_eq!(
                account_rate, order_rate,
                "{account_key}.{role} must match the exchange's order-specific rate"
            );
        }
    }
    assert_eq!(account_commission["discount"], order_test["discount"]);

    let open_after = gateway
        .account_open_order_count()
        .await
        .expect("read account-wide open-order count after qualification");
    assert_eq!(
        open_before, open_after,
        "the test-only validation must not create, fill, or cancel an order"
    );
}

fn account_commission_component(
    body: &serde_json::Value,
    category: &str,
    component: &str,
) -> Decimal {
    body[category][component]
        .as_str()
        .expect("account commission component")
        .parse()
        .expect("decimal account commission component")
}

fn expected_sell_discounted_rate(body: &serde_json::Value) -> Decimal {
    let discount = body["discount"]["discount"]
        .as_str()
        .expect("enabled discount multiplier")
        .parse::<Decimal>()
        .expect("decimal discount multiplier");
    ["maker", "taker"]
        .into_iter()
        .map(|role| {
            let standard = account_commission_component(body, "standardCommission", role)
                + account_commission_component(body, "standardCommission", "seller");
            let special = account_commission_component(body, "specialCommission", role)
                + account_commission_component(body, "specialCommission", "seller");
            let tax = account_commission_component(body, "taxCommission", role)
                + account_commission_component(body, "taxCommission", "seller");
            standard * discount + special + tax
        })
        .max()
        .expect("maker and taker commission roles")
}

#[tokio::test]
#[ignore]
async fn spot_limit_maker_sell_preflight_matches_testnet_order_test_without_creating_an_order() {
    use apexes_core::binance_network::BinanceNetwork;

    let config = testnet_config();
    let gateway = BinanceExecutionGateway::for_network(
        BinanceNetwork::Testnet,
        config.api_key.clone(),
        config.api_secret.clone(),
    );
    let rest = BinanceRestClient::new(config);
    let quantity = dec!(0.001);
    let price =
        safe_maker_sell_price(BinanceNetwork::Testnet.endpoints().spot_rest, quantity).await;
    let intent = OrderIntent {
        reduce_only: false,
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        asset_class: AssetClass::Spot,
        side: Side::Sell,
        order_type: OrderType::LimitMaker,
        quantity,
        price: Some(price),
        stop_price: None,
        execution_algo: None,
        routing: OrderRouting::Fixed,
        leverage: None,
        margin_mode: None,
    };

    // Warm the shared Testnet HTTP client before signed requests. This is a
    // read-only qualification: the only POST below is /order/test, which
    // validates the request but never submits it to the matching engine.
    let warmup = gateway.last_prices(&["BTCUSDT".to_string()]).await;
    assert!(warmup.contains_key("BTCUSDT"));
    rest.public_get("/api/v3/ticker/price", "symbol=BTCUSDT")
        .await
        .expect("warm Testnet REST TLS connection");
    let open_before = gateway
        .account_open_order_count()
        .await
        .expect("read open orders before maker sell qualification");
    let preflight = gateway.spot_preflight(&intent).await;
    let (commission_status, commission_body) = rest
        .signed_request(
            "GET",
            ApiFamily::Spot,
            "/api/v3/account/commission",
            "symbol=BTCUSDT",
        )
        .await
        .expect("read authenticated Testnet Spot commission schedule");
    assert!(
        commission_status.is_success(),
        "commission query returned {commission_status}"
    );
    let account_commission: serde_json::Value =
        serde_json::from_str(&commission_body).expect("valid account commission JSON");

    let evidence = match preflight {
        Ok(evidence) => evidence,
        Err(reason)
            if reason.contains("invalid discount asset for enabled discount")
                && reason.contains("account=true, symbol=true") =>
        {
            // Some Testnet accounts expose discount eligibility without a
            // usable asset. Refusal is the expected safe result; do not infer
            // an asset or fall back to an unverified third-token reservation.
            let open_after = gateway
                .account_open_order_count()
                .await
                .expect("read open orders after refused maker sell preflight");
            assert_eq!(open_before, open_after);
            return;
        }
        Err(reason) => panic!("unexpected managed LIMIT_MAKER sell refusal: {reason}"),
    };

    assert_eq!(evidence.base, "BTC");
    assert_eq!(evidence.quote, "USDT");
    assert_eq!(evidence.quantity, quantity);
    assert_eq!(evidence.price, Some(price));
    assert_eq!(evidence.reference_price, price);
    assert_eq!(evidence.market_buy_cap, None);

    let discount = &account_commission["discount"];
    let discount_enabled =
        discount["enabledForAccount"] == true && discount["enabledForSymbol"] == true;
    if discount_enabled {
        let asset = discount["discountAsset"]
            .as_str()
            .expect("enabled discount asset");
        assert_eq!(evidence.commission.discount_asset.as_deref(), Some(asset));
        assert_eq!(
            evidence.commission.discounted_rate,
            expected_sell_discounted_rate(&account_commission),
            "the discount multiplier applies to standard commission only"
        );
        if asset != evidence.base && asset != evidence.quote {
            let balance = evidence
                .discount_balance
                .expect("third-asset fee evidence includes free balance and quote conversion");
            assert!(balance.valid());
            let age = Utc::now() - balance.observed_at;
            assert!(
                age >= chrono::TimeDelta::zero() && age <= chrono::TimeDelta::seconds(5),
                "third-asset quote conversion must be fresh, got age {age}"
            );
        } else {
            assert!(evidence.discount_balance.is_none());
        }
    } else {
        assert!(evidence.commission.discount_asset.is_none());
        assert!(evidence.discount_balance.is_none());
        assert_eq!(
            evidence.commission.discounted_rate,
            evidence.commission.rate
        );
    }

    let params = format!(
        "symbol=BTCUSDT&side=SELL&type=LIMIT_MAKER&quantity={}&price={}&newClientOrderId={}&computeCommissionRates=true",
        quantity.normalize(),
        price.normalize(),
        Uuid::new_v4(),
    );
    let (status, order_test_body) = rest
        .signed_request("POST", ApiFamily::Spot, "/api/v3/order/test", &params)
        .await
        .expect("validate exact post-only sell through Testnet order-test");
    assert!(
        status.is_success(),
        "LIMIT_MAKER order-test returned {status}: {order_test_body}"
    );
    let order_test: serde_json::Value =
        serde_json::from_str(&order_test_body).expect("valid order-test commission JSON");
    for (account_key, order_key) in [
        ("standardCommission", "standardCommissionForOrder"),
        ("specialCommission", "specialCommissionForOrder"),
        ("taxCommission", "taxCommissionForOrder"),
    ] {
        for role in ["maker", "taker"] {
            let account_rate = account_commission_component(&account_commission, account_key, role)
                + account_commission_component(&account_commission, account_key, "seller");
            let order_rate = order_test[order_key][role]
                .as_str()
                .expect("order-test commission role")
                .parse::<Decimal>()
                .expect("decimal order-test commission");
            assert_eq!(account_rate, order_rate, "{account_key}.{role}");
        }
    }
    assert_eq!(account_commission["discount"], order_test["discount"]);

    let open_after = gateway
        .account_open_order_count()
        .await
        .expect("read open orders after maker sell qualification");
    assert_eq!(
        open_before, open_after,
        "order-test must not create, fill, or cancel an exchange order"
    );
}
