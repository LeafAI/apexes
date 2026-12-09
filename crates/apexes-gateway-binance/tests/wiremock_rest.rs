//! Verifies `BinanceExecutionGateway` sends correctly-shaped, correctly-
//! signed HTTP requests, and correctly maps Binance's three response
//! shapes (success / explicit rejection / ambiguous failure) to
//! `GatewayOutcome`, using a local `wiremock` server instead of real
//! Binance endpoints -- no network access required.

use apexes_core::{
    AssetClass, Instrument, MarketType, Order, OrderId, OrderStatus, OrderType, Side, Venue,
};
use apexes_gateway_binance::{BinanceExecutionGateway, BinanceGatewayConfig};
use apexes_oms::{ExecutionGateway, GatewayOutcome, OrderAmend};
use chrono::Utc;
use rust_decimal_macros::dec;
use uuid::Uuid;
use wiremock::matchers::{method, path, query_param};
use wiremock::{Mock, MockServer, ResponseTemplate};

fn sample_order(id: Uuid) -> Order {
    Order {
        reduce_only: false,
        id: OrderId(id),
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

fn reduce_order() -> Order {
    let mut order = sample_order(Uuid::new_v4());
    order.asset_class = AssetClass::Perpetual;
    order.side = Side::Sell;
    order.reduce_only = true;
    order.leverage = Some(dec!(2));
    order.margin_mode = Some(apexes_core::MarginMode::Isolated);
    order
}

fn reduce_ack(order: &Order) -> serde_json::Value {
    serde_json::json!({
        "orderId": 42, "clientOrderId": order.id.0.to_string(),
        "symbol": order.symbol, "side": "SELL", "type": "MARKET",
        "positionSide": "BOTH", "reduceOnly": true,
        "origQty": "1", "price": "0", "status": "NEW", "executedQty": "0"
    })
}

#[tokio::test]
async fn reduce_only_submit_transmits_explicit_flag_without_margin_mutations() {
    let server = MockServer::start().await;
    mount_clock(&server).await;
    let order = reduce_order();
    Mock::given(method("POST"))
        .and(path("/fapi/v1/order"))
        .and(query_param("reduceOnly", "true"))
        .and(query_param("positionSide", "BOTH"))
        .and(query_param("newClientOrderId", order.id.0.to_string()))
        .respond_with(ResponseTemplate::new(200).set_body_json(reduce_ack(&order)))
        .expect(1)
        .mount(&server)
        .await;
    let gateway = gateway_against(&server).await;
    assert!(gateway.supports_reduce_only());
    assert!(
        matches!(gateway.submit_order(&order).await, GatewayOutcome::Accepted { exchange_order_id } if exchange_order_id == "42")
    );
    let requests = server.received_requests().await.unwrap();
    assert_eq!(
        requests
            .iter()
            .filter(|r| r.method.as_str() == "POST")
            .count(),
        1
    );
}

#[tokio::test]
async fn reduce_only_missing_or_false_ack_is_uncertain() {
    for field in [
        "reduceOnly",
        "positionSide",
        "origQty",
        "clientOrderId",
        "price",
    ] {
        let server = MockServer::start().await;
        mount_clock(&server).await;
        let order = reduce_order();
        let mut ack = reduce_ack(&order);
        ack.as_object_mut().unwrap().remove(field);
        Mock::given(method("POST"))
            .and(path("/fapi/v1/order"))
            .respond_with(ResponseTemplate::new(200).set_body_json(ack))
            .expect(1)
            .mount(&server)
            .await;
        assert!(matches!(
            gateway_against(&server).await.submit_order(&order).await,
            GatewayOutcome::Uncertain { .. }
        ));
    }
    let server = MockServer::start().await;
    mount_clock(&server).await;
    let order = reduce_order();
    let mut ack = reduce_ack(&order);
    ack["reduceOnly"] = serde_json::json!(false);
    Mock::given(method("POST"))
        .and(path("/fapi/v1/order"))
        .respond_with(ResponseTemplate::new(200).set_body_json(ack))
        .expect(1)
        .mount(&server)
        .await;
    assert!(matches!(
        gateway_against(&server).await.submit_order(&order).await,
        GatewayOutcome::Uncertain { .. }
    ));
}

#[tokio::test]
async fn reduce_only_invalid_scope_never_sends_request() {
    let server = MockServer::start().await;
    let gateway = gateway_against(&server).await;
    for field in [
        "spot",
        "trigger",
        "invalid-symbol",
        "wrong-venue",
        "too-many-decimals",
    ] {
        let mut order = reduce_order();
        match field {
            "spot" => order.asset_class = AssetClass::Spot,
            "trigger" => order.stop_price = Some(dec!(100)),
            "invalid-symbol" => order.symbol = "BTCUSD".into(),
            "wrong-venue" => order.venue = Venue::Okx,
            _ => order.quantity = dec!(1.000000000000000000001),
        }
        assert!(
            matches!(
                gateway.submit_order(&order).await,
                GatewayOutcome::Rejected { .. }
            ),
            "{field}"
        );
    }
    let spot = gateway_against(&server).await.spot_only();
    assert!(!spot.supports_reduce_only());
    assert!(matches!(
        spot.submit_order(&reduce_order()).await,
        GatewayOutcome::Rejected { .. }
    ));
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn reduce_only_query_and_cancel_bind_original_protection() {
    let server = MockServer::start().await;
    mount_clock(&server).await;
    let mut order = reduce_order();
    order.exchange_order_id = Some("42".into());
    let mut ack = reduce_ack(&order);
    ack["reduceOnly"] = serde_json::json!(false);
    Mock::given(method("GET"))
        .and(path("/fapi/v1/order"))
        .and(query_param("orderId", "42"))
        .respond_with(ResponseTemplate::new(200).set_body_json(ack))
        .expect(1)
        .mount(&server)
        .await;
    let mut canceled = reduce_ack(&order);
    canceled["status"] = serde_json::json!("CANCELED");
    Mock::given(method("DELETE"))
        .and(path("/fapi/v1/order"))
        .and(query_param("orderId", "42"))
        .and(query_param("origClientOrderId", order.id.0.to_string()))
        .respond_with(ResponseTemplate::new(200).set_body_json(canceled))
        .expect(1)
        .mount(&server)
        .await;
    let gateway = gateway_against(&server).await;
    assert!(gateway.query_order_status(&order).await.is_err());
    assert!(
        matches!(gateway.cancel_order(&order).await,GatewayOutcome::Accepted {exchange_order_id} if exchange_order_id=="42")
    );
}

async fn gateway_against(mock_server: &MockServer) -> BinanceExecutionGateway {
    BinanceExecutionGateway::new(BinanceGatewayConfig {
        api_key: "test-api-key".to_string(),
        api_secret: "test-api-secret".to_string(),
        spot_base_url: mock_server.uri(),
        futures_base_url: mock_server.uri(),
        recv_window_ms: 5000,
    })
}

async fn mount_clock(server: &MockServer) {
    for time_path in ["/api/v3/time", "/fapi/v1/time"] {
        wiremock::Mock::given(wiremock::matchers::method("GET"))
            .and(wiremock::matchers::path(time_path))
            .respond_with(|_: &wiremock::Request| {
                wiremock::ResponseTemplate::new(200).set_body_json(
                    serde_json::json!({"serverTime": chrono::Utc::now().timestamp_millis()}),
                )
            })
            .with_priority(1)
            .mount(server)
            .await;
    }
}

fn spot_instrument() -> Instrument {
    Instrument::new(
        "BTCUSDT",
        MarketType::Crypto,
        Venue::Binance,
        AssetClass::Spot,
        Some("BTC".into()),
        Some("USDT".into()),
        dec!(0.01),
        dec!(0.001),
        rust_decimal::Decimal::ONE,
    )
    .unwrap()
}

#[tokio::test]
async fn spot_wallet_snapshot_uses_only_signed_spot_account_and_keeps_locked_distinct() {
    let server = MockServer::start().await;
    mount_clock(&server).await;
    Mock::given(method("GET"))
        .and(path("/api/v3/account"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "balances": [
                {"asset":"BTC","free":"0","locked":"2.25"},
                {"asset":"USDT","free":"100.01","locked":"3.5"},
                {"asset":"BNB","free":"1","locked":"0"}
            ]
        })))
        .expect(1)
        .mount(&server)
        .await;
    let gateway = gateway_against(&server).await;
    let before = Utc::now();
    let snapshot = gateway.spot_wallet_snapshot().await.unwrap();
    let after = Utc::now();
    let view = snapshot.observation(&spot_instrument(), after).unwrap();
    assert!(before <= view.requested_at() && view.received_at() <= after);
    assert_eq!(view.base().free, dec!(0));
    assert_eq!(view.base().locked, dec!(2.25));
    assert_eq!(view.quote().free, dec!(100.01));
    assert_eq!(view.quote().locked, dec!(3.5));
    let requests = server.received_requests().await.unwrap();
    assert!(
        requests
            .iter()
            .all(|r| r.method.as_str() == "GET" && !r.url.path().starts_with("/fapi"))
    );
    let account = requests
        .iter()
        .find(|r| r.url.path() == "/api/v3/account")
        .unwrap();
    assert!(account.headers.contains_key("x-mbx-apikey"));
    assert!(
        account
            .url
            .query_pairs()
            .any(|(k, v)| k == "signature" && !v.is_empty())
    );
}

#[tokio::test]
async fn spot_wallet_snapshot_refuses_invalid_account_data_and_missing_asset() {
    for balances in [
        serde_json::json!([{"asset":"BTC","free":"1","locked":"0"},{"asset":"BTC","free":"2","locked":"0"}]),
        serde_json::json!([{"asset":"BTC","free":"-1","locked":"0"}]),
        serde_json::json!([{"asset":"btc","free":"1","locked":"0"}]),
        serde_json::json!([]),
    ] {
        let server = MockServer::start().await;
        mount_clock(&server).await;
        Mock::given(method("GET"))
            .and(path("/api/v3/account"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(serde_json::json!({"balances":balances})),
            )
            .expect(1)
            .mount(&server)
            .await;
        assert!(
            gateway_against(&server)
                .await
                .spot_wallet_snapshot()
                .await
                .is_err()
        );
    }
    let server = MockServer::start().await;
    mount_clock(&server).await;
    Mock::given(method("GET"))
        .and(path("/api/v3/account"))
        .respond_with(ResponseTemplate::new(200).set_body_json(
            serde_json::json!({"balances":[{"asset":"BTC","free":"1","locked":"0"}]}),
        ))
        .expect(1)
        .mount(&server)
        .await;
    let snapshot = gateway_against(&server)
        .await
        .spot_wallet_snapshot()
        .await
        .unwrap();
    assert!(
        snapshot
            .observation(&spot_instrument(), Utc::now())
            .is_none()
    );
}

#[tokio::test]
async fn spot_fee_schedule_reads_signed_account_commission_and_uses_worst_case_roles() {
    let server = MockServer::start().await;
    mount_clock(&server).await;
    Mock::given(method("GET"))
        .and(path("/api/v3/account/commission"))
        .and(query_param("symbol", "BTCUSDT"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "symbol": "BTCUSDT",
            "standardCommission": {
                "maker": "0.001", "taker": "0.001",
                "buyer": "0.0001", "seller": "0.0002"
            },
            "specialCommission": {
                "maker": "0", "taker": "0", "buyer": "0", "seller": "0"
            },
            "taxCommission": {
                "maker": "0", "taker": "0", "buyer": "0", "seller": "0"
            },
            "discount": {
                "enabledForAccount": true, "enabledForSymbol": true,
                "discountAsset": "BNB", "discount": "0.25"
            }
        })))
        .expect(1)
        .mount(&server)
        .await;
    let gateway = gateway_against(&server).await;
    let before = Utc::now();
    let schedule = gateway.spot_fee_schedule(&spot_instrument()).await.unwrap();
    let after = Utc::now();
    assert_eq!(schedule.symbol, "BTCUSDT");
    assert_eq!(schedule.maker_rate, dec!(0.0012));
    assert_eq!(schedule.taker_rate, dec!(0.0012));
    assert_eq!(schedule.discounted_maker_rate, dec!(0.0003));
    assert_eq!(schedule.discounted_taker_rate, dec!(0.0003));
    assert_eq!(schedule.discount_asset.as_deref(), Some("BNB"));
    assert!(schedule.observed_at >= before && schedule.observed_at <= after);
    assert!(schedule.valid());
    let requests = server.received_requests().await.unwrap();
    let commission_request = requests
        .iter()
        .find(|request| request.url.path() == "/api/v3/account/commission")
        .expect("signed account commission request");
    let query: std::collections::HashMap<_, _> =
        commission_request.url.query_pairs().into_owned().collect();
    assert!(query.contains_key("timestamp"));
    assert!(query.contains_key("signature"));
}

#[tokio::test]
async fn spot_fee_schedule_keeps_discount_unavailable_when_exchange_disables_it() {
    let server = MockServer::start().await;
    mount_clock(&server).await;
    Mock::given(method("GET"))
        .and(path("/api/v3/account/commission"))
        .and(query_param("symbol", "BTCUSDT"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "symbol": "BTCUSDT",
            "standardCommission": {
                "maker": "0.001", "taker": "0.0012",
                "buyer": "0", "seller": "0"
            },
            "specialCommission": {
                "maker": "0", "taker": "0", "buyer": "0", "seller": "0"
            },
            "taxCommission": {
                "maker": "0", "taker": "0", "buyer": "0", "seller": "0"
            },
            "discount": {"enabledForAccount": false, "enabledForSymbol": false}
        })))
        .expect(1)
        .mount(&server)
        .await;
    let gateway = gateway_against(&server).await;
    let schedule = gateway.spot_fee_schedule(&spot_instrument()).await.unwrap();
    assert_eq!(schedule.discount_asset, None);
    assert_eq!(schedule.discounted_maker_rate, schedule.maker_rate);
    assert_eq!(schedule.discounted_taker_rate, schedule.taker_rate);
    assert!(schedule.valid());
}

#[tokio::test]
async fn spot_fee_schedule_refuses_negative_commission_components() {
    let server = MockServer::start().await;
    mount_clock(&server).await;
    Mock::given(method("GET"))
        .and(path("/api/v3/account/commission"))
        .and(query_param("symbol", "BTCUSDT"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "symbol": "BTCUSDT",
            "standardCommission": {
                "maker": "-0.001", "taker": "0.001",
                "buyer": "0", "seller": "0"
            },
            "specialCommission": {
                "maker": "0", "taker": "0", "buyer": "0", "seller": "0"
            },
            "taxCommission": {
                "maker": "0", "taker": "0", "buyer": "0", "seller": "0"
            },
            "discount": {"enabledForAccount": false, "enabledForSymbol": false}
        })))
        .expect(1)
        .mount(&server)
        .await;
    let gateway = gateway_against(&server).await;
    assert!(gateway.spot_fee_schedule(&spot_instrument()).await.is_err());
}

#[tokio::test]
async fn spot_fee_schedule_refuses_non_spot_instrument_before_network_io() {
    let server = MockServer::start().await;
    let gateway = gateway_against(&server).await;
    let mut instrument = spot_instrument();
    instrument.asset_class = AssetClass::Perpetual;
    assert!(gateway.spot_fee_schedule(&instrument).await.is_err());
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn authoritative_execution_snapshot_requires_identity_and_cumulative_quantity() {
    let server = MockServer::start().await;
    mount_clock(&server).await;
    let mut order = sample_order(Uuid::new_v4());
    order.exchange_order_id = Some("12345".into());
    Mock::given(method("GET")).and(path("/api/v3/order"))
        .and(query_param("symbol", "BTCUSDT")).and(query_param("orderId", "12345"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "orderId": 12345, "symbol": "BTCUSDT", "clientOrderId": order.id.0.to_string(), "side": "BUY", "origQty": "1", "status": "PARTIALLY_FILLED", "executedQty": "0.25"
        }))).expect(1).mount(&server).await;
    let gateway = gateway_against(&server).await;
    let snapshot = gateway.query_order_execution(&order).await.unwrap();
    assert_eq!(snapshot.status, OrderStatus::PartiallyFilled);
    assert_eq!(snapshot.executed_quantity, dec!(0.25));
}

#[tokio::test]
async fn bounded_market_buy_uses_limit_ioc_and_original_client_id() {
    let server = MockServer::start().await;
    mount_clock(&server).await;
    let order = sample_order(Uuid::new_v4());
    Mock::given(method("POST"))
        .and(path("/api/v3/order"))
        .and(query_param("newClientOrderId", order.id.0.to_string()))
        .and(query_param("type", "LIMIT"))
        .and(query_param("timeInForce", "IOC"))
        .and(query_param("quantity", "1"))
        .and(query_param("price", "100"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(serde_json::json!({"orderId":12345,"symbol":"BTCUSDT","clientOrderId":order.id.0.to_string()})),
        )
        .expect(1)
        .mount(&server)
        .await;
    let gateway = gateway_against(&server).await;
    assert_eq!(
        gateway.submit_bounded_spot_buy(&order, dec!(100)).await,
        GatewayOutcome::Accepted {
            exchange_order_id: "12345".into()
        }
    );
    assert!(matches!(
        gateway.submit_bounded_spot_buy(&order, dec!(0)).await,
        GatewayOutcome::Rejected { .. }
    ));
    let mut sell = order.clone();
    sell.side = Side::Sell;
    assert!(matches!(
        gateway.submit_bounded_spot_buy(&sell, dec!(100)).await,
        GatewayOutcome::Rejected { .. }
    ));
    assert_eq!(order.order_type, OrderType::Market);
    assert!(order.price.is_none());
}

#[tokio::test]
async fn limit_maker_sell_uses_post_only_wire_type_without_time_in_force() {
    let server = MockServer::start().await;
    mount_clock(&server).await;
    let mut order = sample_order(Uuid::new_v4());
    order.side = Side::Sell;
    order.order_type = OrderType::LimitMaker;
    order.price = Some(dec!(110));
    let client_order_id = order.id.0.to_string();
    Mock::given(method("POST"))
        .and(path("/api/v3/order"))
        .and(query_param("newClientOrderId", client_order_id.clone()))
        .and(query_param("type", "LIMIT_MAKER"))
        .and(query_param("quantity", "1"))
        .and(query_param("price", "110"))
        .respond_with(move |request: &wiremock::Request| {
            assert!(
                !request
                    .url
                    .query()
                    .unwrap_or_default()
                    .contains("timeInForce")
            );
            ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "orderId": 54321, "symbol": "BTCUSDT", "clientOrderId": client_order_id
            }))
        })
        .expect(1)
        .mount(&server)
        .await;
    let gateway = gateway_against(&server).await;
    assert_eq!(
        gateway.submit_order(&order).await,
        GatewayOutcome::Accepted {
            exchange_order_id: "54321".into()
        }
    );
}

#[tokio::test]
async fn futures_gateway_refuses_spot_only_limit_maker_before_network_io() {
    let server = MockServer::start().await;
    let gateway = gateway_against(&server).await;
    let mut order = sample_order(Uuid::new_v4());
    order.asset_class = AssetClass::Perpetual;
    order.side = Side::Sell;
    order.order_type = OrderType::LimitMaker;
    order.price = Some(dec!(110));
    let outcome = gateway.submit_order(&order).await;
    assert_eq!(
        outcome,
        GatewayOutcome::Rejected {
            reason: "LIMIT_MAKER is Spot-only".into(),
        }
    );
    assert_eq!(server.received_requests().await.unwrap().len(), 0);
}

#[tokio::test]
async fn submit_order_sends_signed_request_with_client_order_id() {
    let mock_server = MockServer::start().await;
    mount_clock(&mock_server).await;
    let order_id = Uuid::new_v4();

    Mock::given(method("POST"))
        .and(path("/api/v3/order"))
        .and(query_param("newClientOrderId", order_id.to_string()))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "orderId": 12345, "symbol":"BTCUSDT", "clientOrderId":order_id.to_string()
        })))
        .expect(1)
        .mount(&mock_server)
        .await;

    let gateway = gateway_against(&mock_server).await;
    let outcome = gateway.submit_order(&sample_order(order_id)).await;

    assert_eq!(
        outcome,
        GatewayOutcome::Accepted {
            exchange_order_id: "12345".to_string()
        }
    );
}

#[tokio::test]
async fn submit_order_request_includes_a_signature_parameter() {
    let mock_server = MockServer::start().await;
    mount_clock(&mock_server).await;
    let order_id = Uuid::new_v4();

    Mock::given(method("POST"))
        .and(path("/api/v3/order"))
        .respond_with(move |request: &wiremock::Request| {
            let query = request.url.query().unwrap_or_default();
            assert!(
                query.contains("signature="),
                "request query string must include a signature parameter, got: {query}"
            );
            assert!(
                query.contains("timestamp="),
                "request query string must include a timestamp parameter, got: {query}"
            );
            ResponseTemplate::new(200).set_body_json(serde_json::json!({ "orderId": 1, "symbol":"BTCUSDT", "clientOrderId":order_id.to_string() }))
        })
        .expect(1)
        .mount(&mock_server)
        .await;

    let gateway = gateway_against(&mock_server).await;
    gateway.submit_order(&sample_order(order_id)).await;
}

#[tokio::test]
async fn submit_order_maps_explicit_binance_rejection_to_rejected_outcome() {
    let mock_server = MockServer::start().await;
    mount_clock(&mock_server).await;
    let order_id = Uuid::new_v4();

    Mock::given(method("POST"))
        .and(path("/api/v3/order"))
        .respond_with(ResponseTemplate::new(400).set_body_json(serde_json::json!({
            "code": -2010,
            "msg": "Account has insufficient balance for requested action."
        })))
        .expect(1)
        .mount(&mock_server)
        .await;

    let gateway = gateway_against(&mock_server).await;
    let outcome = gateway.submit_order(&sample_order(order_id)).await;

    assert!(matches!(outcome, GatewayOutcome::Rejected { .. }));
    if let GatewayOutcome::Rejected { reason } = outcome {
        assert!(reason.contains("insufficient balance"));
    }
}

#[tokio::test]
async fn submit_order_maps_server_error_to_uncertain_outcome() {
    let mock_server = MockServer::start().await;
    mount_clock(&mock_server).await;
    let order_id = Uuid::new_v4();

    Mock::given(method("POST"))
        .and(path("/api/v3/order"))
        .respond_with(ResponseTemplate::new(500).set_body_string("internal server error"))
        .expect(1)
        .mount(&mock_server)
        .await;

    let gateway = gateway_against(&mock_server).await;
    let outcome = gateway.submit_order(&sample_order(order_id)).await;

    assert!(matches!(outcome, GatewayOutcome::Uncertain { .. }));
}

#[tokio::test]
async fn submit_order_maps_unparseable_success_body_to_uncertain_outcome() {
    let mock_server = MockServer::start().await;
    mount_clock(&mock_server).await;
    let order_id = Uuid::new_v4();

    Mock::given(method("POST"))
        .and(path("/api/v3/order"))
        .respond_with(ResponseTemplate::new(200).set_body_string("not json"))
        .expect(1)
        .mount(&mock_server)
        .await;

    let gateway = gateway_against(&mock_server).await;
    let outcome = gateway.submit_order(&sample_order(order_id)).await;

    assert!(matches!(outcome, GatewayOutcome::Uncertain { .. }));
}

#[tokio::test]
async fn submit_order_routes_perpetual_orders_to_futures_path() {
    let mock_server = MockServer::start().await;
    mount_clock(&mock_server).await;
    let order_id = Uuid::new_v4();
    let mut order = sample_order(order_id);
    order.asset_class = AssetClass::Perpetual;

    Mock::given(method("POST"))
        .and(path("/fapi/v1/order"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "orderId": 999
        })))
        .expect(1)
        .mount(&mock_server)
        .await;

    let gateway = gateway_against(&mock_server).await;
    let outcome = gateway.submit_order(&order).await;

    assert_eq!(
        outcome,
        GatewayOutcome::Accepted {
            exchange_order_id: "999".to_string()
        }
    );
}

#[tokio::test]
async fn query_all_open_orders_parses_client_order_id_back_into_order_id() {
    let mock_server = MockServer::start().await;
    mount_clock(&mock_server).await;
    let order_id = Uuid::new_v4();

    Mock::given(method("GET"))
        .and(path("/api/v3/openOrders"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([
            {
                "orderId": 555,
                "clientOrderId": order_id.to_string(),
                "status": "PARTIALLY_FILLED"
            }
        ])))
        .expect(1)
        .mount(&mock_server)
        .await;

    let gateway = gateway_against(&mock_server).await;
    let open_orders = gateway
        .query_all_open_orders(AssetClass::Spot)
        .await
        .unwrap();

    assert_eq!(open_orders.len(), 1);
    assert_eq!(open_orders[0].0, OrderId(order_id));
    assert_eq!(open_orders[0].1, Some("555".to_string()));
    assert_eq!(open_orders[0].2, OrderStatus::PartiallyFilled);
}

// Regression test for the final whole-branch review's Critical finding:
// query_all_open_orders used to fail its entire batch if a single entry
// had a non-UUID clientOrderId (e.g. an order placed manually via
// Binance's web/app UI on the same account) or an unmapped status
// string -- losing visibility into every OTHER order in the response,
// exactly when reconcile()'s safety-net poll needs it most.
#[tokio::test]
async fn query_all_open_orders_skips_unparseable_entries_without_losing_the_rest() {
    let mock_server = MockServer::start().await;
    mount_clock(&mock_server).await;
    let good_order_id = Uuid::new_v4();

    Mock::given(method("GET"))
        .and(path("/api/v3/openOrders"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([
            {
                "orderId": 555,
                "clientOrderId": good_order_id.to_string(),
                "status": "NEW"
            },
            {
                "orderId": 556,
                "clientOrderId": "android_not_a_uuid",
                "status": "NEW"
            },
            {
                "orderId": 557,
                "clientOrderId": Uuid::new_v4().to_string(),
                "status": "PENDING_CANCEL"
            }
        ])))
        .expect(1)
        .mount(&mock_server)
        .await;

    let gateway = gateway_against(&mock_server).await;
    let open_orders = gateway
        .query_all_open_orders(AssetClass::Spot)
        .await
        .unwrap();

    // Both the non-UUID clientOrderId entry and the unmapped-status
    // entry are skipped, but the one valid entry still comes through --
    // the whole call must not fail just because two of three entries
    // couldn't be parsed.
    assert_eq!(open_orders.len(), 1);
    assert_eq!(open_orders[0].0, OrderId(good_order_id));
    assert_eq!(open_orders[0].1, Some("555".to_string()));
    assert_eq!(open_orders[0].2, OrderStatus::New);
}

#[tokio::test]
async fn query_fills_for_order_parses_trade_list() {
    let mock_server = MockServer::start().await;
    mount_clock(&mock_server).await;
    let order_id = Uuid::new_v4();
    let mut order = sample_order(order_id);
    order.exchange_order_id = Some("777".to_string());

    Mock::given(method("GET"))
        .and(path("/api/v3/myTrades"))
        .and(query_param("symbol", "BTCUSDT"))
        .and(query_param("orderId", "777"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([
            {
                "id": 1001, "orderId":777, "symbol":"BTCUSDT", "isBuyer":true,
                "price": "65000.00000000",
                "qty": "0.50000000",
                "commission": "1.20000000",
                "commissionAsset": "USDT",
                "time": 1700000000000i64
            }
        ])))
        .expect(1)
        .mount(&mock_server)
        .await;

    let gateway = gateway_against(&mock_server).await;
    let fills = gateway.query_fills_for_order(&order).await.unwrap();

    assert_eq!(fills.len(), 1);
    assert_eq!(fills[0].exchange_trade_id, "1001");
    assert_eq!(fills[0].price, dec!(65000));
    assert_eq!(fills[0].quantity, dec!(0.5));
    assert_eq!(fills[0].fee, dec!(1.2));
    assert_eq!(fills[0].fee_currency, Some("USDT".to_string()));
}

#[tokio::test]
async fn account_trade_history_paginates_oldest_first_and_advances_from_id() {
    use apexes_oms::SpotEvidenceSource;
    let server = MockServer::start().await;
    mount_clock(&server).await;
    let first_page: Vec<_> = (0..1000_i64)
        .map(|id| {
            serde_json::json!({
                "id": id, "orderId": 91, "symbol": "BTCUSDT", "isBuyer": true,
                "price": "100", "qty": "0.01", "commission": "0.001",
                "commissionAsset": "USDT", "time": 1700000000000_i64
            })
        })
        .collect();
    Mock::given(method("GET"))
        .and(path("/api/v3/myTrades"))
        .and(query_param("symbol", "BTCUSDT"))
        .and(query_param("fromId", "0"))
        .and(query_param("limit", "1000"))
        .respond_with(ResponseTemplate::new(200).set_body_json(first_page))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/v3/myTrades"))
        .and(query_param("symbol", "BTCUSDT"))
        .and(query_param("fromId", "1000"))
        .and(query_param("limit", "1000"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(serde_json::json!([{
                "id": 1000, "orderId": 92, "symbol": "BTCUSDT", "isBuyer": false,
                "price": "101", "qty": "0.02", "commission": "0.002",
                "commissionAsset": "BNB", "time": 1700000001000_i64
            }])),
        )
        .expect(1)
        .mount(&server)
        .await;
    let gateway = gateway_against(&server).await;
    let instrument = Instrument::new(
        "BTCUSDT",
        MarketType::Crypto,
        Venue::Binance,
        AssetClass::Spot,
        Some("BTC".into()),
        Some("USDT".into()),
        dec!(0.01),
        dec!(0.001),
        dec!(1),
    )
    .unwrap();
    let trades = gateway.account_trades(&[instrument]).await.unwrap();
    assert_eq!(trades.len(), 1001);
    assert_eq!(trades[0].exchange_trade_id, "0");
    assert_eq!(trades[999].exchange_trade_id, "999");
    assert_eq!(trades[1000].exchange_trade_id, "1000");
    assert_eq!(trades[1000].side, Side::Sell);
    assert_eq!(trades[1000].fee_currency, "BNB");
}

#[tokio::test]
async fn account_trade_history_rejects_duplicate_trade_identity() {
    use apexes_oms::SpotEvidenceSource;
    let server = MockServer::start().await;
    mount_clock(&server).await;
    let duplicate = serde_json::json!([
        {"id": 7, "orderId": 91, "symbol": "BTCUSDT", "isBuyer": true,
         "price": "100", "qty": "0.01", "commission": "0.001",
         "commissionAsset": "USDT", "time": 1700000000000_i64},
        {"id": 7, "orderId": 92, "symbol": "BTCUSDT", "isBuyer": false,
         "price": "101", "qty": "0.02", "commission": "0.002",
         "commissionAsset": "BNB", "time": 1700000001000_i64}
    ]);
    Mock::given(method("GET"))
        .and(path("/api/v3/myTrades"))
        .and(query_param("symbol", "BTCUSDT"))
        .and(query_param("fromId", "0"))
        .and(query_param("limit", "1000"))
        .respond_with(ResponseTemplate::new(200).set_body_json(duplicate))
        .expect(1)
        .mount(&server)
        .await;
    let gateway = gateway_against(&server).await;
    let instrument = Instrument::new(
        "BTCUSDT",
        MarketType::Crypto,
        Venue::Binance,
        AssetClass::Spot,
        Some("BTC".into()),
        Some("USDT".into()),
        dec!(0.01),
        dec!(0.001),
        dec!(1),
    )
    .unwrap();
    assert!(gateway.account_trades(&[instrument]).await.is_err());
}

#[tokio::test]
async fn account_trade_history_keeps_trade_ids_symbol_scoped() {
    use apexes_oms::SpotEvidenceSource;
    let server = MockServer::start().await;
    mount_clock(&server).await;
    for symbol in ["BTCUSDT", "ETHUSDT"] {
        Mock::given(method("GET"))
            .and(path("/api/v3/myTrades"))
            .and(query_param("symbol", symbol))
            .and(query_param("fromId", "0"))
            .and(query_param("limit", "1000"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(serde_json::json!([{
                    "id": 1, "orderId": 91, "symbol": symbol, "isBuyer": true,
                    "price": "100", "qty": "0.01", "commission": "0.001",
                    "commissionAsset": "USDT", "time": 1700000000000_i64
                }])),
            )
            .expect(1)
            .mount(&server)
            .await;
    }
    let gateway = gateway_against(&server).await;
    let instrument = |symbol: &str, base: &str| {
        Instrument::new(
            symbol,
            MarketType::Crypto,
            Venue::Binance,
            AssetClass::Spot,
            Some(base.into()),
            Some("USDT".into()),
            dec!(0.01),
            dec!(0.001),
            dec!(1),
        )
        .unwrap()
    };
    let trades = gateway
        .account_trades(&[instrument("BTCUSDT", "BTC"), instrument("ETHUSDT", "ETH")])
        .await
        .unwrap();
    assert_eq!(trades.len(), 2);
    assert_eq!(trades[0].exchange_trade_id, "1");
    assert_eq!(trades[1].exchange_trade_id, "1");
    assert_ne!(trades[0].symbol, trades[1].symbol);
}

#[tokio::test]
async fn account_trade_history_fails_closed_on_http_and_scope_errors() {
    use apexes_oms::SpotEvidenceSource;
    let server = MockServer::start().await;
    mount_clock(&server).await;
    Mock::given(method("GET"))
        .and(path("/api/v3/myTrades"))
        .and(query_param("symbol", "BTCUSDT"))
        .and(query_param("fromId", "0"))
        .and(query_param("limit", "1000"))
        .respond_with(ResponseTemplate::new(503).set_body_string("unavailable"))
        .expect(4)
        .mount(&server)
        .await;
    let gateway = gateway_against(&server).await;
    let instrument = Instrument::new(
        "BTCUSDT",
        MarketType::Crypto,
        Venue::Binance,
        AssetClass::Spot,
        Some("BTC".into()),
        Some("USDT".into()),
        dec!(0.01),
        dec!(0.001),
        dec!(1),
    )
    .unwrap();
    assert!(gateway.account_trades(&[]).await.is_err());
    assert!(gateway.account_trades(&[instrument]).await.is_err());
}

#[tokio::test]
async fn cancel_order_sends_symbol_and_order_id() {
    let mock_server = MockServer::start().await;
    mount_clock(&mock_server).await;
    let order_id = Uuid::new_v4();
    let mut order = sample_order(order_id);
    order.exchange_order_id = Some("321".to_string());

    Mock::given(method("DELETE"))
        .and(path("/api/v3/order"))
        .and(query_param("symbol", "BTCUSDT"))
        .and(query_param("orderId", "321"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "orderId": 321, "symbol":"BTCUSDT", "origClientOrderId":order_id.to_string(), "status":"CANCELED"
        })))
        .expect(1)
        .mount(&mock_server)
        .await;

    let gateway = gateway_against(&mock_server).await;
    let outcome = gateway.cancel_order(&order).await;

    assert_eq!(
        outcome,
        GatewayOutcome::Accepted {
            exchange_order_id: "321".to_string()
        }
    );
}

#[tokio::test]
async fn cancel_order_with_no_exchange_order_id_is_rejected_without_a_network_call() {
    let mock_server = MockServer::start().await;
    mount_clock(&mock_server).await;
    let order_id = Uuid::new_v4();
    let order = sample_order(order_id); // exchange_order_id is None

    // No Mock registered at all -- if the gateway tried to make a
    // request, wiremock would return a 404 "no matching mock" response
    // (not what this test is checking for), but the real assertion is
    // that GatewayOutcome::Rejected is returned immediately without
    // attempting any request.
    let gateway = gateway_against(&mock_server).await;
    let outcome = gateway.cancel_order(&order).await;

    assert!(matches!(outcome, GatewayOutcome::Rejected { .. }));
}

#[tokio::test]
async fn submit_order_uses_spot_stop_loss_type_names_on_spot() {
    let mock_server = MockServer::start().await;
    mount_clock(&mock_server).await;
    let order_id = Uuid::new_v4();
    let mut order = sample_order(order_id);
    order.order_type = OrderType::StopLimit;
    order.price = Some(dec!(100));
    order.stop_price = Some(dec!(99));

    Mock::given(method("POST"))
        .and(path("/api/v3/order"))
        .and(query_param("type", "STOP_LOSS_LIMIT"))
        .and(query_param("timeInForce", "GTC"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "orderId": 1, "symbol":"BTCUSDT", "clientOrderId":order_id.to_string()
        })))
        .expect(1)
        .mount(&mock_server)
        .await;

    let gateway = gateway_against(&mock_server).await;
    let outcome = gateway.submit_order(&order).await;

    assert!(matches!(outcome, GatewayOutcome::Accepted { .. }));
}

#[tokio::test]
async fn submit_order_uses_futures_stop_market_type_names_on_perpetual() {
    let mock_server = MockServer::start().await;
    mount_clock(&mock_server).await;
    let order_id = Uuid::new_v4();
    let mut order = sample_order(order_id);
    order.asset_class = AssetClass::Perpetual;
    order.order_type = OrderType::Stop;
    order.stop_price = Some(dec!(99));

    // Futures has no `STOP_LOSS` order type -- it's `STOP_MARKET`.
    // Sending the Spot name here would be rejected by real Binance.
    Mock::given(method("POST"))
        .and(path("/fapi/v1/order"))
        .and(query_param("type", "STOP_MARKET"))
        .respond_with(move |request: &wiremock::Request| {
            let query = request.url.query().unwrap_or_default();
            assert!(
                !query.contains("timeInForce="),
                "STOP_MARKET must not send timeInForce, got: {query}"
            );
            ResponseTemplate::new(200).set_body_json(serde_json::json!({ "orderId": 2 }))
        })
        .expect(1)
        .mount(&mock_server)
        .await;

    let gateway = gateway_against(&mock_server).await;
    let outcome = gateway.submit_order(&order).await;

    assert!(matches!(outcome, GatewayOutcome::Accepted { .. }));
}

#[tokio::test]
async fn submit_order_uses_futures_stop_limit_type_name_on_perpetual() {
    let mock_server = MockServer::start().await;
    mount_clock(&mock_server).await;
    let order_id = Uuid::new_v4();
    let mut order = sample_order(order_id);
    order.asset_class = AssetClass::Perpetual;
    order.order_type = OrderType::StopLimit;
    order.price = Some(dec!(100));
    order.stop_price = Some(dec!(99));

    // Futures' limit-triggered stop order is `STOP`, not Spot's
    // `STOP_LOSS_LIMIT`, and (unlike Spot) does not take timeInForce.
    Mock::given(method("POST"))
        .and(path("/fapi/v1/order"))
        .and(query_param("type", "STOP"))
        .respond_with(move |request: &wiremock::Request| {
            let query = request.url.query().unwrap_or_default();
            assert!(
                !query.contains("timeInForce="),
                "futures STOP must not send timeInForce, got: {query}"
            );
            ResponseTemplate::new(200).set_body_json(serde_json::json!({ "orderId": 3 }))
        })
        .expect(1)
        .mount(&mock_server)
        .await;

    let gateway = gateway_against(&mock_server).await;
    let outcome = gateway.submit_order(&order).await;

    assert!(matches!(outcome, GatewayOutcome::Accepted { .. }));
}

#[tokio::test]
async fn query_order_by_client_id_returns_exchange_id_and_status() {
    let mock_server = MockServer::start().await;
    mount_clock(&mock_server).await;
    let id = Uuid::new_v4();
    Mock::given(method("GET"))
        .and(path("/api/v3/order"))
        .and(query_param("origClientOrderId", id.to_string()))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "orderId": 777, "status": "FILLED", "symbol": "BTCUSDT", "clientOrderId": id.to_string()
        })))
        .expect(1)
        .mount(&mock_server)
        .await;

    let gateway = gateway_against(&mock_server).await;
    let found = gateway
        .query_order_by_client_id(&sample_order(id))
        .await
        .unwrap();
    assert_eq!(found, Some(("777".to_string(), OrderStatus::Filled)));
}

#[tokio::test]
async fn client_id_lookup_rejects_inconsistent_or_missing_identity() {
    let id = Uuid::new_v4();
    for (body, expected_exchange_id) in [
        (
            serde_json::json!({"orderId":777,"status":"FILLED","symbol":"ETHUSDT","clientOrderId":id.to_string()}),
            None,
        ),
        (
            serde_json::json!({"orderId":777,"status":"FILLED","symbol":"BTCUSDT","clientOrderId":Uuid::new_v4().to_string()}),
            None,
        ),
        (
            serde_json::json!({"orderId":777,"status":"FILLED","symbol":"BTCUSDT"}),
            None,
        ),
        (
            serde_json::json!({"orderId":0,"status":"FILLED","symbol":"BTCUSDT","clientOrderId":id.to_string()}),
            None,
        ),
        (
            serde_json::json!({"orderId":777,"status":"FILLED","symbol":"BTCUSDT","clientOrderId":id.to_string()}),
            Some("778"),
        ),
    ] {
        let server = MockServer::start().await;
        mount_clock(&server).await;
        Mock::given(method("GET"))
            .and(path("/api/v3/order"))
            .and(query_param("origClientOrderId", id.to_string()))
            .respond_with(ResponseTemplate::new(200).set_body_json(body))
            .expect(1)
            .mount(&server)
            .await;
        let mut order = sample_order(id);
        order.exchange_order_id = expected_exchange_id.map(str::to_owned);
        assert!(
            gateway_against(&server)
                .await
                .query_order_by_client_id(&order)
                .await
                .is_err()
        );
    }
}

#[tokio::test]
async fn futures_client_lookup_verifies_identity_on_correct_api_family() {
    let server = MockServer::start().await;
    mount_clock(&server).await;
    let id = Uuid::new_v4();
    Mock::given(method("GET"))
        .and(path("/fapi/v1/order"))
        .and(query_param("origClientOrderId", id.to_string()))
        .and(query_param("symbol", "BTCUSDT"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "orderId":777,"status":"NEW","symbol":"BTCUSDT","clientOrderId":id.to_string()
        })))
        .expect(1)
        .mount(&server)
        .await;
    let mut order = sample_order(id);
    order.asset_class = AssetClass::Perpetual;
    assert_eq!(
        gateway_against(&server)
            .await
            .query_order_by_client_id(&order)
            .await
            .unwrap(),
        Some(("777".into(), OrderStatus::New))
    );
}

#[tokio::test]
async fn query_order_by_client_id_maps_binance_order_does_not_exist_to_none() {
    let mock_server = MockServer::start().await;
    mount_clock(&mock_server).await;
    Mock::given(method("GET"))
        .and(path("/api/v3/order"))
        .respond_with(ResponseTemplate::new(400).set_body_json(serde_json::json!({
            "code": -2013, "msg": "Order does not exist."
        })))
        .mount(&mock_server)
        .await;

    let gateway = gateway_against(&mock_server).await;
    assert_eq!(
        gateway
            .query_order_by_client_id(&sample_order(Uuid::new_v4()))
            .await
            .unwrap(),
        None
    );
}

#[tokio::test]
async fn query_order_by_client_id_errors_on_other_failures_instead_of_claiming_unknown() {
    let mock_server = MockServer::start().await;
    mount_clock(&mock_server).await;
    Mock::given(method("GET"))
        .and(path("/api/v3/order"))
        .respond_with(ResponseTemplate::new(400).set_body_json(serde_json::json!({
            "code": -1021, "msg": "Timestamp outside of recvWindow"
        })))
        .mount(&mock_server)
        .await;

    let gateway = gateway_against(&mock_server).await;
    assert!(
        gateway
            .query_order_by_client_id(&sample_order(Uuid::new_v4()))
            .await
            .is_err(),
        "an inconclusive lookup must never read as 'order never reached the exchange'"
    );
}

#[tokio::test]
async fn foreign_query_capability_is_exact_product_scoped_and_never_uses_disabled_endpoint() {
    let server = MockServer::start().await;
    mount_clock(&server).await;
    Mock::given(method("GET"))
        .and(path("/api/v3/openOrders"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([])))
        .expect(1)
        .mount(&server)
        .await;
    let gateway = gateway_against(&server).await.spot_only();
    assert!(gateway.supports_foreign_open_order_query(AssetClass::Spot));
    for asset in [
        AssetClass::Perpetual,
        AssetClass::Future,
        AssetClass::Option,
        AssetClass::Equity,
    ] {
        assert!(!gateway.supports_foreign_open_order_query(asset));
    }
    assert_eq!(
        gateway
            .count_foreign_open_orders(AssetClass::Perpetual)
            .await
            .unwrap(),
        0
    );
    assert!(server.received_requests().await.unwrap().is_empty());
    assert_eq!(
        gateway
            .count_foreign_open_orders(AssetClass::Spot)
            .await
            .unwrap(),
        0
    );
    let requests = server.received_requests().await.unwrap();
    assert_eq!(
        requests
            .iter()
            .filter(|r| r.url.path() == "/api/v3/openOrders")
            .count(),
        1
    );
    assert!(!requests.iter().any(|r| r.url.path().starts_with("/fapi/")));
}

#[tokio::test]
async fn foreign_query_capability_requires_an_enabled_product_but_not_a_successful_result() {
    let server = MockServer::start().await;
    mount_clock(&server).await;
    Mock::given(method("GET"))
        .and(path("/api/v3/openOrders"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([
            {"orderId": 1, "clientOrderId": "manual-spot", "status": "NEW"}
        ])))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/fapi/v1/openOrders"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([
            {"orderId": 2, "clientOrderId": "manual-usdm", "status": "NEW"},
            {"orderId": 3, "clientOrderId": Uuid::new_v4().to_string(), "status": "PENDING_CANCEL"},
            {"orderId": 4, "clientOrderId": "manual-usdm-2", "status": "PARTIALLY_FILLED"}
        ])))
        .expect(1)
        .mount(&server)
        .await;
    let gateway = gateway_against(&server).await;
    assert!(gateway.supports_foreign_open_order_query(AssetClass::Spot));
    assert!(gateway.supports_foreign_open_order_query(AssetClass::Perpetual));
    for asset in [AssetClass::Future, AssetClass::Option, AssetClass::Equity] {
        assert!(!gateway.supports_foreign_open_order_query(asset));
    }
    assert_eq!(
        gateway
            .count_foreign_open_orders(AssetClass::Spot)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        gateway
            .count_foreign_open_orders(AssetClass::Perpetual)
            .await
            .unwrap(),
        2
    );
    let requests = server.received_requests().await.unwrap();
    let open_order_requests: Vec<_> = requests
        .iter()
        .filter(|r| r.url.path().ends_with("/openOrders"))
        .collect();
    assert_eq!(open_order_requests.len(), 2);
    for request in open_order_requests {
        let params: std::collections::HashMap<_, _> = request.url.query_pairs().collect();
        assert!(params.contains_key("signature"));
        assert!(params.contains_key("timestamp"));
        assert!(!params.contains_key("symbol"));
    }
}

#[tokio::test]
async fn foreign_query_failures_do_not_manufacture_a_zero_count() {
    for response in [
        ResponseTemplate::new(401).set_body_string("unauthorized"),
        ResponseTemplate::new(200).set_body_json(serde_json::json!({"unexpected": []})),
        ResponseTemplate::new(200)
            .set_body_json(serde_json::json!([{"orderId": 1, "status": "NEW"}])),
    ] {
        let server = MockServer::start().await;
        mount_clock(&server).await;
        Mock::given(method("GET"))
            .and(path("/fapi/v1/openOrders"))
            .respond_with(response)
            .expect(1)
            .mount(&server)
            .await;
        let gateway = gateway_against(&server).await;
        assert!(gateway.supports_foreign_open_order_query(AssetClass::Perpetual));
        assert!(
            gateway
                .count_foreign_open_orders(AssetClass::Perpetual)
                .await
                .is_err()
        );
    }
}

#[tokio::test]
async fn count_foreign_open_orders_counts_only_orders_not_placed_by_this_system() {
    let mock_server = MockServer::start().await;
    mount_clock(&mock_server).await;
    let ours = Uuid::new_v4().to_string();
    Mock::given(method("GET"))
        .and(path("/api/v3/openOrders"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([
            {"orderId": 1, "clientOrderId": ours, "status": "NEW"},
            // our own order in a status this gateway does not map: still ours
            {"orderId": 2, "clientOrderId": Uuid::new_v4().to_string(), "status": "PENDING_CANCEL"},
            // entered by hand in the exchange UI
            {"orderId": 3, "clientOrderId": "web_8f3a2c", "status": "NEW"},
            {"orderId": 4, "clientOrderId": "ios_91bb", "status": "PARTIALLY_FILLED"}
        ])))
        .mount(&mock_server)
        .await;

    let gateway = gateway_against(&mock_server).await;
    assert_eq!(
        gateway
            .count_foreign_open_orders(AssetClass::Spot)
            .await
            .unwrap(),
        2
    );
}

#[tokio::test]
async fn submit_does_not_treat_uncertain_or_duplicate_client_id_errors_as_rejections() {
    for (code, message) in [
        (-1006, "Unexpected response; execution status unknown"),
        (-1007, "Timeout; execution status unknown"),
        (-2010, "Duplicate order sent."),
        (-9999, "Unrecognized exchange error"),
    ] {
        let server = MockServer::start().await;
        mount_clock(&server).await;
        let id = Uuid::new_v4();
        Mock::given(method("POST"))
            .and(path("/api/v3/order"))
            .and(query_param("newClientOrderId", id.to_string()))
            .respond_with(
                ResponseTemplate::new(400)
                    .set_body_json(serde_json::json!({"code":code,"msg":message})),
            )
            .expect(1)
            .mount(&server)
            .await;
        let outcome = gateway_against(&server)
            .await
            .submit_order(&sample_order(id))
            .await;
        assert!(
            matches!(outcome, GatewayOutcome::Uncertain { .. }),
            "{outcome:?}"
        );
    }
}

#[tokio::test]
async fn server_error_with_order_not_found_body_is_not_a_definitive_negative_lookup() {
    let server = MockServer::start().await;
    mount_clock(&server).await;
    Mock::given(method("GET"))
        .and(path("/api/v3/order"))
        .respond_with(
            ResponseTemplate::new(503)
                .set_body_json(serde_json::json!({"code":-2013,"msg":"Order does not exist."})),
        )
        .mount(&server)
        .await;
    assert!(
        gateway_against(&server)
            .await
            .query_order_by_client_id(&sample_order(Uuid::new_v4()))
            .await
            .is_err()
    );
}

#[tokio::test]
async fn strict_spot_evidence_reads_complete_terminal_and_account_responses() {
    use apexes_oms::{RemoteTerminalEvidence, SpotEvidenceSource};
    let server = MockServer::start().await;
    mount_clock(&server).await;
    let mut order = sample_order(Uuid::new_v4());
    order.exchange_order_id = Some("12345".into());
    order.status = OrderStatus::Filled;
    order.filled_quantity = dec!(1);
    Mock::given(method("GET"))
        .and(path("/api/v3/order"))
        .and(query_param("origClientOrderId", order.id.0.to_string()))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "orderId": 12345, "clientOrderId": order.id.0.to_string(), "symbol": "BTCUSDT",
            "side": "BUY", "status": "FILLED", "executedQty": "1"
        })))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/v3/myTrades"))
        .and(query_param("symbol", "BTCUSDT"))
        .and(query_param("orderId", "12345"))
        .and(query_param("limit", "1000"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(serde_json::json!([{
                "id": 1, "orderId": 12345, "symbol": "BTCUSDT", "isBuyer": true,
                "price": "100", "qty": "1", "commission": "0.01",
                "commissionAsset": "USDT", "time": 1800000000000_i64
            }])),
        )
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/v3/openOrders"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([
            {"orderId": 1, "clientOrderId": "manual", "status": "PENDING_CANCEL"},
            {"orderId": 2, "clientOrderId": Uuid::new_v4().to_string(), "status": "UNKNOWN"}
        ])))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/v3/account"))
        .and(query_param("omitZeroBalances", "false"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "balances": [{"asset":"BTC","free":"0","locked":"0"},
                         {"asset":"USDT","free":"100","locked":"0"}]
        })))
        .expect(1)
        .mount(&server)
        .await;
    let gateway = gateway_against(&server).await;
    let terminal = gateway.terminal_order(&order).await.unwrap();
    let RemoteTerminalEvidence::Found {
        execution, trades, ..
    } = terminal.remote
    else {
        panic!("expected terminal evidence");
    };
    assert_eq!(execution.executed_quantity, dec!(1));
    assert_eq!(trades[0].fee, dec!(0.01));
    assert_eq!(gateway.account_open_order_count().await.unwrap(), 2);
    let wallet = gateway.account_wallet().await.unwrap();
    assert_eq!(wallet["BTC"].free, dec!(0));
    assert_eq!(wallet["USDT"].free, dec!(100));
    assert!(
        server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .all(|r| r.method == wiremock::http::Method::GET)
    );
}

#[tokio::test]
async fn account_wide_open_order_evidence_preserves_foreign_orders_and_full_identity() {
    use apexes_oms::SpotEvidenceSource;
    let server = MockServer::start().await;
    mount_clock(&server).await;
    let local_id = Uuid::new_v4();
    Mock::given(method("GET"))
        .and(path("/api/v3/openOrders"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([
            {
                "orderId": 123, "clientOrderId": local_id.to_string(),
                "symbol": "BTCUSDT", "side": "SELL", "type": "LIMIT_MAKER",
                "origQty": "2", "executedQty": "0.5", "price": "110",
                "stopPrice": "0", "status": "PARTIALLY_FILLED"
            },
            {
                "orderId": 456, "clientOrderId": "manual-order",
                "symbol": "ETHUSDT", "side": "SELL", "type": "MARKET",
                "origQty": "1", "executedQty": "0", "price": "0",
                "stopPrice": "0", "status": "NEW"
            }
        ])))
        .expect(1)
        .mount(&server)
        .await;
    let gateway = gateway_against(&server).await;
    let evidence = gateway.account_open_orders().await.unwrap();
    assert_eq!(evidence.len(), 2);
    assert_eq!(evidence[0].client_order_id, local_id.to_string());
    assert_eq!(evidence[0].exchange_order_id, "123");
    assert_eq!(evidence[0].original_quantity, dec!(2));
    assert_eq!(evidence[0].executed_quantity, dec!(0.5));
    assert_eq!(evidence[0].price, Some(dec!(110)));
    assert_eq!(evidence[0].order_type, OrderType::LimitMaker);
    assert_eq!(evidence[1].client_order_id, "manual-order");
    assert_eq!(evidence[1].order_type, OrderType::Market);
    assert_eq!(evidence[1].price, None);
}

#[tokio::test]
async fn account_wide_open_order_identity_is_scoped_by_symbol() {
    use apexes_oms::SpotEvidenceSource;
    let server = MockServer::start().await;
    mount_clock(&server).await;
    let row = |symbol: &str| {
        serde_json::json!({
            "orderId": 123, "clientOrderId": "reused-manual-id", "symbol": symbol,
            "side": "BUY", "type": "LIMIT", "origQty": "1",
            "executedQty": "0", "price": "100", "stopPrice": "0", "status": "NEW"
        })
    };
    Mock::given(method("GET"))
        .and(path("/api/v3/openOrders"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(serde_json::json!([row("BTCUSDT"), row("ETHUSDT")])),
        )
        .expect(1)
        .mount(&server)
        .await;
    let evidence = gateway_against(&server)
        .await
        .account_open_orders()
        .await
        .unwrap();
    assert_eq!(evidence.len(), 2);
    assert_ne!(evidence[0].symbol, evidence[1].symbol);
}

#[tokio::test]
async fn account_wide_open_order_evidence_fails_closed_on_missing_fields() {
    use apexes_oms::SpotEvidenceSource;
    let server = MockServer::start().await;
    mount_clock(&server).await;
    Mock::given(method("GET"))
        .and(path("/api/v3/openOrders"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([
            {"orderId": 1, "clientOrderId": "manual", "status": "NEW"}
        ])))
        .expect(1)
        .mount(&server)
        .await;
    let gateway = gateway_against(&server).await;
    assert!(gateway.account_open_orders().await.is_err());
}

#[tokio::test]
async fn account_wide_open_order_evidence_refuses_duplicate_exchange_and_client_ids() {
    use apexes_oms::SpotEvidenceSource;
    for duplicate_field in ["orderId", "clientOrderId"] {
        let server = MockServer::start().await;
        mount_clock(&server).await;
        let first = serde_json::json!({
            "orderId": 123, "clientOrderId": "local-one", "symbol": "BTCUSDT",
            "side": "BUY", "type": "LIMIT", "origQty": "2",
            "executedQty": "0", "price": "100", "stopPrice": "0", "status": "NEW"
        });
        let mut second = first.clone();
        second["orderId"] = serde_json::json!(456);
        second["clientOrderId"] = serde_json::json!("local-two");
        if duplicate_field == "orderId" {
            second["orderId"] = first["orderId"].clone();
        } else {
            second["clientOrderId"] = first["clientOrderId"].clone();
        }
        Mock::given(method("GET"))
            .and(path("/api/v3/openOrders"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(serde_json::json!([first, second])),
            )
            .expect(1)
            .mount(&server)
            .await;
        assert!(
            gateway_against(&server)
                .await
                .account_open_orders()
                .await
                .is_err()
        );
    }
}

#[tokio::test]
async fn account_wide_open_order_evidence_refuses_unmapped_exchange_status() {
    use apexes_oms::SpotEvidenceSource;
    let server = MockServer::start().await;
    mount_clock(&server).await;
    Mock::given(method("GET"))
        .and(path("/api/v3/openOrders"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(serde_json::json!([{
                "orderId": 123, "clientOrderId": "manual-order", "symbol": "BTCUSDT",
                "side": "BUY", "type": "LIMIT", "origQty": "2",
                "executedQty": "0", "price": "100", "stopPrice": "0", "status": "PENDING_CANCEL"
            }])),
        )
        .expect(1)
        .mount(&server)
        .await;
    assert!(
        gateway_against(&server)
            .await
            .account_open_orders()
            .await
            .is_err()
    );
}

#[tokio::test]
async fn strict_spot_evidence_refuses_partial_trades_and_invalid_identity() {
    use apexes_oms::SpotEvidenceSource;
    for (symbol, quantity) in [("BTCUSDT", "0.5"), ("ETHUSDT", "1")] {
        let server = MockServer::start().await;
        mount_clock(&server).await;
        let mut order = sample_order(Uuid::new_v4());
        order.exchange_order_id = Some("12345".into());
        Mock::given(method("GET"))
            .and(path("/api/v3/order"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "orderId": 12345, "clientOrderId": order.id.0.to_string(), "symbol": "BTCUSDT",
                "side": "BUY", "status": "FILLED", "executedQty": "1"
            })))
            .mount(&server)
            .await;
        Mock::given(method("GET")).and(path("/api/v3/myTrades"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([{
                "id": 1, "orderId": 12345, "symbol": symbol, "isBuyer": true, "price": "100",
                "qty": quantity, "commission": "0", "commissionAsset": "USDT", "time": 1800000000000_i64
            }]))).mount(&server).await;
        assert!(
            gateway_against(&server)
                .await
                .terminal_order(&order)
                .await
                .is_err()
        );
    }
}

#[test]
fn strict_spot_owner_matches_legacy_engine_encoding_and_binds_network() {
    use apexes_core::{Instrument, MarketType, binance_network::BinanceNetwork};
    use apexes_oms::SpotEvidenceSource;
    use sha2::{Digest, Sha256};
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
            dec!(1),
        )
        .unwrap(),
    ];
    let strategy = serde_json::json!({"RustNative":{"name":"test"}});
    let gateway = BinanceExecutionGateway::for_network(
        BinanceNetwork::Testnet,
        "fixture-key".into(),
        "fixture-secret".into(),
    );
    let scope: Vec<_> = instruments
        .iter()
        .map(|i| (&i.symbol, &i.base_currency, &i.quote_currency))
        .collect();
    let expected = serde_json::json!({
        "version": 1, "network": BinanceNetwork::Testnet.to_string(),
        "credential": gateway.credential_fingerprint(), "strategy": strategy, "instruments": scope,
    })
    .to_string();
    assert_eq!(
        gateway
            .spot_inventory_owner(&strategy, &instruments)
            .unwrap(),
        expected
    );
    assert_eq!(
        gateway.owner_fingerprint(&strategy, &instruments).unwrap(),
        format!("{:x}", Sha256::digest(expected.as_bytes()))
    );
    let other = BinanceExecutionGateway::for_network(
        BinanceNetwork::Mainnet,
        "fixture-key".into(),
        "fixture-secret".into(),
    );
    assert_ne!(
        gateway.owner_fingerprint(&strategy, &instruments).unwrap(),
        other.owner_fingerprint(&strategy, &instruments).unwrap()
    );
}

#[tokio::test]
async fn spot_fee_schedule_uses_worst_side_and_discounts_standard_fees_only() {
    let server = MockServer::start().await;
    mount_clock(&server).await;
    Mock::given(method("GET"))
        .and(path("/api/v3/account/commission"))
        .and(query_param("symbol", "BTCUSDT"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "symbol": "BTCUSDT",
            "standardCommission": {
                "maker": "0.001", "taker": "0.002",
                "buyer": "0.0001", "seller": "0.0003"
            },
            "specialCommission": {
                "maker": "0.0005", "taker": "0.0002",
                "buyer": "0.00005", "seller": "0.0001"
            },
            "taxCommission": {
                "maker": "0.0001", "taker": "0.0003",
                "buyer": "0.00001", "seller": "0.00002"
            },
            "discount": {
                "enabledForAccount": true, "enabledForSymbol": true,
                "discountAsset": "BNB", "discount": "0.25"
            }
        })))
        .expect(1)
        .mount(&server)
        .await;

    let gateway = gateway_against(&server).await;
    let schedule = gateway.spot_fee_schedule(&spot_instrument()).await.unwrap();

    // The sell-side components are more expensive for both liquidity roles.
    // The discount multiplier applies only to standard commission; special
    // and tax components remain fully reserved in the discount asset.
    assert_eq!(schedule.maker_rate, dec!(0.00202));
    assert_eq!(schedule.taker_rate, dec!(0.00292));
    assert_eq!(schedule.discounted_maker_rate, dec!(0.001045));
    assert_eq!(schedule.discounted_taker_rate, dec!(0.001195));
    assert_eq!(schedule.discount_asset.as_deref(), Some("BNB"));
    assert!(schedule.valid());
}

#[tokio::test]
async fn spot_fee_schedule_fails_closed_on_malformed_enabled_discount_evidence() {
    let base = serde_json::json!({
        "symbol": "BTCUSDT",
        "standardCommission": {
            "maker": "0.001", "taker": "0.0012",
            "buyer": "0.0001", "seller": "0.0002"
        },
        "specialCommission": {
            "maker": "0.0001", "taker": "0.0001",
            "buyer": "0.00001", "seller": "0.00002"
        },
        "taxCommission": {
            "maker": "0.0001", "taker": "0.0001",
            "buyer": "0.00001", "seller": "0.00002"
        },
        "discount": {
            "enabledForAccount": true, "enabledForSymbol": true,
            "discountAsset": "BNB", "discount": "0.25"
        }
    });
    let mut cases = Vec::new();

    let mut missing_asset = base.clone();
    missing_asset["discount"]
        .as_object_mut()
        .unwrap()
        .remove("discountAsset");
    cases.push(("missing enabled asset", missing_asset));

    let mut lowercase_asset = base.clone();
    lowercase_asset["discount"]["discountAsset"] = serde_json::json!("bnb");
    cases.push(("lowercase enabled asset", lowercase_asset));

    let mut punctuated_asset = base.clone();
    punctuated_asset["discount"]["discountAsset"] = serde_json::json!("BNB-USD");
    cases.push(("punctuated enabled asset", punctuated_asset));

    let mut excessive_discount = base.clone();
    excessive_discount["discount"]["discount"] = serde_json::json!("1.0001");
    cases.push(("discount above one", excessive_discount));

    let mut negative_discount = base.clone();
    negative_discount["discount"]["discount"] = serde_json::json!("-0.01");
    cases.push(("negative discount", negative_discount));

    let mut excessive_combined_rate = base.clone();
    excessive_combined_rate["standardCommission"]["maker"] = serde_json::json!("0.999");
    excessive_combined_rate["standardCommission"]["buyer"] = serde_json::json!("0.001");
    cases.push(("combined maker rate reaches one", excessive_combined_rate));

    let mut missing_side_component = base.clone();
    missing_side_component["taxCommission"]
        .as_object_mut()
        .unwrap()
        .remove("seller");
    cases.push(("missing sell-side tax component", missing_side_component));

    let mut wrong_symbol = base.clone();
    wrong_symbol["symbol"] = serde_json::json!("ETHUSDT");
    cases.push(("wrong symbol", wrong_symbol));

    for (label, body) in cases {
        let server = MockServer::start().await;
        mount_clock(&server).await;
        Mock::given(method("GET"))
            .and(path("/api/v3/account/commission"))
            .and(query_param("symbol", "BTCUSDT"))
            .respond_with(ResponseTemplate::new(200).set_body_json(body))
            .expect(1)
            .mount(&server)
            .await;

        let gateway = gateway_against(&server).await;
        assert!(
            gateway.spot_fee_schedule(&spot_instrument()).await.is_err(),
            "malformed commission evidence must be refused: {label}"
        );
    }
}

fn usdm_fee_instrument() -> Instrument {
    let mut instrument = spot_instrument();
    instrument.asset_class = AssetClass::Perpetual;
    instrument
}

#[tokio::test]
async fn usdm_fee_schedule_uses_signed_futures_get_and_exact_role_rates() {
    let server = MockServer::start().await;
    mount_clock(&server).await;
    Mock::given(method("GET"))
        .and(path("/fapi/v1/commissionRate"))
        .and(query_param("symbol", "BTCUSDT"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "symbol": "BTCUSDT",
            "makerCommissionRate": "0.0002",
            "takerCommissionRate": "0.0004",
            "rpiCommissionRate": "0.0001"
        })))
        .expect(1)
        .mount(&server)
        .await;
    let gateway = gateway_against(&server).await;
    let started = Utc::now();
    let schedule = gateway
        .futures_fee_schedule(&usdm_fee_instrument())
        .await
        .unwrap();
    assert_eq!(schedule.symbol, "BTCUSDT");
    assert_eq!(schedule.maker_rate, dec!(0.0002));
    assert_eq!(schedule.taker_rate, dec!(0.0004));
    assert!(schedule.observed_at >= started && schedule.observed_at <= Utc::now());
    assert!(schedule.valid());
    let requests = server.received_requests().await.unwrap();
    assert!(
        requests
            .iter()
            .all(|request| request.method.as_str() == "GET")
    );
    assert!(requests.iter().all(|request| matches!(
        request.url.path(),
        "/fapi/v1/time" | "/fapi/v1/commissionRate"
    )));
    let request = requests
        .iter()
        .find(|r| r.url.path() == "/fapi/v1/commissionRate")
        .unwrap();
    let query: std::collections::HashMap<_, _> = request.url.query_pairs().into_owned().collect();
    assert_eq!(query["symbol"], "BTCUSDT");
    assert_eq!(query["signature"].len(), 64);
    assert!(query.contains_key("timestamp"));
    assert_eq!(
        request
            .headers
            .get("X-MBX-APIKEY")
            .unwrap()
            .to_str()
            .unwrap(),
        "test-api-key"
    );
}

#[tokio::test]
async fn usdm_fee_schedule_refuses_unsupported_instruments_and_spot_only_before_io() {
    let server = MockServer::start().await;
    let gateway = gateway_against(&server).await;
    let valid = usdm_fee_instrument();
    for invalid in [
        spot_instrument(),
        Instrument {
            multiplier: dec!(2),
            ..valid.clone()
        },
        Instrument {
            symbol: "BTCUSD".into(),
            quote_currency: Some("USD".into()),
            ..valid.clone()
        },
        Instrument {
            base_currency: None,
            ..valid.clone()
        },
        Instrument {
            symbol: "BTCUSDT&other=x".into(),
            ..valid.clone()
        },
        Instrument {
            symbol: "BTCUSDT_260101".into(),
            ..valid.clone()
        },
    ] {
        assert!(gateway.futures_fee_schedule(&invalid).await.is_err());
    }
    assert!(
        gateway
            .spot_only()
            .futures_fee_schedule(&valid)
            .await
            .is_err()
    );
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn usdm_fee_schedule_refuses_missing_numeric_duplicate_foreign_and_invalid_rates() {
    for body in [
        r#"{"symbol":"BTCUSDT","makerCommissionRate":"0.0002"}"#,
        r#"{"symbol":"ETHUSDT","makerCommissionRate":"0.0002","takerCommissionRate":"0.0004"}"#,
        r#"{"symbol":"BTCUSDT","makerCommissionRate":0.0002,"takerCommissionRate":"0.0004"}"#,
        r#"{"symbol":"BTCUSDT","makerCommissionRate":"0.0002","makerCommissionRate":"0","takerCommissionRate":"0.0004"}"#,
        r#"{"symbol":"BTCUSDT","makerCommissionRate":"-0.0002","takerCommissionRate":"0.0004"}"#,
        r#"{"symbol":"BTCUSDT","makerCommissionRate":"0","takerCommissionRate":"1"}"#,
        r#"{"symbol":"BTCUSDT","makerCommissionRate":"NaN","takerCommissionRate":"0.0004"}"#,
        r#"{"code":-2015,"msg":"Invalid API-key, IP, or permissions"}"#,
        r#"{"symbol":"BTCUSDT","makerCommissionRate":null,"takerCommissionRate":"0.0004"}"#,
    ] {
        let server = MockServer::start().await;
        mount_clock(&server).await;
        Mock::given(method("GET"))
            .and(path("/fapi/v1/commissionRate"))
            .respond_with(ResponseTemplate::new(200).set_body_raw(body, "application/json"))
            .expect(1)
            .mount(&server)
            .await;
        let gateway = gateway_against(&server).await;
        assert!(
            gateway
                .futures_fee_schedule(&usdm_fee_instrument())
                .await
                .is_err(),
            "{body}"
        );
    }
}

#[tokio::test]
async fn usdm_fee_schedule_preserves_explicit_zero_and_rejects_error_status() {
    let server = MockServer::start().await;
    mount_clock(&server).await;
    let body = serde_json::json!({
        "symbol": "BTCUSDT", "makerCommissionRate": "0", "takerCommissionRate": "0"
    });
    let mock = Mock::given(method("GET"))
        .and(path("/fapi/v1/commissionRate"))
        .respond_with(ResponseTemplate::new(200).set_body_json(&body))
        .expect(1)
        .mount_as_scoped(&server)
        .await;
    let gateway = gateway_against(&server).await;
    let schedule = gateway
        .futures_fee_schedule(&usdm_fee_instrument())
        .await
        .unwrap();
    assert!(schedule.maker_rate.is_zero() && schedule.taker_rate.is_zero());
    drop(mock);
    Mock::given(method("GET"))
        .and(path("/fapi/v1/commissionRate"))
        .respond_with(ResponseTemplate::new(403).set_body_json(body))
        .expect(1)
        .mount(&server)
        .await;
    assert!(
        gateway
            .futures_fee_schedule(&usdm_fee_instrument())
            .await
            .is_err()
    );
}

fn usdm_wallet_row(asset: &str) -> serde_json::Value {
    serde_json::json!({
        "accountAlias": "not-projected",
        "asset": asset,
        "balance": "200.12345678",
        "crossWalletBalance": "180",
        "crossUnPnl": "-3.125",
        "availableBalance": "75.50",
        "maxWithdrawAmount": "60",
        "marginAvailable": true,
        "updateTime": 0
    })
}

fn usdm_wallet_instrument(quote: &str) -> Instrument {
    Instrument::new(
        format!("BTC{quote}"),
        MarketType::Crypto,
        Venue::Binance,
        AssetClass::Perpetual,
        Some("BTC".into()),
        Some(quote.into()),
        dec!(0.1),
        dec!(0.001),
        dec!(1),
    )
    .unwrap()
}

#[tokio::test]
async fn usdm_wallet_snapshot_is_signed_and_never_merges_spot() {
    let server = MockServer::start().await;
    mount_clock(&server).await;
    let mut other = usdm_wallet_row("USDC");
    other["balance"] = serde_json::json!("900");
    other["marginAvailable"] = serde_json::json!(false);
    Mock::given(method("GET"))
        .and(path("/fapi/v2/balance"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(serde_json::json!([usdm_wallet_row("USDT"), other])),
        )
        .expect(1)
        .mount(&server)
        .await;
    let gateway = gateway_against(&server).await;
    let before = Utc::now();
    let snapshot = gateway.usdm_wallet_snapshot().await.unwrap();
    let after = Utc::now();
    let view = snapshot
        .observation(&usdm_wallet_instrument("USDT"), after)
        .unwrap();
    assert!(before <= view.requested_at() && view.received_at() <= after);
    let balance = view.balance();
    assert_eq!(balance.wallet, dec!(200.12345678));
    assert_eq!(balance.cross_wallet, dec!(180));
    assert_eq!(balance.cross_unrealized_pnl, dec!(-3.125));
    assert_eq!(balance.available, dec!(75.50));
    assert_eq!(balance.max_withdraw, dec!(60));
    assert!(balance.margin_available);
    assert!(balance.updated_at.is_none());
    let other = snapshot
        .observation(&usdm_wallet_instrument("USDC"), after)
        .unwrap();
    assert_eq!(other.balance().wallet, dec!(900));
    assert!(!other.balance().margin_available);
    assert!(snapshot.observation(&spot_instrument(), after).is_none());
    let requests = server.received_requests().await.unwrap();
    assert!(
        requests
            .iter()
            .all(|r| r.method.as_str() == "GET" && r.url.path().starts_with("/fapi/"))
    );
    let request = requests
        .iter()
        .find(|r| r.url.path() == "/fapi/v2/balance")
        .unwrap();
    assert!(request.headers.contains_key("x-mbx-apikey"));
    assert!(
        request
            .url
            .query_pairs()
            .any(|(key, value)| key == "signature" && !value.is_empty())
    );
}

#[tokio::test]
async fn usdm_wallet_snapshot_refuses_spot_only_without_request() {
    let server = MockServer::start().await;
    let gateway = gateway_against(&server).await.spot_only();
    assert!(gateway.usdm_wallet_snapshot().await.is_err());
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn usdm_wallet_snapshot_redacts_failure_response() {
    let server = MockServer::start().await;
    mount_clock(&server).await;
    Mock::given(method("GET"))
        .and(path("/fapi/v2/balance"))
        .respond_with(ResponseTemplate::new(401).set_body_string("private account detail"))
        .mount(&server)
        .await;
    let gateway = gateway_against(&server).await;
    let error = gateway.usdm_wallet_snapshot().await.unwrap_err();
    assert!(!error.contains("private account detail"));
    assert!(!error.contains("test-api-key"));
}

#[tokio::test]
async fn usdm_wallet_snapshot_refuses_missing_fields_and_distinguishes_missing_quote() {
    let server = MockServer::start().await;
    mount_clock(&server).await;
    let mut incomplete = usdm_wallet_row("USDT");
    incomplete
        .as_object_mut()
        .unwrap()
        .remove("availableBalance");
    Mock::given(method("GET"))
        .and(path("/fapi/v2/balance"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([incomplete])))
        .mount(&server)
        .await;
    let gateway = gateway_against(&server).await;
    assert!(gateway.usdm_wallet_snapshot().await.is_err());
    server.reset().await;
    mount_clock(&server).await;
    Mock::given(method("GET"))
        .and(path("/fapi/v2/balance"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(serde_json::json!([usdm_wallet_row("USDC")])),
        )
        .mount(&server)
        .await;
    let snapshot = gateway.usdm_wallet_snapshot().await.unwrap();
    assert!(
        snapshot
            .observation(&usdm_wallet_instrument("USDT"), Utc::now())
            .is_none()
    );
    assert!(
        snapshot
            .observation(&usdm_wallet_instrument("USDC"), Utc::now())
            .is_some()
    );
}

#[path = "wiremock_rest/bulk_query_capability.rs"]
mod bulk_query_capability;

#[path = "wiremock_rest/individual_query_capability.rs"]
mod individual_query_capability;
#[tokio::test]
async fn spot_wallet_exact_total_qualifies_signed_account_response_only() {
    for (free, locked, expected) in [
        ("10", "0.0000000000000000000000000001", None),
        (
            "79228162514264337593543950335",
            "0.0000000000000000000000000001",
            None,
        ),
        (
            "7922816251426433759354395033.5",
            "0.5",
            Some(dec!(7922816251426433759354395034)),
        ),
        (
            "1",
            "0.0000000000000000000000000001",
            Some(dec!(1.0000000000000000000000000001)),
        ),
    ] {
        let server = MockServer::start().await;
        mount_clock(&server).await;
        Mock::given(method("GET"))
            .and(path("/api/v3/account"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "balances": [
                    {"asset":"BTC","free":"0","locked":"0"},
                    {"asset":"USDT","free":free,"locked":locked}
                ]
            })))
            .expect(1)
            .mount(&server)
            .await;
        let gateway = gateway_against(&server).await;
        let result = gateway.spot_wallet_snapshot().await;
        if let Some(total) = expected {
            let snapshot = result.unwrap();
            let view = snapshot
                .observation(&spot_instrument(), Utc::now())
                .unwrap();
            assert_eq!(view.quote().total(), Some(total));
            assert_eq!(view.base().total(), Some(dec!(0)));
        } else {
            assert!(result.is_err());
        }
        let requests = server.received_requests().await.unwrap();
        let account = requests
            .iter()
            .find(|r| r.url.path() == "/api/v3/account")
            .unwrap();
        assert!(account.headers.contains_key("x-mbx-apikey"));
        assert!(
            account
                .url
                .query_pairs()
                .any(|(k, v)| k == "signature" && !v.is_empty())
        );
        assert!(!requests.iter().any(|r| r.url.path().starts_with("/fapi")));
    }
}

#[tokio::test]
async fn account_read_capabilities_match_exact_product_and_fee_route_without_io() {
    let server = MockServer::start().await;
    let full = gateway_against(&server).await;
    let spot = gateway_against(&server).await.spot_only();
    for gateway in [&full, &spot] {
        assert!(gateway.supports_wallet_snapshot(AssetClass::Spot));
        assert!(!gateway.supports_wallet_snapshot(AssetClass::Future));
        assert!(gateway.supports_fee_schedule(&spot_instrument()));
        let mut invalid = spot_instrument();
        invalid.symbol = "BTC/USDT".into();
        assert!(!gateway.supports_fee_schedule(&invalid));
        invalid = spot_instrument();
        invalid.venue = Venue::Okx;
        assert!(!gateway.supports_fee_schedule(&invalid));
        invalid = spot_instrument();
        invalid.symbol.clear();
        assert!(!gateway.supports_fee_schedule(&invalid));
    }
    assert!(full.supports_wallet_snapshot(AssetClass::Perpetual));
    assert!(!spot.supports_wallet_snapshot(AssetClass::Perpetual));
    assert!(full.supports_fee_schedule(&usdm_fee_instrument()));
    assert!(!spot.supports_fee_schedule(&usdm_fee_instrument()));
    let mut invalid = usdm_fee_instrument();
    invalid.multiplier = dec!(2);
    assert!(!full.supports_fee_schedule(&invalid));
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn usdm_perpetual_amend_order_sends_put_and_accepts() {
    let server = MockServer::start().await;
    mount_clock(&server).await;
    Mock::given(method("PUT"))
        .and(path("/fapi/v1/order"))
        .and(query_param("symbol", "BTCUSDT"))
        .and(query_param("orderId", "987654"))
        .and(query_param("side", "BUY"))
        .and(query_param("quantity", "2"))
        .and(query_param("price", "61000"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "orderId": 987654,
            "symbol": "BTCUSDT",
            "status": "NEW"
        })))
        .expect(1)
        .mount(&server)
        .await;

    let gateway = gateway_against(&server).await;
    let mut order = sample_order(Uuid::new_v4());
    order.asset_class = AssetClass::Perpetual;
    order.order_type = OrderType::Limit;
    order.price = Some(dec!(60000));
    order.exchange_order_id = Some("987654".into());
    assert!(gateway.supports_amend_order(&order));

    let outcome = gateway
        .amend_order(
            &order,
            &OrderAmend {
                new_quantity: Some(dec!(2)),
                new_price: Some(dec!(61000)),
            },
        )
        .await;
    assert_eq!(
        outcome,
        GatewayOutcome::Accepted {
            exchange_order_id: "987654".into()
        }
    );
}

#[tokio::test]
async fn spot_amend_order_sends_cancel_replace_and_returns_new_exchange_id() {
    let server = MockServer::start().await;
    mount_clock(&server).await;
    let order_id = Uuid::new_v4();
    Mock::given(method("POST"))
        .and(path("/api/v3/order/cancelReplace"))
        .and(query_param("symbol", "BTCUSDT"))
        .and(query_param("cancelReplaceMode", "STOP_ON_FAILURE"))
        .and(query_param("cancelOrderId", "111222"))
        .and(query_param("cancelOrigClientOrderId", order_id.to_string()))
        .and(query_param("newClientOrderId", order_id.to_string()))
        .and(query_param("quantity", "1.5"))
        .and(query_param("price", "50500"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "cancelResult": "SUCCESS",
            "newOrderResult": "SUCCESS",
            "newOrderResponse": {
                "symbol": "BTCUSDT",
                "orderId": 333444,
                "clientOrderId": order_id.to_string()
            }
        })))
        .expect(1)
        .mount(&server)
        .await;

    let gateway = gateway_against(&server).await;
    let mut order = sample_order(order_id);
    order.order_type = OrderType::Limit;
    order.price = Some(dec!(50000));
    order.exchange_order_id = Some("111222".into());
    assert!(gateway.supports_amend_order(&order));

    let outcome = gateway
        .amend_order(
            &order,
            &OrderAmend {
                new_quantity: Some(dec!(1.5)),
                new_price: Some(dec!(50500)),
            },
        )
        .await;
    assert_eq!(
        outcome,
        GatewayOutcome::Accepted {
            exchange_order_id: "333444".into()
        }
    );
}

#[tokio::test]
async fn amend_order_rejects_spot_only_perpetual_and_non_limit_without_io() {
    let server = MockServer::start().await;
    let spot = gateway_against(&server).await.spot_only();

    let mut perp = sample_order(Uuid::new_v4());
    perp.asset_class = AssetClass::Perpetual;
    perp.order_type = OrderType::Limit;
    perp.price = Some(dec!(60000));
    perp.exchange_order_id = Some("987654".into());
    assert!(!spot.supports_amend_order(&perp));
    let outcome = spot
        .amend_order(
            &perp,
            &OrderAmend {
                new_quantity: Some(dec!(2)),
                new_price: None,
            },
        )
        .await;
    assert!(matches!(outcome, GatewayOutcome::Rejected { .. }));

    let mut market = sample_order(Uuid::new_v4());
    market.exchange_order_id = Some("111222".into());
    assert!(!spot.supports_amend_order(&market));
    assert!(server.received_requests().await.unwrap().is_empty());
}
