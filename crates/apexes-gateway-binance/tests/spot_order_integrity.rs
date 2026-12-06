//! Runtime Spot response identity and amount regression tests.
//! Every request goes to an ephemeral local HTTP mock.
use apexes_core::{AssetClass, Order, OrderId, OrderStatus, OrderType, Side, Venue};
use apexes_gateway_binance::{BinanceExecutionGateway, BinanceGatewayConfig};
use apexes_oms::{ExecutionGateway, GatewayOutcome};
use chrono::Utc;
use rust_decimal_macros::dec;
use serde_json::{Value, json};
use uuid::Uuid;
use wiremock::matchers::{method, path, query_param};
use wiremock::{Mock, MockServer, ResponseTemplate};

fn selected() -> Order {
    Order {
        reduce_only: false,
        id: OrderId(Uuid::new_v4()),
        exchange_order_id: Some("123".into()),
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        asset_class: AssetClass::Spot,
        side: Side::Buy,
        order_type: OrderType::Limit,
        quantity: dec!(1),
        price: Some(dec!(100)),
        stop_price: None,
        leverage: None,
        margin_mode: None,
        filled_quantity: dec!(0),
        status: OrderStatus::New,
        created_at: Utc::now(),
        updated_at: Utc::now(),
    }
}

async fn setup() -> (MockServer, BinanceExecutionGateway) {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/v3/time"))
        .respond_with(|_: &wiremock::Request| {
            ResponseTemplate::new(200)
                .set_body_json(json!({"serverTime": Utc::now().timestamp_millis()}))
        })
        .mount(&server)
        .await;
    let gateway = BinanceExecutionGateway::new(BinanceGatewayConfig {
        api_key: "fixture".into(),
        api_secret: "fixture-secret".into(),
        spot_base_url: server.uri(),
        futures_base_url: server.uri(),
        recv_window_ms: 5000,
    });
    (server, gateway)
}

fn mutate(value: &Value, field: &str, replacement: Value) -> Value {
    let mut result = value.clone();
    result[field] = replacement;
    result
}

async fn order_response(server: &MockServer, verb: &str, status: u16, response: Value) {
    Mock::given(method(verb))
        .and(path("/api/v3/order"))
        .and(query_param("symbol", "BTCUSDT"))
        .respond_with(ResponseTemplate::new(status).set_body_json(response))
        .expect(1)
        .mount(server)
        .await;
}

fn submit_reply(order: &Order) -> Value {
    json!({"symbol":"BTCUSDT","orderId":123,"clientOrderId":order.id.0.to_string()})
}

fn cancel_reply(order: &Order) -> Value {
    json!({"symbol":"BTCUSDT","orderId":123,"origClientOrderId":order.id.0.to_string(),
           "clientOrderId":"exchange-generated-cancel-id","status":"CANCELED"})
}

fn execution_reply(order: &Order) -> Value {
    json!({"symbol":"BTCUSDT","orderId":123,"clientOrderId":order.id.0.to_string(),"side":"BUY","origQty":"1",
           "status":"PARTIALLY_FILLED","executedQty":"0.25"})
}

fn trade(id: i64) -> Value {
    json!({"symbol":"BTCUSDT","orderId":123,"id":id,"isBuyer":true,
           "price":"100","qty":"0.25","commission":"0.001",
           "commissionAsset":"BNB","time":1700000000000i64})
}

#[tokio::test]
async fn submit_identity_mismatch_is_uncertain_not_rejected() {
    let mut order = selected();
    order.exchange_order_id = None;
    let reply = submit_reply(&order);
    let mut missing = reply.clone();
    missing.as_object_mut().unwrap().remove("clientOrderId");
    for value in [
        missing,
        mutate(&reply, "symbol", json!("ETHUSDT")),
        mutate(&reply, "clientOrderId", json!(Uuid::new_v4().to_string())),
        mutate(&reply, "orderId", json!(0)),
        mutate(&reply, "orderId", json!(-1)),
        mutate(&reply, "orderId", json!("123")),
        mutate(&reply, "orderId", json!(true)),
    ] {
        let (server, gateway) = setup().await;
        order_response(&server, "POST", 200, value).await;
        assert!(matches!(
            gateway.submit_order(&order).await,
            GatewayOutcome::Uncertain { .. }
        ));
    }
    let (server, gateway) = setup().await;
    order_response(&server, "POST", 200, reply).await;
    assert_eq!(
        gateway.submit_order(&order).await,
        GatewayOutcome::Accepted {
            exchange_order_id: "123".into()
        }
    );
}

#[tokio::test]
async fn duplicate_submit_identity_is_uncertain() {
    let mut order = selected();
    order.exchange_order_id = None;
    let (server, gateway) = setup().await;
    let body = format!(
        r#"{{"symbol":"BTCUSDT","orderId":123,"orderId":124,"clientOrderId":"{}"}}"#,
        order.id.0
    );
    Mock::given(method("POST"))
        .and(path("/api/v3/order"))
        .respond_with(ResponseTemplate::new(200).set_body_string(body))
        .expect(1)
        .mount(&server)
        .await;
    assert!(matches!(
        gateway.submit_order(&order).await,
        GatewayOutcome::Uncertain { .. }
    ));
}

#[tokio::test]
async fn server_error_is_never_a_negative_spot_status_lookup() {
    let order = selected();
    let (server, gateway) = setup().await;
    Mock::given(method("GET"))
        .and(path("/api/v3/order"))
        .respond_with(
            ResponseTemplate::new(503)
                .set_body_json(json!({"code":-2013,"msg":"Order does not exist."})),
        )
        .mount(&server)
        .await;
    assert!(gateway.query_order_status(&order).await.is_err());
}

#[tokio::test]
async fn status_lookup_preserves_non_missing_binance_error_details() {
    let order = selected();
    let (server, gateway) = setup().await;
    let body = json!({"code":-1021,"msg":"Timestamp outside recvWindow"});
    Mock::given(method("GET"))
        .and(path("/api/v3/order"))
        .and(query_param("symbol", "BTCUSDT"))
        .respond_with(ResponseTemplate::new(400).set_body_json(body))
        .expect(2) // explicit timestamp rejection permits one synchronized retry
        .mount(&server)
        .await;

    let error = gateway.query_order_status(&order).await.unwrap_err();
    assert!(error.contains("HTTP 400"));
    assert!(error.contains("-1021"));
    assert!(error.contains("Timestamp outside recvWindow"));
}

#[tokio::test]
async fn only_explicit_unknown_order_error_is_negative_across_other_client_errors() {
    let order = selected();
    for (status, code, message) in [
        (400, -1022, "Invalid signature"),
        (400, -2014, "API-key format invalid"),
        (400, -2015, "Invalid API-key, IP, or permissions"),
        (400, -1003, "Too many requests"),
    ] {
        let (server, gateway) = setup().await;
        order_response(&server, "GET", status, json!({"code":code,"msg":message})).await;
        let error = gateway.query_order_status(&order).await.unwrap_err();
        assert!(error.contains(&code.to_string()), "{error}");
        assert!(error.contains(message), "{error}");
    }
}

#[tokio::test]
async fn execution_snapshot_preserves_missing_order_error_details() {
    let order = selected();
    let (server, gateway) = setup().await;
    let body = json!({"code":-2013,"msg":"Order does not exist."});
    order_response(&server, "GET", 400, body).await;

    let error = gateway.query_order_execution(&order).await.unwrap_err();
    assert!(error.contains("HTTP 400"));
    assert!(error.contains("-2013"));
    assert!(error.contains("Order does not exist"));
}

#[tokio::test]
async fn status_lookup_preserves_authentication_rejection_details() {
    let order = selected();
    let (server, gateway) = setup().await;
    let body = json!({"code":-2015,"msg":"Invalid API-key, IP, or permissions"});
    order_response(&server, "GET", 400, body.clone()).await;

    let error = gateway.query_order_status(&order).await.unwrap_err();
    assert!(error.contains("HTTP 400"));
    assert!(error.contains("-2015"));
    assert!(error.contains("Invalid API-key, IP, or permissions"));
}

#[tokio::test]
async fn cancellation_requires_original_client_id_and_terminal_state() {
    let order = selected();
    let reply = cancel_reply(&order);
    let mut missing = reply.clone();
    missing.as_object_mut().unwrap().remove("origClientOrderId");
    for value in [
        missing,
        mutate(&reply, "symbol", json!("ETHUSDT")),
        mutate(&reply, "orderId", json!(124)),
        mutate(
            &reply,
            "origClientOrderId",
            json!(Uuid::new_v4().to_string()),
        ),
        mutate(&reply, "status", json!("NEW")),
        mutate(&reply, "status", json!("FILLED")),
        mutate(&reply, "status", json!("EXPIRED")),
    ] {
        let (server, gateway) = setup().await;
        order_response(&server, "DELETE", 200, value).await;
        assert!(matches!(
            gateway.cancel_order(&order).await,
            GatewayOutcome::Uncertain { .. }
        ));
    }
    let (server, gateway) = setup().await;
    Mock::given(method("DELETE"))
        .and(path("/api/v3/order"))
        .and(query_param("orderId", "123"))
        .and(query_param("origClientOrderId", order.id.0.to_string()))
        .and(query_param("symbol", "BTCUSDT"))
        .respond_with(ResponseTemplate::new(200).set_body_json(reply))
        .expect(1)
        .mount(&server)
        .await;
    assert_eq!(
        gateway.cancel_order(&order).await,
        GatewayOutcome::Accepted {
            exchange_order_id: "123".into()
        }
    );
}

#[tokio::test]
async fn invalid_scope_and_exchange_id_do_not_send_order_requests() {
    let (server, gateway) = setup().await;
    for id in [
        "0",
        "-1",
        "00123",
        "+123",
        "123&symbol=ETHUSDT",
        "9223372036854775808",
    ] {
        let mut order = selected();
        order.exchange_order_id = Some(id.into());
        assert!(matches!(
            gateway.cancel_order(&order).await,
            GatewayOutcome::Rejected { .. }
        ));
        assert!(gateway.query_order_status(&order).await.is_err());
        assert!(gateway.query_order_execution(&order).await.is_err());
        assert!(gateway.query_fills_for_order(&order).await.is_err());
    }
    let mut order = selected();
    order.symbol = "BTCUSDT&side=SELL".into();
    assert!(matches!(
        gateway.submit_order(&order).await,
        GatewayOutcome::Rejected { .. }
    ));
    assert!(gateway.query_order_by_client_id(&order).await.is_err());
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn status_and_execution_refuse_same_invalid_snapshot() {
    let order = selected();
    let reply = execution_reply(&order);
    let mut missing = reply.clone();
    missing.as_object_mut().unwrap().remove("origQty");
    for value in [
        missing,
        mutate(&reply, "symbol", json!("ETHUSDT")),
        mutate(&reply, "orderId", json!(124)),
        mutate(&reply, "side", json!("SELL")),
        mutate(&reply, "clientOrderId", json!("other")),
        mutate(&reply, "origQty", json!("2")),
        mutate(&reply, "executedQty", json!("-0.01")),
        mutate(&reply, "executedQty", json!("1.01")),
        mutate(&reply, "executedQty", json!("0")),
        mutate(&reply, "executedQty", json!("1")),
        mutate(&reply, "status", json!("NEW")),
        mutate(&reply, "status", json!("FILLED")),
        mutate(&reply, "status", json!("REJECTED")),
        mutate(&reply, "status", json!("PENDING_CANCEL")),
    ] {
        let (server, gateway) = setup().await;
        Mock::given(method("GET"))
            .and(path("/api/v3/order"))
            .and(query_param("orderId", "123"))
            .respond_with(ResponseTemplate::new(200).set_body_json(value))
            .expect(2)
            .mount(&server)
            .await;
        assert!(gateway.query_order_status(&order).await.is_err());
        assert!(gateway.query_order_execution(&order).await.is_err());
    }
}

#[tokio::test]
async fn valid_execution_states_include_cancelled_partial_fill() {
    let order = selected();
    for (wire_status, quantity, expected) in [
        ("NEW", "0", OrderStatus::New),
        ("PARTIALLY_FILLED", "0.25", OrderStatus::PartiallyFilled),
        ("FILLED", "1", OrderStatus::Filled),
        ("CANCELED", "0.25", OrderStatus::Cancelled),
        ("EXPIRED", "0", OrderStatus::Cancelled),
        ("EXPIRED_IN_MATCH", "0.25", OrderStatus::Cancelled),
        ("REJECTED", "0", OrderStatus::Rejected),
    ] {
        let (server, gateway) = setup().await;
        let mut response = execution_reply(&order);
        response["status"] = json!(wire_status);
        response["executedQty"] = json!(quantity);
        // Query by exchange ID: cancellation may have changed client ID.
        if wire_status == "CANCELED" {
            response["clientOrderId"] = json!("exchange-generated-cancel-id");
        }
        Mock::given(method("GET"))
            .and(path("/api/v3/order"))
            .and(query_param("orderId", "123"))
            .respond_with(ResponseTemplate::new(200).set_body_json(response))
            .expect(2)
            .mount(&server)
            .await;
        assert_eq!(
            gateway.query_order_status(&order).await.unwrap(),
            Some(expected)
        );
        let observed = gateway.query_order_execution(&order).await.unwrap();
        assert_eq!(observed.status, expected);
        assert_eq!(observed.executed_quantity.to_string(), quantity);
    }
}

#[tokio::test]
async fn only_explicit_http_400_unknown_order_is_negative_status_lookup() {
    let order = selected();
    for status in [400, 404, 200] {
        let (server, gateway) = setup().await;
        order_response(
            &server,
            "GET",
            status,
            json!({"code":-2013,"msg":"Order does not exist."}),
        )
        .await;
        let observed = gateway.query_order_status(&order).await;
        if status == 400 {
            assert_eq!(observed.unwrap(), None);
        } else {
            assert!(observed.is_err());
        }
    }
}

async fn trades_response(server: &MockServer, trades: Value) {
    Mock::given(method("GET"))
        .and(path("/api/v3/myTrades"))
        .and(query_param("symbol", "BTCUSDT"))
        .and(query_param("orderId", "123"))
        .and(query_param("limit", "1000"))
        .respond_with(ResponseTemplate::new(200).set_body_json(trades))
        .expect(1)
        .mount(server)
        .await;
}

#[tokio::test]
async fn trades_lookup_preserves_missing_order_error_details() {
    let order = selected();
    let (server, gateway) = setup().await;
    Mock::given(method("GET"))
        .and(path("/api/v3/myTrades"))
        .and(query_param("symbol", "BTCUSDT"))
        .and(query_param("orderId", "123"))
        .and(query_param("limit", "1000"))
        .respond_with(
            ResponseTemplate::new(400)
                .set_body_json(json!({"code":-2013,"msg":"Order does not exist."})),
        )
        .expect(1)
        .mount(&server)
        .await;

    let error = gateway.query_fills_for_order(&order).await.unwrap_err();
    assert!(error.contains("HTTP 400"));
    assert!(error.contains("-2013"));
    assert!(error.contains("Order does not exist"));
}

#[tokio::test]
async fn runtime_trades_require_exact_order_side_and_valid_amounts() {
    let order = selected();
    let good = trade(0);
    let mut missing = good.clone();
    missing.as_object_mut().unwrap().remove("orderId");
    for invalid in [
        missing,
        mutate(&good, "symbol", json!("ETHUSDT")),
        mutate(&good, "orderId", json!(124)),
        mutate(&good, "isBuyer", json!(false)),
        mutate(&good, "id", json!(-1)),
        mutate(&good, "price", json!("0")),
        mutate(&good, "qty", json!("0")),
        mutate(&good, "qty", json!("1.01")),
        mutate(&good, "commission", json!("-0.1")),
        mutate(&good, "commissionAsset", json!("")),
        mutate(&good, "commissionAsset", json!("bnb")),
        mutate(&good, "time", json!(i64::MAX)),
    ] {
        let (server, gateway) = setup().await;
        trades_response(&server, json!([trade(99), invalid])).await;
        assert!(gateway.query_fills_for_order(&order).await.is_err());
    }
}

#[tokio::test]
async fn duplicate_excess_and_saturated_trade_pages_are_refused() {
    let order = selected();
    let over = mutate(&trade(2), "qty", json!("0.8"));
    let saturated: Vec<_> = (0..1000)
        .map(|id| mutate(&trade(id), "qty", json!("0.0001")))
        .collect();
    for rows in [
        json!([trade(1), trade(1)]),
        json!([trade(1), over]),
        json!(saturated),
    ] {
        let (server, gateway) = setup().await;
        trades_response(&server, rows).await;
        assert!(gateway.query_fills_for_order(&order).await.is_err());
    }
}

#[tokio::test]
async fn valid_trade_page_preserves_zero_trade_id_and_precise_fees() {
    let order = selected();
    let (server, gateway) = setup().await;
    trades_response(&server, json!([trade(0), trade(1)])).await;
    let fills = gateway.query_fills_for_order(&order).await.unwrap();
    assert_eq!(fills.len(), 2);
    assert_eq!(fills[0].exchange_trade_id, "0");
    assert_eq!(fills[0].quantity, dec!(0.25));
    assert_eq!(fills[0].fee, dec!(0.001));
    assert_eq!(fills[0].fee_currency.as_deref(), Some("BNB"));
}
