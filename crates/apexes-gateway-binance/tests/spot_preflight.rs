//! Regression coverage for managed Spot preflight exchange filters and fee evidence.

use apexes_gateway_binance::{BinanceExecutionGateway, BinanceGatewayConfig};
use rust_decimal_macros::dec;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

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
        Mock::given(method("GET"))
            .and(path(time_path))
            .respond_with(|_: &wiremock::Request| {
                ResponseTemplate::new(200).set_body_json(
                    serde_json::json!({"serverTime": chrono::Utc::now().timestamp_millis()}),
                )
            })
            .with_priority(1)
            .mount(server)
            .await;
    }
}

fn commission_response(symbol: &str) -> serde_json::Value {
    serde_json::json!({
        "symbol":symbol,
        "standardCommission":{"maker":"0.001","taker":"0.002","buyer":"0.0001","seller":"0.0002"},
        "specialCommission":{"maker":"0.003","taker":"0.001","buyer":"0.0003","seller":"0.0004"},
        "taxCommission":{"maker":"0.0001","taker":"0.0002","buyer":"0.00001","seller":"0.00002"},
        "discount":{"enabledForAccount":true,"enabledForSymbol":true,"discountAsset":"BNB","discount":"0.25"}
    })
}

async fn mount_commission(server: &MockServer) {
    use wiremock::matchers::{header, query_param};
    Mock::given(method("GET"))
        .and(path("/api/v3/account/commission"))
        .and(query_param("symbol", "BTCUSDT"))
        .and(header("X-MBX-APIKEY", "test-api-key"))
        .respond_with(|request: &wiremock::Request| {
            assert!(
                request
                    .url
                    .query()
                    .unwrap_or_default()
                    .contains("signature=")
            );
            ResponseTemplate::new(200).set_body_json(commission_response("BTCUSDT"))
        })
        .mount(server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/v3/ticker/price"))
        .and(wiremock::matchers::query_param("symbol", "BNBUSDT"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"price":"300"})))
        .mount(server)
        .await;
}

#[tokio::test]
async fn disabled_discount_uses_quote_fallback_without_querying_discount_asset() {
    use apexes_core::{AssetClass, OrderType, Side, Venue};
    use apexes_oms::ExecutionGateway;
    use apexes_strategy::{OrderIntent, OrderRouting};
    use wiremock::matchers::query_param;

    for (enabled_for_account, enabled_for_symbol, should_accept) in [
        (false, true, true),
        (true, false, true),
        (true, true, false),
    ] {
        let server = MockServer::start().await;
        mount_clock(&server).await;
        mount_commission(&server).await;

        let mut commission = commission_response("BTCUSDT");
        commission["discount"]["enabledForAccount"] = serde_json::json!(enabled_for_account);
        commission["discount"]["enabledForSymbol"] = serde_json::json!(enabled_for_symbol);
        commission["discount"]["discountAsset"] = serde_json::json!("");
        commission["discount"]
            .as_object_mut()
            .unwrap()
            .remove("discount");
        Mock::given(method("GET"))
            .and(path("/api/v3/account/commission"))
            .and(query_param("symbol", "BTCUSDT"))
            .respond_with(ResponseTemplate::new(200).set_body_json(commission))
            .with_priority(1)
            .expect(1)
            .mount(&server)
            .await;

        Mock::given(method("GET"))
            .and(path("/api/v3/ticker/price"))
            .and(query_param("symbol", "BNBUSDT"))
            .respond_with(ResponseTemplate::new(500))
            .with_priority(1)
            .expect(0)
            .mount(&server)
            .await;

        Mock::given(method("GET"))
            .and(path("/api/v3/exchangeInfo"))
            .and(query_param("symbol", "BTCUSDT"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "symbols": [{
                    "symbol": "BTCUSDT",
                    "baseAsset": "BTC",
                    "quoteAsset": "USDT",
                    "status": "TRADING",
                    "isSpotTradingAllowed": true,
                    "orderTypes": ["LIMIT", "MARKET"],
                    "filters": [
                        {"filterType": "LOT_SIZE", "minQty": "0.01", "maxQty": "100", "stepSize": "0.01"},
                        {"filterType": "PRICE_FILTER", "minPrice": "0.1", "maxPrice": "1000", "tickSize": "0.1"},
                        {"filterType": "NOTIONAL", "minNotional": "5", "maxNotional": "200",
                         "applyMinToMarket": true, "applyMaxToMarket": true, "avgPriceMins": 0}
                    ]
                }]
            })))
            .expect(1)
            .mount(&server)
            .await;

        Mock::given(method("GET"))
            .and(path("/api/v3/account"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "balances": [
                    {"asset": "USDT", "free": "50", "locked": "900"},
                    {"asset": "BTC", "free": "2", "locked": "3"}
                ]
            })))
            .expect(if should_accept { 1 } else { 0 })
            .mount(&server)
            .await;

        let gateway = gateway_against(&server).await;
        let intent = OrderIntent {
            reduce_only: false,
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            asset_class: AssetClass::Spot,
            side: Side::Buy,
            order_type: OrderType::Limit,
            quantity: dec!(1.27),
            price: Some(dec!(101.27)),
            stop_price: None,
            execution_algo: None,
            routing: OrderRouting::Fixed,
            leverage: None,
            margin_mode: None,
        };
        let result = gateway.spot_preflight(&intent).await;
        if should_accept {
            let evidence = result.unwrap();
            assert_eq!(evidence.commission.discount_asset, None);
            assert_eq!(
                evidence.commission.discounted_rate,
                evidence.commission.rate
            );
            assert_eq!(evidence.discount_balance, None);
            assert_eq!(evidence.free_quote, dec!(50));
            assert_eq!(evidence.free_base, dec!(2));
        } else {
            assert!(result.unwrap_err().contains("invalid discount asset"));
        }
    }
}

#[tokio::test]
async fn spot_preflight_enforces_dynamic_percent_price_filters_by_side() {
    use apexes_core::{AssetClass, OrderType, Side, Venue};
    use apexes_oms::ExecutionGateway;
    use apexes_strategy::{OrderIntent, OrderRouting};
    use wiremock::matchers::query_param;

    let server = MockServer::start().await;
    mount_clock(&server).await;
    mount_commission(&server).await;
    Mock::given(method("GET"))
        .and(path("/api/v3/exchangeInfo"))
        .and(query_param("symbol", "BTCUSDT"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "symbols": [{
                "symbol": "BTCUSDT",
                "baseAsset": "BTC",
                "quoteAsset": "USDT",
                "status": "TRADING",
                "isSpotTradingAllowed": true,
                "orderTypes": ["LIMIT", "MARKET"],
                "filters": [
                    {"filterType": "LOT_SIZE", "minQty": "0.01", "maxQty": "100", "stepSize": "0.01"},
                    {"filterType": "MARKET_LOT_SIZE", "minQty": "0.01", "maxQty": "100", "stepSize": "0.01"},
                    {"filterType": "PRICE_FILTER", "minPrice": "0.1", "maxPrice": "1000", "tickSize": "0.1"},
                    {"filterType": "NOTIONAL", "minNotional": "5", "maxNotional": "200",
                     "applyMinToMarket": true, "applyMaxToMarket": true, "avgPriceMins": 5},
                    {"filterType": "PERCENT_PRICE", "multiplierDown": "0.8", "multiplierUp": "1.2",
                     "avgPriceMins": 5},
                    {"filterType": "PERCENT_PRICE_BY_SIDE",
                     "bidMultiplierDown": "0.9", "bidMultiplierUp": "1.1",
                     "askMultiplierDown": "0.95", "askMultiplierUp": "1.05",
                     "avgPriceMins": 5}
                ]
            }]
        })))
        .expect(5)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/v3/avgPrice"))
        .and(query_param("symbol", "BTCUSDT"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "mins": 5,
            "price": "100",
            "closeTime": chrono::Utc::now().timestamp_millis()
        })))
        .expect(5)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/v3/account"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "balances": [
                {"asset": "USDT", "free": "1000", "locked": "0"},
                {"asset": "BTC", "free": "2", "locked": "0"},
                {"asset": "BNB", "free": "1", "locked": "0"}
            ]
        })))
        .expect(3)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/v3/ticker/price"))
        .and(query_param("symbol", "BTCUSDT"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"price": "100"})))
        .expect(1)
        .mount(&server)
        .await;

    let gateway = gateway_against(&server).await;
    let mut intent = OrderIntent {
        reduce_only: false,
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        asset_class: AssetClass::Spot,
        side: Side::Buy,
        order_type: OrderType::Limit,
        quantity: dec!(1),
        price: Some(dec!(100)),
        stop_price: None,
        execution_algo: None,
        routing: OrderRouting::Fixed,
        leverage: None,
        margin_mode: None,
    };

    assert!(gateway.spot_preflight(&intent).await.is_ok());
    intent.price = Some(dec!(111));
    assert!(gateway.spot_preflight(&intent).await.is_err()); // bid upper bound
    intent.side = Side::Sell;
    intent.price = Some(dec!(94));
    assert!(gateway.spot_preflight(&intent).await.is_err()); // ask lower bound
    intent.price = Some(dec!(100));
    assert!(gateway.spot_preflight(&intent).await.is_ok());

    // A managed MARKET buy is converted to a bounded LIMIT IOC. Its cap
    // must pass the same dynamic price-band checks before dispatch.
    intent.side = Side::Buy;
    intent.order_type = OrderType::Market;
    intent.price = None;
    let market_buy = gateway.spot_preflight(&intent).await.unwrap();
    assert_eq!(market_buy.market_buy_cap, Some(dec!(100)));
}

#[tokio::test]
async fn spot_preflight_enforces_generic_percent_price_filter() {
    use apexes_core::{AssetClass, OrderType, Side, Venue};
    use apexes_oms::ExecutionGateway;
    use apexes_strategy::{OrderIntent, OrderRouting};
    use wiremock::matchers::query_param;

    let server = MockServer::start().await;
    mount_clock(&server).await;
    mount_commission(&server).await;
    Mock::given(method("GET"))
        .and(path("/api/v3/exchangeInfo"))
        .and(query_param("symbol", "BTCUSDT"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "symbols": [{
                "symbol": "BTCUSDT", "baseAsset": "BTC", "quoteAsset": "USDT",
                "status": "TRADING", "isSpotTradingAllowed": true,
                "orderTypes": ["LIMIT"],
                "filters": [
                    {"filterType": "LOT_SIZE", "minQty": "0.01", "maxQty": "100", "stepSize": "0.01"},
                    {"filterType": "PRICE_FILTER", "minPrice": "0.1", "maxPrice": "1000", "tickSize": "0.1"},
                    {"filterType": "NOTIONAL", "minNotional": "5", "maxNotional": "200",
                     "applyMinToMarket": true, "applyMaxToMarket": true, "avgPriceMins": 0},
                    {"filterType": "PERCENT_PRICE", "multiplierDown": "0.9", "multiplierUp": "1.05",
                     "avgPriceMins": 0}
                ]
            }]
        })))
        .expect(2)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/v3/ticker/price"))
        .and(query_param("symbol", "BTCUSDT"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"price": "100"})))
        .expect(2)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/v3/account"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "balances": [
                {"asset": "USDT", "free": "1000", "locked": "0"},
                {"asset": "BTC", "free": "2", "locked": "0"},
                {"asset": "BNB", "free": "1", "locked": "0"}
            ]
        })))
        .expect(1)
        .mount(&server)
        .await;

    let gateway = gateway_against(&server).await;
    let mut intent = OrderIntent {
        reduce_only: false,
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        asset_class: AssetClass::Spot,
        side: Side::Buy,
        order_type: OrderType::Limit,
        quantity: dec!(1),
        price: Some(dec!(106)),
        stop_price: None,
        execution_algo: None,
        routing: OrderRouting::Fixed,
        leverage: None,
        margin_mode: None,
    };
    assert!(gateway.spot_preflight(&intent).await.is_err());
    intent.price = Some(dec!(104));
    assert!(gateway.spot_preflight(&intent).await.is_ok());
}

#[tokio::test]
async fn spot_preflight_rejects_stale_percent_price_reference() {
    use apexes_core::{AssetClass, OrderType, Side, Venue};
    use apexes_oms::ExecutionGateway;
    use apexes_strategy::{OrderIntent, OrderRouting};
    use wiremock::matchers::query_param;

    let server = MockServer::start().await;
    mount_clock(&server).await;
    mount_commission(&server).await;
    Mock::given(method("GET"))
        .and(path("/api/v3/exchangeInfo"))
        .and(query_param("symbol", "BTCUSDT"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "symbols": [{
                "symbol": "BTCUSDT", "baseAsset": "BTC", "quoteAsset": "USDT",
                "status": "TRADING", "isSpotTradingAllowed": true,
                "orderTypes": ["LIMIT"],
                "filters": [
                    {"filterType": "LOT_SIZE", "minQty": "0.01", "maxQty": "100", "stepSize": "0.01"},
                    {"filterType": "PRICE_FILTER", "minPrice": "0.1", "maxPrice": "1000", "tickSize": "0.1"},
                    {"filterType": "NOTIONAL", "minNotional": "5", "maxNotional": "200",
                     "applyMinToMarket": true, "applyMaxToMarket": true, "avgPriceMins": 0},
                    {"filterType": "PERCENT_PRICE_BY_SIDE",
                     "bidMultiplierDown": "0.9", "bidMultiplierUp": "1.1",
                     "askMultiplierDown": "0.9", "askMultiplierUp": "1.1",
                     "avgPriceMins": 5}
                ]
            }]
        })))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/v3/avgPrice"))
        .and(query_param("symbol", "BTCUSDT"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "mins": 5,
            "price": "100",
            "closeTime": chrono::Utc::now().timestamp_millis() - 60_000
        })))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/v3/account/commission"))
        .respond_with(ResponseTemplate::new(500))
        .with_priority(1)
        .expect(0)
        .mount(&server)
        .await;

    let gateway = gateway_against(&server).await;
    let intent = OrderIntent {
        reduce_only: false,
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        asset_class: AssetClass::Spot,
        side: Side::Buy,
        order_type: OrderType::Limit,
        quantity: dec!(1),
        price: Some(dec!(100)),
        stop_price: None,
        execution_algo: None,
        routing: OrderRouting::Fixed,
        leverage: None,
        margin_mode: None,
    };
    assert!(gateway.spot_preflight(&intent).await.is_err());
}

#[tokio::test]
async fn limit_maker_sell_preflight_never_rounds_above_its_execution_price_cap() {
    use apexes_core::{AssetClass, OrderType, Side, Venue};
    use apexes_oms::ExecutionGateway;
    use apexes_strategy::{OrderIntent, OrderRouting};
    use wiremock::matchers::query_param;

    let server = MockServer::start().await;
    mount_clock(&server).await;
    mount_commission(&server).await;
    Mock::given(method("GET"))
        .and(path("/api/v3/exchangeInfo"))
        .and(query_param("symbol", "BTCUSDT"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "symbols": [{
                "symbol": "BTCUSDT", "baseAsset": "BTC", "quoteAsset": "USDT",
                "status": "TRADING", "isSpotTradingAllowed": true,
                "orderTypes": ["LIMIT_MAKER"],
                "filters": [
                    {"filterType": "LOT_SIZE", "minQty": "0.01", "maxQty": "100", "stepSize": "0.01"},
                    {"filterType": "PRICE_FILTER", "minPrice": "0.1", "maxPrice": "1000", "tickSize": "0.1"},
                    {"filterType": "NOTIONAL", "minNotional": "5", "maxNotional": "10000",
                     "applyMinToMarket": true, "applyMaxToMarket": true, "avgPriceMins": 0}
                ]
            }]
        })))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/v3/account"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "balances": [
                {"asset": "BTC", "free": "5", "locked": "0"},
                {"asset": "USDT", "free": "0", "locked": "0"},
                {"asset": "BNB", "free": "1", "locked": "0"}
            ]
        })))
        .expect(1)
        .mount(&server)
        .await;

    let gateway = gateway_against(&server).await;
    let intent = OrderIntent {
        reduce_only: false,
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        asset_class: AssetClass::Spot,
        side: Side::Sell,
        order_type: OrderType::LimitMaker,
        quantity: dec!(1.23),
        price: Some(dec!(100.09)),
        stop_price: None,
        execution_algo: None,
        routing: OrderRouting::Fixed,
        leverage: None,
        margin_mode: None,
    };
    let evidence = gateway.spot_preflight(&intent).await.unwrap();
    assert_eq!(evidence.quantity, dec!(1.23));
    assert_eq!(evidence.price, Some(dec!(100.0)));
    assert_eq!(evidence.reference_price, dec!(100.0));
    assert_eq!(evidence.market_buy_cap, None);
    assert_eq!(evidence.discount_balance.unwrap().free, dec!(1));
}

#[tokio::test]
async fn bounded_market_buy_enforces_limit_notional_even_when_apply_to_market_is_false() {
    use apexes_core::{AssetClass, OrderType, Side, Venue};
    use apexes_oms::ExecutionGateway;
    use apexes_strategy::{OrderIntent, OrderRouting};
    use wiremock::matchers::query_param;

    let server = MockServer::start().await;
    mount_clock(&server).await;
    mount_commission(&server).await;
    Mock::given(method("GET"))
        .and(path("/api/v3/exchangeInfo"))
        .and(query_param("symbol", "BTCUSDT"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "symbols": [{
                "symbol": "BTCUSDT", "baseAsset": "BTC", "quoteAsset": "USDT",
                "status": "TRADING", "isSpotTradingAllowed": true,
                "orderTypes": ["LIMIT", "MARKET"],
                "filters": [
                    {"filterType": "LOT_SIZE", "minQty": "0.01", "maxQty": "100", "stepSize": "0.01"},
                    {"filterType": "MARKET_LOT_SIZE", "minQty": "0.01", "maxQty": "100", "stepSize": "0.1"},
                    {"filterType": "PRICE_FILTER", "minPrice": "0.1", "maxPrice": "1000", "tickSize": "0.1"},
                    {"filterType": "MIN_NOTIONAL", "minNotional": "10", "applyToMarket": false}
                ]
            }]
        })))
        .expect(2)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/v3/ticker/price"))
        .and(query_param("symbol", "BTCUSDT"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(serde_json::json!({"price": "99.99"})),
        )
        .expect(2)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/v3/account"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "balances": [
                {"asset": "USDT", "free": "1000", "locked": "0"},
                {"asset": "BTC", "free": "2", "locked": "0"},
                {"asset": "BNB", "free": "1", "locked": "0"}
            ]
        })))
        .expect(1)
        .mount(&server)
        .await;

    let gateway = gateway_against(&server).await;
    let mut intent = OrderIntent {
        reduce_only: false,
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        asset_class: AssetClass::Spot,
        side: Side::Buy,
        order_type: OrderType::Market,
        // Conforms down to 0.1 under MARKET_LOT_SIZE; cap conforms down to 99.9 => 9.99 < 10.
        quantity: dec!(0.15),
        price: None,
        stop_price: None,
        execution_algo: None,
        routing: OrderRouting::Fixed,
        leverage: None,
        margin_mode: None,
    };
    assert!(
        gateway
            .spot_preflight(&intent)
            .await
            .unwrap_err()
            .contains("limit notional bounds")
    );

    intent.quantity = dec!(0.25);
    let accepted = gateway.spot_preflight(&intent).await.unwrap();
    assert_eq!(accepted.quantity, dec!(0.2));
    assert_eq!(accepted.market_buy_cap, Some(dec!(99.9)));
}

#[tokio::test]
async fn limit_maker_sell_enforces_percent_price_by_side_after_downward_tick_rounding() {
    use apexes_core::{AssetClass, OrderType, Side, Venue};
    use apexes_oms::ExecutionGateway;
    use apexes_strategy::{OrderIntent, OrderRouting};
    use wiremock::matchers::query_param;

    let server = MockServer::start().await;
    mount_clock(&server).await;
    mount_commission(&server).await;
    Mock::given(method("GET"))
        .and(path("/api/v3/exchangeInfo"))
        .and(query_param("symbol", "BTCUSDT"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "symbols": [{
                "symbol": "BTCUSDT", "baseAsset": "BTC", "quoteAsset": "USDT",
                "status": "TRADING", "isSpotTradingAllowed": true,
                "orderTypes": ["LIMIT_MAKER"],
                "filters": [
                    {"filterType": "LOT_SIZE", "minQty": "0.01", "maxQty": "100", "stepSize": "0.01"},
                    {"filterType": "PRICE_FILTER", "minPrice": "0.1", "maxPrice": "1000", "tickSize": "0.1"},
                    {"filterType": "NOTIONAL", "minNotional": "5", "maxNotional": "10000",
                     "applyMinToMarket": true, "applyMaxToMarket": true, "avgPriceMins": 0},
                    {"filterType": "PERCENT_PRICE_BY_SIDE",
                     "bidMultiplierDown": "0.8", "bidMultiplierUp": "1.1",
                     "askMultiplierDown": "0.95", "askMultiplierUp": "1.05",
                     "avgPriceMins": 5}
                ]
            }]
        })))
        .expect(2)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/v3/avgPrice"))
        .and(query_param("symbol", "BTCUSDT"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "mins": 5,
            "price": "100",
            "closeTime": chrono::Utc::now().timestamp_millis()
        })))
        .expect(2)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/v3/account"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "balances": [
                {"asset": "BTC", "free": "5", "locked": "0"},
                {"asset": "USDT", "free": "0", "locked": "0"},
                {"asset": "BNB", "free": "1", "locked": "0"}
            ]
        })))
        .expect(1)
        .mount(&server)
        .await;

    let gateway = gateway_against(&server).await;
    let mut intent = OrderIntent {
        reduce_only: false,
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        asset_class: AssetClass::Spot,
        side: Side::Sell,
        order_type: OrderType::LimitMaker,
        quantity: dec!(1),
        // Downward tick rounding turns 95.09 into 95.0 (right on the 0.95 ask lower bound),
        // whereas 94.99 rounds to 94.9 and must be refused by PERCENT_PRICE_BY_SIDE.
        price: Some(dec!(94.99)),
        stop_price: None,
        execution_algo: None,
        routing: OrderRouting::Fixed,
        leverage: None,
        margin_mode: None,
    };
    assert!(
        gateway
            .spot_preflight(&intent)
            .await
            .unwrap_err()
            .contains("percent-price")
    );

    intent.price = Some(dec!(95.09));
    let accepted = gateway.spot_preflight(&intent).await.unwrap();
    assert_eq!(accepted.price, Some(dec!(95.0)));
    assert_eq!(accepted.reference_price, dec!(95.0));
}
