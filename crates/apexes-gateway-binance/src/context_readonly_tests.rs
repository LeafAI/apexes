use super::*;
use apexes_core::{MarketType, OrderType, Side};
use rust_decimal_macros::dec;

fn instrument(product: AssetClass) -> Instrument {
    Instrument::new(
        "BTCUSDT",
        MarketType::Crypto,
        Venue::Binance,
        product,
        Some("BTC".into()),
        Some("USDT".into()),
        dec!(0.1),
        dec!(0.001),
        Decimal::ONE,
    )
    .unwrap()
}

fn gateway(product: AssetClass) -> ContextReadOnlyGateway {
    ContextReadOnlyGateway::new(
        instrument(product),
        "fixture-key".into(),
        "fixture-secret".into(),
    )
    .unwrap()
}

fn order(product: AssetClass) -> Order {
    let now = Utc::now();
    Order {
        id: OrderId(uuid::Uuid::new_v4()),
        exchange_order_id: Some("123".into()),
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        asset_class: product,
        side: Side::Buy,
        order_type: OrderType::Limit,
        quantity: dec!(1),
        price: Some(dec!(100)),
        stop_price: None,
        leverage: None,
        margin_mode: None,
        filled_quantity: Decimal::ZERO,
        status: OrderStatus::New,
        created_at: now,
        updated_at: now,
        reduce_only: false,
    }
}

#[test]
fn capabilities_exact_scope_and_unsupported_products() {
    for product in [AssetClass::Spot, AssetClass::Perpetual] {
        let g = gateway(product);
        let selected = instrument(product);
        let other = if product == AssetClass::Spot {
            AssetClass::Perpetual
        } else {
            AssetClass::Spot
        };
        assert!(g.supports_wallet_snapshot(product));
        assert!(!g.supports_wallet_snapshot(other));
        assert!(g.supports_fee_schedule(&selected));
        assert!(!g.supports_fee_schedule(&instrument(other)));
        assert_eq!(
            g.supports_usdm_position_risk(&selected),
            product == AssetClass::Perpetual
        );
        let mut changed = selected.clone();
        changed.tick_size = dec!(0.01);
        assert!(!g.supports_fee_schedule(&changed));
        assert!(!g.supports_usdm_position_risk(&changed));
        assert!(!g.supports_reduce_only());
        assert!(!g.supports_amend_order(&order(product)));
        assert!(!g.supports_open_order_query(product));
        assert!(!g.supports_foreign_open_order_query(product));
        assert!(
            !g.supports_individual_order_query(IndividualOrderQuery::ExchangeId, &order(product))
        );
    }
}

#[tokio::test]
async fn orders_and_recovery_fail_closed_without_gateway_calls() {
    for product in [AssetClass::Spot, AssetClass::Perpetual] {
        let g = gateway(product);
        let o = order(product);
        for outcome in [
            g.submit_order(&o).await,
            g.cancel_order(&o).await,
            g.submit_bounded_spot_buy(&o, dec!(100)).await,
            g.amend_order(
                &o,
                &OrderAmend {
                    new_quantity: Some(dec!(2)),
                    new_price: None,
                },
            )
            .await,
        ] {
            assert!(matches!(outcome, GatewayOutcome::Rejected { reason } if reason == REFUSED));
        }
        assert!(g.query_order_status(&o).await.is_err());
        assert!(g.query_order_execution(&o).await.is_err());
        assert!(g.query_order_by_client_id(&o).await.is_err());
        assert!(g.query_fills_for_order(&o).await.is_err());
        assert!(g.query_all_open_orders(product).await.is_err());
        assert!(g.count_foreign_open_orders(product).await.is_err());
        assert!(g.spot_sell_inventory("BTCUSDT").await.is_err());
    }
}

#[tokio::test]
async fn cross_product_and_modified_instrument_reads_refused_without_network() {
    let spot = gateway(AssetClass::Spot);
    let usdm = gateway(AssetClass::Perpetual);
    let spot_i = instrument(AssetClass::Spot);
    let futures_i = instrument(AssetClass::Perpetual);
    assert!(spot.usdm_wallet_snapshot().await.is_err());
    assert!(usdm.spot_wallet_snapshot().await.is_err());
    assert!(spot.futures_fee_schedule(&futures_i).await.is_err());
    assert!(usdm.spot_fee_schedule(&spot_i).await.is_err());
    assert!(spot.usdm_position_risk(&futures_i).await.is_err());
    let mut changed = futures_i;
    changed.lot_size = dec!(0.01);
    assert!(usdm.futures_fee_schedule(&changed).await.is_err());
    assert!(usdm.usdm_position_risk(&changed).await.is_err());
}

#[tokio::test]
async fn selected_observations_pass_through_production_parsers_without_order_io() {
    use serde_json::json;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    for product in [AssetClass::Spot, AssetClass::Perpetual] {
        let server = MockServer::start().await;
        let mut g = gateway(product);
        g.inner.rest = g
            .inner
            .rest
            .with_qualification_fixture_origin(&server.uri());
        let selected = instrument(product);
        let clock = if product == AssetClass::Spot {
            "/api/v3/time"
        } else {
            "/fapi/v1/time"
        };
        Mock::given(method("GET"))
            .and(path(clock))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(json!({"serverTime": Utc::now().timestamp_millis()})),
            )
            .mount(&server)
            .await;
        let routes = if product == AssetClass::Spot {
            let commission = json!({"maker":"0.001","taker":"0.002","buyer":"0","seller":"0"});
            vec![
                (
                    "/api/v3/account",
                    json!({"balances":[{"asset":"BTC","free":"0","locked":"1"},
                    {"asset":"USDT","free":"20","locked":"2"}]}),
                ),
                (
                    "/api/v3/account/commission",
                    json!({"symbol":"BTCUSDT",
                    "standardCommission":commission,"specialCommission":{"maker":"0","taker":"0","buyer":"0","seller":"0"},
                    "taxCommission":{"maker":"0","taker":"0","buyer":"0","seller":"0"},
                    "discount":{"enabledForAccount":false,"enabledForSymbol":false,"discountAsset":"BNB","discount":"0"}}),
                ),
            ]
        } else {
            vec![
                (
                    "/fapi/v2/balance",
                    json!([{"asset":"USDT","balance":"100","crossWalletBalance":"95",
                    "crossUnPnl":"-1","availableBalance":"80","maxWithdrawAmount":"70",
                    "marginAvailable":true,"updateTime":0}]),
                ),
                (
                    "/fapi/v1/commissionRate",
                    json!({"symbol":"BTCUSDT","makerCommissionRate":"0.0002",
                    "takerCommissionRate":"0.0004"}),
                ),
                (
                    "/fapi/v2/positionRisk",
                    json!([{"symbol":"BTCUSDT","positionSide":"BOTH","positionAmt":"-2",
                    "entryPrice":"100","breakEvenPrice":"100","markPrice":"101","notional":"-202",
                    "unRealizedProfit":"-2","liquidationPrice":"150","leverage":"5","marginType":"cross",
                    "isolatedMargin":"0","isolatedWallet":"0","updateTime":0}]),
                ),
            ]
        };
        for (route, body) in &routes {
            Mock::given(method("GET"))
                .and(path(*route))
                .respond_with(ResponseTemplate::new(200).set_body_json(body))
                .mount(&server)
                .await;
        }
        if product == AssetClass::Spot {
            let wallet = g.spot_wallet_snapshot().await.unwrap();
            assert_eq!(
                wallet
                    .observation(&selected, Utc::now())
                    .unwrap()
                    .base()
                    .free,
                Decimal::ZERO
            );
            assert!(g.spot_fee_schedule(&selected).await.is_ok());
        } else {
            let wallet = g.usdm_wallet_snapshot().await.unwrap();
            assert_eq!(
                wallet
                    .observation(&selected, Utc::now())
                    .unwrap()
                    .balance()
                    .available,
                dec!(80)
            );
            assert_eq!(
                g.futures_fee_schedule(&selected).await.unwrap().taker_rate,
                dec!(0.0004)
            );
            assert_eq!(
                g.usdm_position_risk(&selected)
                    .await
                    .unwrap()
                    .row()
                    .unwrap()
                    .signed_quantity,
                dec!(-2)
            );
        }
        assert!(matches!(
            g.submit_order(&order(product)).await,
            GatewayOutcome::Rejected { .. }
        ));
        assert!(g.count_foreign_open_orders(product).await.is_err());
        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), routes.len() + 1);
        assert_eq!(requests[0].url.path(), clock);
        for req in &requests[1..] {
            assert!(routes.iter().any(|(p, _)| *p == req.url.path()));
        }
    }
}
