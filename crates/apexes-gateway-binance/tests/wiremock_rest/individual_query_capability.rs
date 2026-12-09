use super::*;
use apexes_oms::IndividualOrderQuery::{self, *};

const KINDS: [IndividualOrderQuery; 4] = [ExchangeId, ClientId, ExecutionSnapshot, FillHistory];

#[tokio::test]
async fn individual_query_capability_is_pure_and_exactly_product_scoped() {
    let server = MockServer::start().await;
    mount_clock(&server).await;
    let gateway = gateway_against(&server).await;
    let mut spot = sample_order(Uuid::new_v4());
    spot.exchange_order_id = Some("12".into());
    let mut perpetual = spot.clone();
    perpetual.asset_class = AssetClass::Perpetual;
    for kind in KINDS {
        assert!(gateway.supports_individual_order_query(kind, &spot));
        assert!(gateway.supports_individual_order_query(kind, &perpetual));
    }
    for asset in [AssetClass::Future, AssetClass::Equity, AssetClass::Option] {
        let mut other = spot.clone();
        other.asset_class = asset;
        for kind in KINDS {
            assert!(!gateway.supports_individual_order_query(kind, &other));
        }
    }
    let spot_only = gateway.spot_only();
    for kind in KINDS {
        assert!(spot_only.supports_individual_order_query(kind, &spot));
        assert!(!spot_only.supports_individual_order_query(kind, &perpetual));
    }
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn individual_query_capability_rejects_invalid_identity_without_network_io() {
    let server = MockServer::start().await;
    mount_clock(&server).await;
    let gateway = gateway_against(&server).await;
    for asset in [AssetClass::Spot, AssetClass::Perpetual] {
        let mut order = sample_order(Uuid::new_v4());
        order.asset_class = asset;
        for id in [
            None,
            Some(""),
            Some("0"),
            Some("-1"),
            Some("01"),
            Some("1&symbol=OTHER"),
            Some("9223372036854775808"),
        ] {
            order.exchange_order_id = id.map(str::to_owned);
            assert!(gateway.supports_individual_order_query(ClientId, &order));
            for kind in [ExchangeId, ExecutionSnapshot, FillHistory] {
                assert!(!gateway.supports_individual_order_query(kind, &order));
            }
        }
        order.exchange_order_id = Some("12".into());
        for invalid in [
            "",
            "BTC/USDT",
            "BTCUSDT&orderId=1",
            "btcusdt",
            "BTC USDT",
            &"A".repeat(129),
        ] {
            let mut bad = order.clone();
            bad.symbol = invalid.into();
            for kind in KINDS {
                assert!(!gateway.supports_individual_order_query(kind, &bad));
            }
        }
        let mut bad = order.clone();
        bad.venue = Venue::Okx;
        for kind in KINDS {
            assert!(!gateway.supports_individual_order_query(kind, &bad));
        }
        let mut bad = order.clone();
        bad.id = OrderId(Uuid::nil());
        for kind in KINDS {
            assert!(!gateway.supports_individual_order_query(kind, &bad));
        }
    }
    let mut protective = reduce_order();
    assert!(gateway.supports_individual_order_query(ClientId, &protective));
    assert!(!gateway.supports_individual_order_query(ExchangeId, &protective));
    protective.exchange_order_id = Some("10".into());
    for kind in KINDS {
        assert!(gateway.supports_individual_order_query(kind, &protective));
    }
    protective.asset_class = AssetClass::Spot;
    for kind in KINDS {
        assert!(!gateway.supports_individual_order_query(kind, &protective));
    }
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn individual_query_capability_does_not_change_synthetic_missing_id_results() {
    let server = MockServer::start().await;
    mount_clock(&server).await;
    let gateway = gateway_against(&server).await;
    for asset in [AssetClass::Spot, AssetClass::Perpetual] {
        let mut order = sample_order(Uuid::new_v4());
        order.asset_class = asset;
        assert!(!gateway.supports_individual_order_query(ExchangeId, &order));
        assert!(!gateway.supports_individual_order_query(ExecutionSnapshot, &order));
        assert!(!gateway.supports_individual_order_query(FillHistory, &order));
        assert!(gateway.query_order_status(&order).await.unwrap().is_none());
        assert!(gateway.query_order_execution(&order).await.is_err());
        assert!(
            gateway
                .query_fills_for_order(&order)
                .await
                .unwrap()
                .is_empty()
        );
    }
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn individual_query_capability_negative_lookup_preserves_signed_endpoint_scope() {
    let server = MockServer::start().await;
    mount_clock(&server).await;
    for path_name in ["/api/v3/order", "/fapi/v1/order"] {
        Mock::given(method("GET"))
            .and(path(path_name))
            .respond_with(
                ResponseTemplate::new(400)
                    .set_body_json(serde_json::json!({"code":-2013,"msg":"Order does not exist."})),
            )
            .expect(3)
            .mount(&server)
            .await;
    }
    for path_name in ["/api/v3/myTrades", "/fapi/v1/userTrades"] {
        Mock::given(method("GET"))
            .and(path(path_name))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([])))
            .expect(1)
            .mount(&server)
            .await;
    }
    let gateway = gateway_against(&server).await;
    for asset in [AssetClass::Spot, AssetClass::Perpetual] {
        let mut order = sample_order(Uuid::new_v4());
        order.asset_class = asset;
        order.exchange_order_id = Some("12".into());
        for kind in KINDS {
            assert!(gateway.supports_individual_order_query(kind, &order));
        }
        assert!(gateway.query_order_status(&order).await.unwrap().is_none());
        assert!(
            gateway
                .query_order_by_client_id(&order)
                .await
                .unwrap()
                .is_none()
        );
        assert!(gateway.query_order_execution(&order).await.is_err());
        assert!(
            gateway
                .query_fills_for_order(&order)
                .await
                .unwrap()
                .is_empty()
        );
    }
    let requests = server.received_requests().await.unwrap();
    let selected = requests
        .iter()
        .filter(|r| r.url.path().ends_with("/order") || r.url.path().ends_with("Trades"))
        .collect::<Vec<_>>();
    assert_eq!(selected.len(), 8);
    for request in selected {
        assert!(request.headers.contains_key("x-mbx-apikey"));
        assert!(
            request
                .url
                .query_pairs()
                .any(|(k, v)| k == "signature" && !v.is_empty())
        );
        assert!(
            request
                .url
                .query_pairs()
                .any(|(k, v)| k == "symbol" && v == "BTCUSDT")
        );
    }
}
