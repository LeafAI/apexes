use super::*;

#[tokio::test]
async fn disabled_futures_bulk_list_remains_legacy_empty_without_transport() {
    let server = MockServer::start().await;
    mount_clock(&server).await;
    Mock::given(method("GET"))
        .and(path("/api/v3/openOrders"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([])))
        .expect(1)
        .mount(&server)
        .await;
    let gateway = gateway_against(&server).await.spot_only();
    assert!(gateway.supports_open_order_query(AssetClass::Spot));
    assert!(gateway.supports_foreign_open_order_query(AssetClass::Spot));
    for asset in [
        AssetClass::Perpetual,
        AssetClass::Future,
        AssetClass::Option,
        AssetClass::Equity,
    ] {
        assert!(!gateway.supports_open_order_query(asset));
        assert!(!gateway.supports_foreign_open_order_query(asset));
    }
    assert!(
        gateway
            .query_all_open_orders(AssetClass::Perpetual)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(server.received_requests().await.unwrap().is_empty());
    assert!(
        gateway
            .query_all_open_orders(AssetClass::Spot)
            .await
            .unwrap()
            .is_empty()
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
async fn enabled_bulk_routes_preserve_parseable_rows_and_signed_scope() {
    let server = MockServer::start().await;
    mount_clock(&server).await;
    let spot_id = Uuid::new_v4();
    let futures_id = Uuid::new_v4();
    for (endpoint, id, exchange_id) in [
        ("/api/v3/openOrders", spot_id, 10),
        ("/fapi/v1/openOrders", futures_id, 20),
    ] {
        Mock::given(method("GET")).and(path(endpoint))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([
                {"orderId":exchange_id,"clientOrderId":id.to_string(),"status":"PARTIALLY_FILLED"},
                {"orderId":exchange_id+1,"clientOrderId":"manual","status":"NEW"},
                {"orderId":exchange_id+2,"clientOrderId":Uuid::new_v4().to_string(),"status":"PENDING_CANCEL"}
            ])))
            .expect(1).mount(&server).await;
    }
    let gateway = gateway_against(&server).await;
    for (product, id, exchange_id) in [
        (AssetClass::Spot, spot_id, 10),
        (AssetClass::Perpetual, futures_id, 20),
    ] {
        assert!(gateway.supports_open_order_query(product));
        assert!(gateway.supports_foreign_open_order_query(product));
        assert_eq!(
            gateway.query_all_open_orders(product).await.unwrap(),
            vec![(
                OrderId(id),
                Some(exchange_id.to_string()),
                OrderStatus::PartiallyFilled
            )]
        );
    }
    for asset in [AssetClass::Future, AssetClass::Option, AssetClass::Equity] {
        assert!(!gateway.supports_open_order_query(asset));
        assert!(!gateway.supports_foreign_open_order_query(asset));
    }
    let requests = server.received_requests().await.unwrap();
    let bulk: Vec<_> = requests
        .iter()
        .filter(|r| r.url.path().ends_with("/openOrders"))
        .collect();
    assert_eq!(bulk.len(), 2);
    for r in bulk {
        let params: std::collections::HashMap<_, _> = r.url.query_pairs().collect();
        assert!(params.contains_key("signature"));
        assert!(params.contains_key("timestamp"));
        assert!(!params.contains_key("symbol"));
    }
}

#[tokio::test]
async fn all_unmapped_rows_do_not_claim_complete_account_inventory() {
    let server = MockServer::start().await;
    mount_clock(&server).await;
    Mock::given(method("GET"))
        .and(path("/api/v3/openOrders"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([
            {"orderId":1,"clientOrderId":"manual","status":"NEW"},
            {"orderId":2,"clientOrderId":Uuid::new_v4().to_string(),"status":"PENDING_CANCEL"}
        ])))
        .expect(2)
        .mount(&server)
        .await;
    let gateway = gateway_against(&server).await;
    assert!(gateway.supports_open_order_query(AssetClass::Spot));
    assert!(
        gateway
            .query_all_open_orders(AssetClass::Spot)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        gateway
            .count_foreign_open_orders(AssetClass::Spot)
            .await
            .unwrap(),
        1
    );
}

#[tokio::test]
async fn enabled_bulk_http_and_decode_failures_are_not_empty_successes() {
    for (product, endpoint) in [
        (AssetClass::Spot, "/api/v3/openOrders"),
        (AssetClass::Perpetual, "/fapi/v1/openOrders"),
    ] {
        for response in [
            ResponseTemplate::new(401).set_body_string("unauthorized"),
            ResponseTemplate::new(200).set_body_json(serde_json::json!({"unexpected":[]})),
            ResponseTemplate::new(200)
                .set_body_json(serde_json::json!([{"orderId":1,"status":"NEW"}])),
        ] {
            let server = MockServer::start().await;
            mount_clock(&server).await;
            Mock::given(method("GET"))
                .and(path(endpoint))
                .respond_with(response)
                .expect(1)
                .mount(&server)
                .await;
            let gateway = gateway_against(&server).await;
            assert!(gateway.supports_open_order_query(product));
            assert!(gateway.query_all_open_orders(product).await.is_err());
        }
    }
}
