use super::*;
use wiremock::matchers::{method, path, query_param};
use wiremock::{Mock, MockServer, ResponseTemplate};

fn client(family: ApiFamily, server: &MockServer) -> BinanceRestClient {
    BinanceRestClient::for_context_qualification(
        family,
        "BTCUSDT",
        "fixture-key".into(),
        "fixture-secret".into(),
    )
    .unwrap()
    .with_qualification_fixture_origin(&server.uri())
}

async fn clock(server: &MockServer, family: ApiFamily) {
    let p = match family {
        ApiFamily::Spot => "/api/v3/time",
        ApiFamily::Futures => "/fapi/v1/time",
    };
    Mock::given(method("GET"))
        .and(path(p))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "serverTime": Utc::now().timestamp_millis()
        })))
        .mount(server)
        .await;
}

#[test]
fn production_constructor_pins_single_mainnet_origin_and_disables_retries() {
    for family in [ApiFamily::Spot, ApiFamily::Futures] {
        let c =
            BinanceRestClient::for_context_qualification(family, "BTCUSDT", "k".into(), "s".into())
                .unwrap();
        let (selected, other) = match family {
            ApiFamily::Spot => (ApiFamily::Spot, ApiFamily::Futures),
            ApiFamily::Futures => (ApiFamily::Futures, ApiFamily::Spot),
        };
        assert_eq!(
            c.base_url(selected),
            match family {
                ApiFamily::Spot =>
                    apexes_core::binance_network::BinanceNetwork::Mainnet
                        .endpoints()
                        .spot_rest,
                ApiFamily::Futures => "https://fapi.binance.com",
            }
        );
        assert!(c.base_url(other).is_empty());
        assert_eq!(c.retry.max_retries, 0);
    }
    for symbol in ["", "BTC/USDT", "BTCUSDT&foo=1", "btcusdt", "BTC USDT"] {
        assert!(
            BinanceRestClient::for_context_qualification(
                ApiFamily::Spot,
                symbol,
                "k".into(),
                "s".into()
            )
            .is_err()
        );
    }
}

#[tokio::test]
async fn denied_operations_never_sample_clock_sign_or_send() {
    let server = MockServer::start().await;
    for family in [ApiFamily::Spot, ApiFamily::Futures] {
        let c = client(family, &server);
        for (m, f, p, args) in [
            ("POST", ApiFamily::Spot, "/api/v3/order", "symbol=BTCUSDT"),
            ("DELETE", ApiFamily::Spot, "/api/v3/order", "symbol=BTCUSDT"),
            (
                "PUT",
                ApiFamily::Futures,
                "/fapi/v1/order",
                "symbol=BTCUSDT",
            ),
            (
                "POST",
                ApiFamily::Futures,
                "/fapi/v1/leverage",
                "symbol=BTCUSDT",
            ),
            (
                "POST",
                ApiFamily::Futures,
                "/fapi/v1/marginType",
                "symbol=BTCUSDT",
            ),
            ("POST", ApiFamily::Futures, "/fapi/v1/listenKey", ""),
            ("GET", ApiFamily::Spot, "/api/v3/openOrders", ""),
            ("GET", ApiFamily::Futures, "/fapi/v1/openOrders", ""),
            (
                "GET",
                ApiFamily::Spot,
                "/api/v3/account/commission",
                "symbol=ETHUSDT",
            ),
            ("GET", ApiFamily::Futures, "/fapi/v2/positionRisk", ""),
            ("GET", ApiFamily::Spot, "/api/v3/account", "symbol=BTCUSDT"),
            ("GET", ApiFamily::Futures, "/fapi/v2/balance", "foo=1"),
            (
                "GET",
                ApiFamily::Futures,
                "/fapi/v1/commissionRate",
                "symbol=BTCUSDT&timestamp=0",
            ),
            (
                "GET",
                ApiFamily::Spot,
                "/api/v3/account/commission?symbol=BTCUSDT",
                "",
            ),
        ] {
            assert!(c.signed_request(m, f, p, args).await.is_err(), "{m} {p}");
            assert!(
                c.signed_request_idempotent(m, f, p, args).await.is_err(),
                "{m} {p}"
            );
            assert!(c.send_once(m, f, p, args, 123).await.is_err(), "{m} {p}");
        }
        assert!(
            c.public_get("/api/v3/exchangeInfo", "symbol=BTCUSDT")
                .await
                .is_err()
        );
        let other = if family == ApiFamily::Spot {
            ApiFamily::Futures
        } else {
            ApiFamily::Spot
        };
        assert!(c.signed_timestamp(other).await.is_err());
    }
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn exact_scoped_reads_use_only_selected_family_and_unsigned_clock() {
    for (family, routes) in [
        (
            ApiFamily::Spot,
            vec![
                ("/api/v3/account", ""),
                ("/api/v3/account/commission", "symbol=BTCUSDT"),
            ],
        ),
        (
            ApiFamily::Futures,
            vec![
                ("/fapi/v2/balance", ""),
                ("/fapi/v1/commissionRate", "symbol=BTCUSDT"),
                ("/fapi/v2/positionRisk", "symbol=BTCUSDT"),
            ],
        ),
    ] {
        let server = MockServer::start().await;
        clock(&server, family).await;
        let c = client(family, &server);
        for (route, params) in &routes {
            let mut builder = Mock::given(method("GET")).and(path(*route));
            if !params.is_empty() {
                builder = builder.and(query_param("symbol", "BTCUSDT"));
            }
            builder
                .respond_with(ResponseTemplate::new(200).set_body_string("{}"))
                .mount(&server)
                .await;
            assert!(
                c.signed_request("GET", family, route, params)
                    .await
                    .unwrap()
                    .0
                    .is_success()
            );
        }
        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), routes.len() + 1);
        assert!(requests[0].url.path().ends_with("/time"));
        assert!(!requests[0].headers.contains_key("X-MBX-APIKEY"));
        assert!(requests[0].url.query().is_none());
        for req in &requests[1..] {
            assert_eq!(req.headers.get("X-MBX-APIKEY").unwrap(), "fixture-key");
            assert!(
                req.url
                    .query_pairs()
                    .any(|(k, v)| k == "signature" && v.len() == 64)
            );
            assert!(
                req.url
                    .query_pairs()
                    .any(|(k, v)| k == "recvWindow" && v == "5000")
            );
        }
    }
}

#[tokio::test]
async fn redirects_never_forward_credentials_or_clock_requests() {
    let origin = MockServer::start().await;
    let target = MockServer::start().await;
    let c = client(ApiFamily::Spot, &origin);
    clock(&origin, ApiFamily::Spot).await;
    Mock::given(path("/api/v3/account"))
        .respond_with(
            ResponseTemplate::new(302)
                .insert_header("Location", format!("{}/capture", target.uri()).as_str()),
        )
        .mount(&origin)
        .await;
    let (status, _) = c
        .signed_request("GET", ApiFamily::Spot, "/api/v3/account", "")
        .await
        .unwrap();
    assert_eq!(status.as_u16(), 302);
    assert!(target.received_requests().await.unwrap().is_empty());
    let origin = MockServer::start().await;
    let c = client(ApiFamily::Spot, &origin);
    Mock::given(path("/api/v3/time"))
        .respond_with(
            ResponseTemplate::new(307)
                .insert_header("Location", format!("{}/capture", target.uri()).as_str()),
        )
        .mount(&origin)
        .await;
    assert!(c.signed_timestamp(ApiFamily::Spot).await.is_err());
    assert!(target.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn oversized_response_and_eligibility_refusal_do_not_retry_or_switch_host() {
    let server = MockServer::start().await;
    clock(&server, ApiFamily::Futures).await;
    let c = client(ApiFamily::Futures, &server);
    Mock::given(path("/fapi/v2/balance"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(vec![b' '; 256 * 1024 + 1]))
        .mount(&server)
        .await;
    assert!(
        c.signed_request("GET", ApiFamily::Futures, "/fapi/v2/balance", "")
            .await
            .is_err()
    );
    Mock::given(path("/fapi/v2/positionRisk"))
        .respond_with(ResponseTemplate::new(451).set_body_string("restricted"))
        .mount(&server)
        .await;
    let (status, _) = c
        .signed_request(
            "GET",
            ApiFamily::Futures,
            "/fapi/v2/positionRisk",
            "symbol=BTCUSDT",
        )
        .await
        .unwrap();
    assert_eq!(status.as_u16(), 451);
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 3);
    assert!(requests.iter().all(|r| r.url.path().starts_with("/fapi/")));
}

#[tokio::test]
async fn oversized_clock_refuses_before_signed_io() {
    let server = MockServer::start().await;
    let c = client(ApiFamily::Spot, &server);
    Mock::given(path("/api/v3/time"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(vec![b' '; 4097]))
        .mount(&server)
        .await;
    let (status, _) = c
        .signed_request("GET", ApiFamily::Spot, "/api/v3/account", "")
        .await
        .unwrap();
    assert!(!status.is_success());
    let reqs = server.received_requests().await.unwrap();
    assert_eq!(reqs.len(), 1);
    assert_eq!(reqs[0].url.path(), "/api/v3/time");
}

#[test]
fn selected_account_evidence_uses_exact_network_and_account_get_only() {
    use apexes_core::binance_network::BinanceNetwork;
    for network in [BinanceNetwork::Mainnet, BinanceNetwork::Testnet] {
        let config = BinanceGatewayConfig {
            api_key: "fixture-key".into(),
            api_secret: "fixture-secret".into(),
            spot_base_url: network.endpoints().spot_rest.into(),
            futures_base_url: String::new(),
            recv_window_ms: 5000,
        };
        let runtime = BinanceRestClient::new(config);
        let selected = runtime.for_spot_account_evidence().unwrap();
        assert_eq!(selected.spot_network(), Some(network));
        assert_eq!(selected.retry.max_retries, 0);
        assert_eq!(
            selected.credential_fingerprint(),
            runtime.credential_fingerprint()
        );
        assert!(Arc::ptr_eq(&selected.blocked_until, &runtime.blocked_until));
        assert!(Arc::ptr_eq(&selected.spot_clock, &runtime.spot_clock));
        assert!(selected.qualification_request_allowed(
            "GET",
            ApiFamily::Spot,
            "/api/v3/account",
            ""
        ));
        for (verb, family, route, params) in [
            ("POST", ApiFamily::Spot, "/api/v3/order", ""),
            (
                "GET",
                ApiFamily::Spot,
                "/api/v3/account",
                "omitZeroBalances=true",
            ),
            (
                "GET",
                ApiFamily::Spot,
                "/api/v3/account/commission",
                "symbol=",
            ),
            (
                "GET",
                ApiFamily::Spot,
                "/api/v3/account/commission",
                "symbol=BTCUSDT",
            ),
            ("GET", ApiFamily::Futures, "/fapi/v2/balance", ""),
        ] {
            assert!(!selected.qualification_request_allowed(verb, family, route, params));
        }
    }
    let mut runtime = BinanceRestClient::for_context_qualification(
        ApiFamily::Spot,
        "BTCUSDT",
        "k".into(),
        "s".into(),
    )
    .unwrap();
    runtime.config.spot_base_url = "https://example.invalid".into();
    assert!(runtime.for_spot_account_evidence().is_err());
}

#[tokio::test]
async fn selected_account_evidence_never_follows_redirect_or_retries_server_error() {
    let server = MockServer::start().await;
    let sink = MockServer::start().await;
    let runtime = BinanceRestClient::for_context_qualification(
        ApiFamily::Spot,
        "BTCUSDT",
        "k".into(),
        "s".into(),
    )
    .unwrap();
    let selected = runtime
        .for_spot_account_evidence()
        .unwrap()
        .with_qualification_fixture_origin(&server.uri());
    clock(&server, ApiFamily::Spot).await;
    Mock::given(method("GET"))
        .and(path("/api/v3/account"))
        .respond_with(
            ResponseTemplate::new(302).insert_header("Location", format!("{}/capture", sink.uri())),
        )
        .expect(1)
        .mount(&server)
        .await;
    let (status, _) = selected
        .signed_request("GET", ApiFamily::Spot, "/api/v3/account", "")
        .await
        .unwrap();
    assert_eq!(status.as_u16(), 302);
    assert!(sink.received_requests().await.unwrap().is_empty());
    server.reset().await;
    clock(&server, ApiFamily::Spot).await;
    Mock::given(method("GET"))
        .and(path("/api/v3/account"))
        .respond_with(ResponseTemplate::new(500))
        .expect(1)
        .mount(&server)
        .await;
    let (status, _) = selected
        .signed_request("GET", ApiFamily::Spot, "/api/v3/account", "")
        .await
        .unwrap();
    assert_eq!(status.as_u16(), 500);
}
