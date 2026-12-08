//! Offline tests for the Testnet-only, GET-only exchange reconciliation helper.
//! No credentials from the environment, exchange connection, order, or cancel.

#[path = "support/spot_testnet_readonly.rs"]
mod spot_testnet_readonly;

use std::collections::{BTreeMap, BTreeSet};

use apexes_gateway_binance::signing::sign_query_string;
use rust_decimal_macros::dec;
use serde_json::json;
use spot_testnet_readonly::{
    SpotTestnetBalance, SpotTestnetEvidence, SpotTestnetOpenOrder, SpotTestnetReadOnlyClient,
    assert_spot_testnet_quiescent,
};
use wiremock::matchers::{method, path, query_param};
use wiremock::{Mock, MockServer, Request, ResponseTemplate};

const KEY: &str = "dedicated-spot-testnet-key";
const SECRET: &str = "dedicated-spot-testnet-secret";
const SERVER_TIME: i64 = 1_800_000_000_000;

fn account_body(can_trade: bool) -> serde_json::Value {
    json!({
        "canTrade": can_trade,
        "balances": [
            {"asset": "BTC", "free": "0.01000000", "locked": "0.00000000"},
            {"asset": "USDT", "free": "100.00", "locked": "0.00"}
        ]
    })
}

async fn mount_observation(server: &MockServer, can_trade: bool, trades: serde_json::Value) {
    Mock::given(method("GET"))
        .and(path("/api/v3/time"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"serverTime": SERVER_TIME})))
        .expect(2) // observer clock plus BinanceRestClient's signing-clock sync
        .mount(server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/v3/account"))
        .and(query_param("omitZeroBalances", "false"))
        .respond_with(ResponseTemplate::new(200).set_body_json(account_body(can_trade)))
        .expect(1)
        .mount(server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/v3/openOrders"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([])))
        .expect(if can_trade { 1 } else { 0 })
        .mount(server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/v3/myTrades"))
        .and(query_param("symbol", "BTCUSDT"))
        .and(query_param("startTime", (SERVER_TIME - 60_000).to_string()))
        .and(query_param("endTime", SERVER_TIME.to_string()))
        .and(query_param("limit", "1000"))
        .respond_with(ResponseTemplate::new(200).set_body_json(trades))
        .expect(if can_trade { 1 } else { 0 })
        .mount(server)
        .await;
}

fn verify_signed_request(request: &Request) {
    assert_eq!(request.method.as_str(), "GET");
    assert_eq!(request.headers.get("x-mbx-apikey").unwrap(), KEY);
    let query = request.url.query().expect("signed query");
    let (unsigned, signature) = query.rsplit_once("&signature=").expect("signature suffix");
    assert_eq!(signature.len(), 64);
    assert_eq!(signature, sign_query_string(SECRET, unsigned));
    assert!(query.contains("recvWindow=5000"));
}

#[tokio::test]
async fn observer_uses_only_signed_spot_gets_and_preserves_account_identity() {
    let server = MockServer::start().await;
    mount_observation(
        &server,
        true,
        json!([
            {"id": 71, "time": SERVER_TIME - 30_000},
            {"id": 72, "time": SERVER_TIME - 10_000}
        ]),
    )
    .await;
    let observer =
        SpotTestnetReadOnlyClient::with_base_url(KEY, SECRET, ["BTCUSDT".to_owned()], server.uri())
            .unwrap();

    let evidence = observer.observe(None).await.unwrap();
    assert_eq!(evidence.server_time_ms, SERVER_TIME);
    assert_eq!(evidence.trade_window_start_ms, SERVER_TIME - 60_000);
    assert!(evidence.can_trade);
    assert_eq!(
        evidence.balances["BTC"],
        SpotTestnetBalance {
            free: dec!(0.01),
            locked: dec!(0)
        }
    );
    assert_eq!(
        evidence.balances["USDT"],
        SpotTestnetBalance {
            free: dec!(100),
            locked: dec!(0)
        }
    );
    assert!(evidence.open_orders.is_empty());
    assert_eq!(evidence.trade_ids["BTCUSDT"], BTreeSet::from([71, 72]));

    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 5);
    assert_eq!(
        requests
            .iter()
            .filter(|request| request.url.path() == "/api/v3/time")
            .count(),
        2
    );
    for request in &requests {
        assert_eq!(
            request.method.as_str(),
            "GET",
            "no write method is permitted"
        );
        assert!(!request.url.path().contains("/order"));
        if request.url.path() == "/api/v3/time" {
            assert!(!request.headers.contains_key("x-mbx-apikey"));
            assert!(
                !request
                    .url
                    .query()
                    .unwrap_or_default()
                    .contains("signature=")
            );
        } else {
            verify_signed_request(request);
        }
    }
    let account = requests
        .iter()
        .find(|request| request.url.path() == "/api/v3/account")
        .unwrap();
    assert!(
        account
            .url
            .query()
            .unwrap()
            .starts_with("omitZeroBalances=false&")
    );
    let trades = requests
        .iter()
        .find(|request| request.url.path() == "/api/v3/myTrades")
        .unwrap();
    assert!(
        trades
            .url
            .query()
            .unwrap()
            .starts_with("symbol=BTCUSDT&startTime=")
    );
}

#[tokio::test]
async fn observer_refuses_when_testnet_account_cannot_trade_or_trade_history_is_saturated() {
    let server = MockServer::start().await;
    mount_observation(&server, false, json!([])).await;
    let observer =
        SpotTestnetReadOnlyClient::with_base_url(KEY, SECRET, ["BTCUSDT".to_owned()], server.uri())
            .unwrap();
    assert!(
        observer
            .observe(None)
            .await
            .unwrap_err()
            .contains("trading enabled")
    );

    let saturated = MockServer::start().await;
    mount_observation(
        &saturated,
        true,
        serde_json::Value::Array(
            (0..1000)
                .map(|id| json!({"id": id + 1, "time": SERVER_TIME - 1}))
                .collect(),
        ),
    )
    .await;
    let observer = SpotTestnetReadOnlyClient::with_base_url(
        KEY,
        SECRET,
        ["BTCUSDT".to_owned()],
        saturated.uri(),
    )
    .unwrap();
    assert!(
        observer
            .observe(None)
            .await
            .unwrap_err()
            .contains("saturated")
    );
}

fn baseline() -> SpotTestnetEvidence {
    SpotTestnetEvidence {
        server_time_ms: 1_000,
        trade_window_start_ms: 100,
        can_trade: true,
        balances: BTreeMap::from([
            (
                "BTC".to_owned(),
                SpotTestnetBalance {
                    free: dec!(1),
                    locked: dec!(0),
                },
            ),
            (
                "USDT".to_owned(),
                SpotTestnetBalance {
                    free: dec!(100),
                    locked: dec!(0),
                },
            ),
        ]),
        open_orders: Vec::new(),
        trade_ids: BTreeMap::from([("BTCUSDT".to_owned(), BTreeSet::from([10, 11]))]),
    }
}

fn current() -> SpotTestnetEvidence {
    SpotTestnetEvidence {
        server_time_ms: 2_000,
        ..baseline()
    }
}

#[test]
fn reconciliation_accepts_stable_spot_account_and_rejects_each_drift_class() {
    let before = baseline();
    assert_spot_testnet_quiescent(&before, &current()).unwrap();

    let mut changed = current();
    changed.can_trade = false;
    assert!(
        assert_spot_testnet_quiescent(&before, &changed)
            .unwrap_err()
            .contains("permission")
    );

    let mut changed = current();
    changed.server_time_ms = 999;
    assert!(
        assert_spot_testnet_quiescent(&before, &changed)
            .unwrap_err()
            .contains("clock")
    );

    let mut changed = current();
    changed.trade_window_start_ms += 1;
    assert!(
        assert_spot_testnet_quiescent(&before, &changed)
            .unwrap_err()
            .contains("window")
    );

    let mut started_dirty = before.clone();
    started_dirty.open_orders.push(SpotTestnetOpenOrder {
        symbol: "BTCUSDT".into(),
        order_id: 12,
        client_order_id: "foreign".into(),
        status: "NEW".into(),
    });
    assert!(
        assert_spot_testnet_quiescent(&started_dirty, &current())
            .unwrap_err()
            .contains("started with")
    );

    let mut changed = current();
    changed.open_orders.push(SpotTestnetOpenOrder {
        symbol: "BTCUSDT".into(),
        order_id: 12,
        client_order_id: "drill".into(),
        status: "NEW".into(),
    });
    assert!(
        assert_spot_testnet_quiescent(&before, &changed)
            .unwrap_err()
            .contains("open orders")
    );

    let mut changed = current();
    changed.balances.get_mut("USDT").unwrap().free += dec!(0.01);
    assert!(
        assert_spot_testnet_quiescent(&before, &changed)
            .unwrap_err()
            .contains("balances changed")
    );

    let mut changed = current();
    changed.trade_ids.get_mut("BTCUSDT").unwrap().insert(12);
    assert!(
        assert_spot_testnet_quiescent(&before, &changed)
            .unwrap_err()
            .contains("new Spot Testnet")
    );

    let mut changed = current();
    changed.trade_ids.get_mut("BTCUSDT").unwrap().remove(&10);
    assert!(
        assert_spot_testnet_quiescent(&before, &changed)
            .unwrap_err()
            .contains("coverage regressed")
    );
}

#[tokio::test]
async fn observer_refuses_invalid_symbols_before_any_http_request() {
    for symbols in [
        Vec::<String>::new(),
        vec!["btc/usdt".to_owned()],
        vec!["BTCUSDT".to_owned(); 65],
    ] {
        let server = MockServer::start().await;
        assert!(
            SpotTestnetReadOnlyClient::with_base_url(KEY, SECRET, symbols, server.uri()).is_err()
        );
        assert!(server.received_requests().await.unwrap().is_empty());
    }
}

async fn mount_time_account_and_orders(
    server: &MockServer,
    account: serde_json::Value,
    orders: serde_json::Value,
) {
    Mock::given(method("GET"))
        .and(path("/api/v3/time"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"serverTime": SERVER_TIME})))
        .expect(2)
        .mount(server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/v3/account"))
        .respond_with(ResponseTemplate::new(200).set_body_json(account))
        .expect(1)
        .mount(server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/v3/openOrders"))
        .respond_with(ResponseTemplate::new(200).set_body_json(orders))
        .mount(server)
        .await;
}

#[tokio::test]
async fn observer_refuses_duplicate_negative_or_unbounded_account_evidence() {
    let duplicate_asset = json!({
        "canTrade": true,
        "balances": [
            {"asset":"BTC", "free":"1", "locked":"0"},
            {"asset":"BTC", "free":"2", "locked":"0"}
        ]
    });
    let negative_balance = json!({
        "canTrade": true,
        "balances": [{"asset":"BTC", "free":"-1", "locked":"0"}]
    });
    let unbounded_balances = json!({
        "canTrade": true,
        "balances": (0..2049)
            .map(|index| json!({"asset": format!("A{index:05}"), "free":"0", "locked":"0"}))
            .collect::<Vec<_>>()
    });
    for account in [duplicate_asset, negative_balance, unbounded_balances] {
        let server = MockServer::start().await;
        mount_time_account_and_orders(&server, account, json!([])).await;
        let observer = SpotTestnetReadOnlyClient::with_base_url(
            KEY,
            SECRET,
            ["BTCUSDT".to_owned()],
            server.uri(),
        )
        .unwrap();
        assert!(
            observer
                .observe(None)
                .await
                .unwrap_err()
                .contains("balance")
        );
    }
}

#[tokio::test]
async fn observer_refuses_unknown_or_duplicate_open_order_identity() {
    let unknown_status = json!([{
        "symbol":"BTCUSDT", "orderId":41,
        "clientOrderId":"manual-order", "status":"SUSPENDED"
    }]);
    let duplicate_identity = json!([
        {"symbol":"BTCUSDT", "orderId":41, "clientOrderId":"one", "status":"NEW"},
        {"symbol":"BTCUSDT", "orderId":41, "clientOrderId":"two", "status":"PARTIALLY_FILLED"}
    ]);
    for orders in [unknown_status, duplicate_identity] {
        let server = MockServer::start().await;
        mount_time_account_and_orders(&server, account_body(true), orders).await;
        let observer = SpotTestnetReadOnlyClient::with_base_url(
            KEY,
            SECRET,
            ["BTCUSDT".to_owned()],
            server.uri(),
        )
        .unwrap();
        assert!(
            observer
                .observe(None)
                .await
                .unwrap_err()
                .contains("open-order")
        );
    }
}

#[test]
fn reconciliation_requires_identical_account_and_trade_coverage_keys() {
    let before = baseline();
    let mut changed = current();
    changed.balances.remove("BTC");
    assert!(assert_spot_testnet_quiescent(&before, &changed).is_err());

    let mut changed = current();
    changed.trade_ids.remove("BTCUSDT");
    assert!(assert_spot_testnet_quiescent(&before, &changed).is_err());
}
