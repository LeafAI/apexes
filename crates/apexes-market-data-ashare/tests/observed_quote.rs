use apexes_core::Venue;
use apexes_market_data_ashare::{
    EastmoneyConfig, EastmoneyMarketDataProvider, parse_observed_quote,
};
use rust_decimal_macros::dec;
use serde_json::{Value, json};
use wiremock::matchers::{method, path, query_param};
use wiremock::{Mock, MockServer, ResponseTemplate};

fn sse() -> Value {
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/eastmoney-sse-observed.json")).unwrap();
    fixture["response"].clone()
}

#[test]
fn recorded_sse_source_values() {
    let q = parse_observed_quote("600000", Venue::Sse, &sse().to_string()).unwrap();
    assert_eq!(q.symbol, "600000");
    assert_eq!(q.venue, Venue::Sse);
    assert_eq!(q.source_timestamp.timestamp(), 1796026317);
    assert_eq!(q.price_decimals, 2);
    assert_eq!(q.quote.latest_price, dec!(10.23));
    assert_eq!(q.quote.open, dec!(10.48));
    assert_eq!(q.quote.high, dec!(10.55));
    assert_eq!(q.quote.low, dec!(10.10));
    assert_eq!(q.quote.previous_close, dec!(10.55));
}

#[test]
fn dynamic_scale_and_invalid_response_refusals() {
    let mut v = sse();
    v["data"]["f59"] = json!(3);
    let q = parse_observed_quote("600000", Venue::Sse, &v.to_string()).unwrap();
    assert_eq!(q.quote.latest_price, dec!(1.023));
    for (key, value) in [
        ("f57", json!("000001")),
        ("f59", json!(29)),
        ("f86", json!(0)),
        ("f86", json!(i64::MAX)),
        ("f43", json!(0)),
        ("f43", json!(1056)),
        ("f46", json!(1009)),
        ("f60", json!(-1)),
        ("f43", json!("-")),
        ("f86", Value::Null),
    ] {
        let mut v = sse();
        v["data"][key] = value;
        assert!(
            parse_observed_quote("600000", Venue::Sse, &v.to_string()).is_err(),
            "{key}"
        );
    }
    for (code, venue) in [
        ("60000", Venue::Sse),
        ("6000x0", Venue::Sse),
        ("600000", Venue::Binance),
    ] {
        assert!(parse_observed_quote(code, venue, &sse().to_string()).is_err());
    }
    let mut v = sse();
    v["rc"] = json!(1);
    assert!(parse_observed_quote("600000", Venue::Sse, &v.to_string()).is_err());
    assert!(parse_observed_quote("600000", Venue::Sse, r#"{"rc":0,"data":null}"#).is_err());
}

#[tokio::test]
async fn request_scope_and_http_failure() {
    let server = MockServer::start().await;
    let mut response = sse();
    // Synthetic SZSE response; not represented as live source evidence.
    response["data"]["f57"] = json!("000001");
    Mock::given(method("GET"))
        .and(path("/api/qt/stock/get"))
        .and(query_param("secid", "0.000001"))
        .and(query_param("fields", "f43,f44,f45,f46,f57,f59,f60,f86"))
        .respond_with(ResponseTemplate::new(200).set_body_json(response))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/qt/stock/get"))
        .and(query_param("secid", "1.600000"))
        .respond_with(ResponseTemplate::new(502))
        .expect(1)
        .mount(&server)
        .await;
    let provider = EastmoneyMarketDataProvider::new(EastmoneyConfig {
        base_url: server.uri(),
    });
    let q = provider
        .fetch_observed_quote("000001", Venue::Szse)
        .await
        .unwrap();
    assert_eq!(q.venue, Venue::Szse);
    assert_eq!(q.symbol, "000001");
    assert!(
        provider
            .fetch_observed_quote("600000", Venue::Sse)
            .await
            .is_err()
    );
    assert!(
        provider
            .fetch_observed_quote("bad", Venue::Sse)
            .await
            .is_err()
    );
}

#[test]
fn recorded_szse_source_values() {
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/eastmoney-szse-observed.json")).unwrap();
    let q = parse_observed_quote("000001", Venue::Szse, &fixture["response"].to_string()).unwrap();
    assert_eq!(q.source_timestamp.timestamp(), 1796024043);
    assert_eq!(q.price_decimals, 2);
    assert_eq!(q.quote.latest_price, dec!(12.22));
    assert_eq!(q.quote.open, dec!(12.17));
    assert_eq!(q.quote.high, dec!(12.32));
    assert_eq!(q.quote.low, dec!(12.12));
    assert_eq!(q.quote.previous_close, dec!(12.23));
}

#[tokio::test]
async fn polling_throttles_success_and_http_failure() {
    use apexes_market_data_ashare::{EastmoneyQuotePoller, QuotePollOutcome};
    use std::time::Duration;
    for status in [200, 502] {
        let server = MockServer::start().await;
        let mut response = sse();
        response["data"]["f86"] = json!(chrono::Utc::now().timestamp());
        Mock::given(method("GET"))
            .and(path("/api/qt/stock/get"))
            .and(query_param("secid", "1.600000"))
            .respond_with(ResponseTemplate::new(status).set_body_json(response))
            .expect(1)
            .mount(&server)
            .await;
        let provider = EastmoneyMarketDataProvider::new(EastmoneyConfig {
            base_url: server.uri(),
        });
        let mut poller = EastmoneyQuotePoller::new(
            provider,
            "600000".into(),
            Venue::Sse,
            Duration::from_secs(5),
            60,
        )
        .unwrap();
        let first = poller.poll().await;
        if status == 200 {
            assert!(matches!(first.unwrap(), QuotePollOutcome::Updated(_)));
        } else {
            assert!(first.is_err());
        }
        assert!(matches!(
            poller.poll().await.unwrap(),
            QuotePollOutcome::NotDue(_)
        ));
    }
}

#[tokio::test]
async fn oversized_observed_response_is_refused() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/qt/stock/get"))
        .respond_with(ResponseTemplate::new(200).set_body_string("x".repeat(64 * 1024 + 1)))
        .expect(1)
        .mount(&server)
        .await;
    let provider = EastmoneyMarketDataProvider::new(EastmoneyConfig {
        base_url: server.uri(),
    });
    assert!(
        provider
            .fetch_observed_quote("600000", Venue::Sse)
            .await
            .unwrap_err()
            .contains("byte limit")
    );
}

#[tokio::test]
async fn observation_stream_retries_throttles_and_suppresses_duplicates() {
    use apexes_market_data_ashare::EastmoneyQuotePoller;
    use futures::StreamExt;
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant};

    let server = MockServer::start().await;
    let mut first = sse();
    let stamp = chrono::Utc::now().timestamp() - 10;
    first["data"]["f86"] = json!(stamp);
    let mut later = first.clone();
    later["data"]["f86"] = json!(stamp + 1);
    let times = Arc::new(Mutex::new(Vec::<Instant>::new()));
    let observed = times.clone();
    Mock::given(method("GET"))
        .and(path("/api/qt/stock/get"))
        .and(query_param("secid", "1.600000"))
        .and(query_param("fields", "f43,f44,f45,f46,f57,f59,f60,f86"))
        .respond_with(move |_: &wiremock::Request| {
            let mut times = observed.lock().unwrap();
            times.push(Instant::now());
            match times.len() {
                1 => ResponseTemplate::new(502),
                2 | 3 => ResponseTemplate::new(200).set_body_json(&first),
                4 => ResponseTemplate::new(200).set_body_json(&later),
                _ => ResponseTemplate::new(500),
            }
        })
        .expect(4)
        .mount(&server)
        .await;
    let mut stream = EastmoneyQuotePoller::new(
        EastmoneyMarketDataProvider::new(EastmoneyConfig {
            base_url: server.uri(),
        }),
        "600000".into(),
        Venue::Sse,
        Duration::from_secs(1),
        60,
    )
    .unwrap()
    .into_observation_stream(4, 1)
    .unwrap();
    assert_eq!(
        stream
            .next()
            .await
            .unwrap()
            .unwrap()
            .source_timestamp
            .timestamp(),
        stamp
    );
    assert_eq!(times.lock().unwrap().len(), 2);
    assert_eq!(
        stream
            .next()
            .await
            .unwrap()
            .unwrap()
            .source_timestamp
            .timestamp(),
        stamp + 1
    );
    assert!(stream.next().await.is_none());
    assert!(stream.next().await.is_none());
    let times = times.lock().unwrap();
    assert_eq!(times.len(), 4);
    assert!(
        times
            .windows(2)
            .all(|w| w[1].duration_since(w[0]) >= Duration::from_secs(1))
    );
}

#[tokio::test]
async fn observation_stream_terminal_failure_is_explicit() {
    use apexes_market_data_ashare::EastmoneyQuotePoller;
    use futures::StreamExt;
    use std::time::Duration;

    for (status, attempts) in [(502, 2), (429, 1), (200, 1)] {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/api/qt/stock/get"))
            .respond_with(ResponseTemplate::new(status).set_body_json(json!({"rc":0,"data":null})))
            .expect(attempts)
            .mount(&server)
            .await;
        let mut stream = EastmoneyQuotePoller::new(
            EastmoneyMarketDataProvider::new(EastmoneyConfig {
                base_url: server.uri(),
            }),
            "000001".into(),
            Venue::Szse,
            Duration::from_secs(1),
            60,
        )
        .unwrap()
        .into_observation_stream(3, 1)
        .unwrap();
        assert!(stream.next().await.unwrap().is_err());
        assert!(stream.next().await.is_none());
    }
}
