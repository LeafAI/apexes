//! Bounded loopback transport qualification. All observations are synthetic;
//! no real source, exchange identity or live polling cadence is qualified.
use apexes_core::Venue;
use apexes_market_data_ashare::{
    EastmoneyConfig, EastmoneyMarketDataProvider, EastmoneyObservedQuote, EastmoneyQuotePoller,
    QuotePollOutcome,
};
use futures::{StreamExt, stream::BoxStream};
use serde_json::{Value, json};
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    task::JoinHandle,
};
use wiremock::{
    Mock, MockBuilder, MockServer, Request, ResponseTemplate,
    matchers::{method, path, query_param},
};

const INTERVAL: Duration = Duration::from_secs(1);
const WAIT: Duration = Duration::from_secs(20);
const FIELDS: &str = "f43,f44,f45,f46,f57,f59,f60,f86";
type ObservationStream = BoxStream<'static, Result<EastmoneyObservedQuote, String>>;

fn provider(url: String) -> EastmoneyMarketDataProvider {
    EastmoneyMarketDataProvider::new(EastmoneyConfig { base_url: url })
}

fn poller(url: String, code: &str, venue: Venue) -> EastmoneyQuotePoller {
    EastmoneyQuotePoller::new(provider(url), code.into(), venue, INTERVAL, 120).unwrap()
}

fn stream(url: String, attempts: u16, retries: u8) -> ObservationStream {
    poller(url, "600000", Venue::Sse)
        .into_observation_stream(attempts, retries)
        .unwrap()
}

fn stamp() -> i64 {
    chrono::Utc::now().timestamp() - 20
}

fn quote(code: &str, stamp: i64, price: i64) -> Value {
    json!({"rc":0,"data":{"f43":price,"f44":1100,"f45":900,"f46":1000,
                            "f57":code,"f59":2,"f60":1000,"f86":stamp}})
}

fn scoped(secid: &str) -> MockBuilder {
    Mock::given(method("GET"))
        .and(path("/api/qt/stock/get"))
        .and(query_param("secid", secid))
        .and(query_param("fields", FIELDS))
}

async fn next(stream: &mut ObservationStream) -> Option<Result<EastmoneyObservedQuote, String>> {
    tokio::time::timeout(WAIT, stream.next())
        .await
        .expect("stream timed out")
}

async fn end(stream: &mut ObservationStream) {
    assert!(next(stream).await.is_none());
    assert!(next(stream).await.is_none(), "stream must stay fused");
}

#[tokio::test]
async fn redirects_are_terminal_and_never_contact_selected_location() {
    let target = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(200).set_body_json(quote("600000", stamp(), 1000)))
        .expect(0)
        .mount(&target)
        .await;
    for status in [301, 302, 303, 307, 308] {
        let source = MockServer::start().await;
        scoped("1.600000")
            .respond_with(
                ResponseTemplate::new(status).insert_header("location", target.uri().as_str()),
            )
            .expect(1)
            .mount(&source)
            .await;
        let mut observations = stream(source.uri(), 3, 2);
        let message = next(&mut observations).await.unwrap().unwrap_err();
        assert!(message.contains(&format!("HTTP {status}")), "{message}");
        end(&mut observations).await;
    }
}

#[tokio::test]
async fn only_complete_200_response_is_eligible_and_nonretryable_statuses_stop() {
    for status in [201, 202, 206, 400, 401, 403, 404, 409, 422, 429, 501, 505] {
        let server = MockServer::start().await;
        // A superficially valid payload must not turn a non-200 status
        // into a successful observed quote.
        scoped("1.600000")
            .respond_with(ResponseTemplate::new(status).set_body_json(quote(
                "600000",
                stamp(),
                1000,
            )))
            .expect(1)
            .mount(&server)
            .await;
        let mut observations = stream(server.uri(), 4, 3);
        let message = next(&mut observations).await.unwrap().unwrap_err();
        assert!(message.contains(&format!("HTTP {status}")), "{message}");
        end(&mut observations).await;
    }
}

#[tokio::test]
async fn transient_statuses_retry_at_completion_bound_interval_and_recover() {
    for status in [408, 500, 502, 503, 504] {
        let server = MockServer::start().await;
        let times = Arc::new(Mutex::new(Vec::<Instant>::new()));
        let seen = times.clone();
        let timestamp = stamp();
        scoped("1.600000")
            .respond_with(move |_: &Request| {
                let mut times = seen.lock().unwrap();
                times.push(Instant::now());
                if times.len() == 1 {
                    ResponseTemplate::new(status).set_delay(Duration::from_millis(100))
                } else {
                    ResponseTemplate::new(200).set_body_json(quote("600000", timestamp, 1000))
                }
            })
            .expect(2)
            .mount(&server)
            .await;
        let mut observations = stream(server.uri(), 2, 1);
        assert_eq!(
            next(&mut observations)
                .await
                .unwrap()
                .unwrap()
                .source_timestamp
                .timestamp(),
            timestamp
        );
        end(&mut observations).await;
        let times = times.lock().unwrap();
        assert_eq!(times.len(), 2);
        assert!(times[1].duration_since(times[0]) >= INTERVAL + Duration::from_millis(100));
    }
}

#[tokio::test]
async fn retry_budget_resets_after_updates_and_exact_duplicates() {
    let server = MockServer::start().await;
    let times = Arc::new(Mutex::new(Vec::<Instant>::new()));
    let seen = times.clone();
    let timestamp = stamp();
    scoped("1.600000")
        .respond_with(move |_: &Request| {
            let mut times = seen.lock().unwrap();
            times.push(Instant::now());
            match times.len() {
                1 | 3 | 5 => ResponseTemplate::new(503),
                2 | 4 => ResponseTemplate::new(200).set_body_json(quote("600000", timestamp, 1000)),
                6 => ResponseTemplate::new(200).set_body_json(quote("600000", timestamp + 1, 1001)),
                _ => ResponseTemplate::new(500),
            }
        })
        .expect(6)
        .mount(&server)
        .await;
    let mut observations = stream(server.uri(), 6, 1);
    assert_eq!(
        next(&mut observations)
            .await
            .unwrap()
            .unwrap()
            .source_timestamp
            .timestamp(),
        timestamp
    );
    assert_eq!(times.lock().unwrap().len(), 2);
    assert_eq!(
        next(&mut observations)
            .await
            .unwrap()
            .unwrap()
            .source_timestamp
            .timestamp(),
        timestamp + 1
    );
    end(&mut observations).await;
    assert!(
        times
            .lock()
            .unwrap()
            .windows(2)
            .all(|pair| pair[1].duration_since(pair[0]) >= INTERVAL)
    );
}

#[tokio::test]
async fn final_transient_attempt_is_an_error_not_clean_exhaustion() {
    for (attempts, retries, expected) in [(1, 8, 1), (4, 0, 1), (2, 8, 2)] {
        let server = MockServer::start().await;
        scoped("1.600000")
            .respond_with(ResponseTemplate::new(502))
            .expect(expected)
            .mount(&server)
            .await;
        let mut observations = stream(server.uri(), attempts, retries);
        assert!(
            next(&mut observations)
                .await
                .unwrap()
                .unwrap_err()
                .contains("502")
        );
        end(&mut observations).await;
    }
}

#[tokio::test]
async fn identical_final_observations_exhaust_budget_without_extra_delivery() {
    let server = MockServer::start().await;
    scoped("1.600000")
        .respond_with(ResponseTemplate::new(200).set_body_json(quote("600000", stamp(), 1000)))
        .expect(3)
        .mount(&server)
        .await;
    let mut observations = stream(server.uri(), 3, 0);
    assert!(next(&mut observations).await.unwrap().is_ok());
    end(&mut observations).await;
}

#[tokio::test]
async fn conflicts_regressions_and_age_are_fatal_without_retry() {
    for kind in ["conflict", "regression", "stale", "future", "wrong-code"] {
        let server = MockServer::start().await;
        let count = Arc::new(AtomicUsize::new(0));
        let seen = count.clone();
        let timestamp = stamp();
        scoped("1.600000")
            .respond_with(move |_: &Request| {
                let index = seen.fetch_add(1, Ordering::SeqCst);
                let value = if index == 0 {
                    quote("600000", timestamp, 1000)
                } else {
                    match kind {
                        "conflict" => quote("600000", timestamp, 1001),
                        "regression" => quote("600000", timestamp - 1, 1000),
                        "stale" => quote("600000", timestamp - 1000, 1000),
                        "future" => quote("600000", timestamp + 1000, 1000),
                        "wrong-code" => quote("000001", timestamp + 1, 1000),
                        _ => unreachable!(),
                    }
                };
                ResponseTemplate::new(200).set_body_json(value)
            })
            .expect(2)
            .mount(&server)
            .await;
        let mut observations = stream(server.uri(), 4, 3);
        assert!(next(&mut observations).await.unwrap().is_ok());
        let error = next(&mut observations).await.unwrap().unwrap_err();
        assert!(
            error.contains(match kind {
                "conflict" => "identical",
                "regression" => "regressed",
                "stale" | "future" => "allowed age",
                _ => "identity",
            }),
            "{error}"
        );
        end(&mut observations).await;
        assert_eq!(count.load(Ordering::SeqCst), 2);
    }
}

#[tokio::test]
async fn cancelled_inflight_poll_starts_a_new_cooldown() {
    let server = MockServer::start().await;
    let count = Arc::new(AtomicUsize::new(0));
    let seen = count.clone();
    let timestamp = stamp();
    scoped("1.600000")
        .respond_with(move |_: &Request| {
            let delay = if seen.fetch_add(1, Ordering::SeqCst) == 0 {
                Duration::from_secs(5)
            } else {
                Duration::ZERO
            };
            ResponseTemplate::new(200)
                .set_delay(delay)
                .set_body_json(quote("600000", timestamp, 1000))
        })
        .expect(2)
        .mount(&server)
        .await;
    let mut poller = poller(server.uri(), "600000", Venue::Sse);
    // Cancel after the old start-based deadline would already have elapsed.
    let result = tokio::time::timeout(Duration::from_millis(1500), poller.poll()).await;
    assert!(result.is_err());
    assert_eq!(count.load(Ordering::SeqCst), 1);
    let QuotePollOutcome::NotDue(delay) = poller.poll().await.unwrap() else {
        panic!("cancelled attempt must enforce cooldown")
    };
    assert!(delay > Duration::ZERO && delay <= INTERVAL);
    assert_eq!(count.load(Ordering::SeqCst), 1);
    tokio::time::sleep(delay).await;
    assert!(matches!(
        poller.poll().await.unwrap(),
        QuotePollOutcome::Updated(_)
    ));
    assert_eq!(count.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn stream_is_pull_driven_and_drop_stops_further_requests() {
    let server = MockServer::start().await;
    let count = Arc::new(AtomicUsize::new(0));
    let seen = count.clone();
    let timestamp = stamp();
    scoped("1.600000")
        .respond_with(move |_: &Request| {
            seen.fetch_add(1, Ordering::SeqCst);
            ResponseTemplate::new(200).set_body_json(quote("600000", timestamp, 1000))
        })
        .expect(1)
        .mount(&server)
        .await;
    let mut observations = stream(server.uri(), 10, 3);
    tokio::time::sleep(INTERVAL + Duration::from_millis(50)).await;
    assert_eq!(count.load(Ordering::SeqCst), 0);
    assert!(next(&mut observations).await.unwrap().is_ok());
    tokio::time::sleep(INTERVAL + Duration::from_millis(50)).await;
    assert_eq!(count.load(Ordering::SeqCst), 1);
    drop(observations);
    tokio::time::sleep(INTERVAL + Duration::from_millis(50)).await;
    assert_eq!(count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn distinct_instruments_keep_independent_source_and_attempt_state() {
    let server = MockServer::start().await;
    let timestamp = stamp();
    scoped("1.600000")
        .respond_with(ResponseTemplate::new(200).set_body_json(quote("600000", timestamp, 1000)))
        .expect(2)
        .mount(&server)
        .await;
    scoped("0.000001")
        .respond_with(ResponseTemplate::new(200).set_body_json(quote(
            "000001",
            timestamp - 1,
            1001,
        )))
        .expect(1)
        .mount(&server)
        .await;
    let mut sse = stream(server.uri(), 2, 0);
    let mut szse = poller(server.uri(), "000001", Venue::Szse)
        .into_observation_stream(1, 0)
        .unwrap();
    let (a, b) = tokio::join!(next(&mut sse), next(&mut szse));
    let a = a.unwrap().unwrap();
    let b = b.unwrap().unwrap();
    assert_eq!((a.symbol.as_str(), a.venue), ("600000", Venue::Sse));
    assert_eq!((b.symbol.as_str(), b.venue), ("000001", Venue::Szse));
    assert_eq!(a.source_timestamp.timestamp(), timestamp);
    assert_eq!(b.source_timestamp.timestamp(), timestamp - 1);
    end(&mut szse).await;
    end(&mut sse).await;
}

// A real raw HTTP/1.1 loopback fixture supplies malformed and chunked
// responses that the HTTP mocking library normally normalizes.
struct RawServer {
    url: String,
    task: JoinHandle<()>,
    requests: Arc<Mutex<Vec<Instant>>>,
}

impl RawServer {
    async fn start(responses: Vec<Vec<u8>>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let requests = Arc::new(Mutex::new(Vec::new()));
        let seen = requests.clone();
        let task = tokio::spawn(async move {
            for response in responses {
                let (mut socket, _) = tokio::time::timeout(WAIT, listener.accept())
                    .await
                    .unwrap()
                    .unwrap();
                read_headers(&mut socket).await;
                seen.lock().unwrap().push(Instant::now());
                // The client may reject a declared oversized response
                // before consuming all its body bytes.
                let _ = socket.write_all(&response).await;
                let _ = socket.shutdown().await;
            }
        });
        Self {
            url,
            task,
            requests,
        }
    }

    async fn finish(self, count: usize) {
        tokio::time::timeout(WAIT, self.task)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(self.requests.lock().unwrap().len(), count);
    }
}

async fn read_headers(socket: &mut TcpStream) {
    let mut headers = Vec::new();
    let mut chunk = [0; 512];
    tokio::time::timeout(WAIT, async {
        while !headers.ends_with(b"\r\n\r\n") {
            let read = socket.read(&mut chunk).await.unwrap();
            assert!(read > 0);
            headers.extend_from_slice(&chunk[..read]);
            assert!(headers.len() <= 8192);
        }
    })
    .await
    .unwrap();
    let text = String::from_utf8(headers).unwrap();
    assert!(text.starts_with("GET /api/qt/stock/get?"));
    assert!(text.contains("secid=1.600000"));
}

fn content_length(body: &[u8], length: usize) -> Vec<u8> {
    let mut wire =
        format!("HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: {length}\r\n\r\n")
            .into_bytes();
    wire.extend_from_slice(body);
    wire
}

fn chunked(chunks: &[&[u8]]) -> Vec<u8> {
    let mut wire =
        b"HTTP/1.1 200 OK\r\nConnection: close\r\nTransfer-Encoding: chunked\r\n\r\n".to_vec();
    for chunk in chunks {
        wire.extend_from_slice(format!("{:x}\r\n", chunk.len()).as_bytes());
        wire.extend_from_slice(chunk);
        wire.extend_from_slice(b"\r\n");
    }
    wire.extend_from_slice(b"0\r\n\r\n");
    wire
}

#[tokio::test]
async fn truncated_body_retries_without_accepting_partial_json() {
    let timestamp = stamp();
    let body = quote("600000", timestamp, 1000).to_string().into_bytes();
    let server = RawServer::start(vec![
        content_length(&body[..body.len() / 2], body.len()),
        content_length(&body, body.len()),
    ])
    .await;
    let mut observations = stream(server.url.clone(), 2, 1);
    let accepted = next(&mut observations).await.unwrap().unwrap();
    assert_eq!(accepted.source_timestamp.timestamp(), timestamp);
    end(&mut observations).await;
    {
        let times = server.requests.lock().unwrap();
        assert_eq!(times.len(), 2);
        assert!(times[1].duration_since(times[0]) >= INTERVAL);
    }
    server.finish(2).await;
}

#[tokio::test]
async fn exact_body_cap_and_split_utf8_safe_json_are_accepted() {
    let timestamp = stamp();
    let mut body = quote("600000", timestamp, 1000).to_string().into_bytes();
    body.resize(64 * 1024, b' ');
    let server = RawServer::start(vec![chunked(&[
        &body[..5],
        &body[5..32768],
        &body[32768..],
    ])])
    .await;
    let observed = provider(server.url.clone())
        .fetch_observed_quote("600000", Venue::Sse)
        .await
        .unwrap();
    assert_eq!(observed.source_timestamp.timestamp(), timestamp);
    server.finish(1).await;
}

#[tokio::test]
async fn declared_and_chunked_oversized_bodies_are_terminal() {
    let body = quote("600000", stamp(), 1000).to_string().into_bytes();
    let padding = vec![b' '; 64 * 1024];
    for response in [
        content_length(&body, 64 * 1024 + 1),
        chunked(&[&body, &padding]),
    ] {
        let server = RawServer::start(vec![response]).await;
        let mut observations = stream(server.url.clone(), 3, 2);
        assert!(
            next(&mut observations)
                .await
                .unwrap()
                .unwrap_err()
                .contains("byte limit")
        );
        end(&mut observations).await;
        server.finish(1).await;
    }
}

#[tokio::test]
async fn invalid_utf8_and_complete_invalid_json_are_terminal() {
    for body in [vec![0xff], b"{\"rc\":0,\"data\":".to_vec()] {
        let server = RawServer::start(vec![content_length(&body, body.len())]).await;
        let mut observations = stream(server.url.clone(), 3, 2);
        assert!(next(&mut observations).await.unwrap().is_err());
        end(&mut observations).await;
        server.finish(1).await;
    }
}
