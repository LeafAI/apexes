use super::*;
use rust_decimal_macros::dec;
use tokio::net::TcpListener;
use tokio_tungstenite::accept_async;

const KEY: &str = "fixture-key";
const SECRET: &str = "fixture-secret";
const TRADE: &str = r#"[{"T":"t","S":"AAPL","i":42,"x":"V","p":172.60000000000000000001,"s":100,"t":"2026-12-04T14:30:16.845580544Z","z":"C","c":["@","T"]}]"#;
const ACK: &str = r#"[{"T":"subscription","trades":["AAPL"],"quotes":[],"bars":[],"updatedBars":[],"dailyBars":[],"statuses":[],"lulds":[],"corrections":["AAPL"],"cancelErrors":["AAPL"]}]"#;

fn instrument(symbol: &str, venue: Venue) -> Instrument {
    Instrument::new(
        symbol,
        MarketType::UsEquity,
        venue,
        AssetClass::Equity,
        None,
        Some("USD".into()),
        dec!(0.01),
        Decimal::ONE,
        Decimal::ONE,
    )
    .unwrap()
}

fn selected() -> Scope {
    scope(&[instrument("AAPL", Venue::Nasdaq)]).unwrap()
}

fn trade(raw: &str) -> Result<TradeEvent, FeedFailure> {
    let mut items = decode(raw)?;
    normalize(items.pop().ok_or(FeedFailure::Protocol)?, &selected())
}

#[test]
fn preserves_exact_decimal_source_time_and_identity() {
    let value = trade(TRADE).unwrap();
    assert_eq!(value.price, dec!(172.60000000000000000001));
    assert_eq!(value.quantity, dec!(100));
    assert_eq!(value.symbol, "AAPL");
    assert_eq!(value.venue, Venue::Nasdaq);
    assert_eq!(value.trade_id.as_deref(), Some("V:42"));
    assert_eq!(value.timestamp.timestamp_subsec_nanos(), 845580544);
    assert!(value.side.is_none());
    let raw = TRADE.replace("AAPL", "IBM").replace("\"C\"", "\"A\"");
    let mut items = decode(&raw).unwrap();
    let scope = scope(&[instrument("IBM", Venue::Nyse)]).unwrap();
    assert_eq!(
        normalize(items.pop().unwrap(), &scope).unwrap().venue,
        Venue::Nyse
    );
}

#[test]
fn rejects_wrong_tape_exchange_scope_and_invalid_price() {
    for (from, to) in [
        ("\"V\"", "\"Q\""),
        ("\"C\"", "\"B\""),
        ("AAPL", "MSFT"),
        ("172.60000000000000000001", "0"),
        ("172.60000000000000000001", "-1"),
        ("172.60000000000000000001", "\"172.6\""),
        ("172.60000000000000000001", "1e2"),
        (
            "172.60000000000000000001",
            "1.00000000000000000000000000001",
        ),
        ("172.60000000000000000001", "{}"),
        ("\"s\":100", "\"s\":0"),
        ("\"s\":100", "\"s\":1.5"),
        ("2026-12-04T14:30:16.845580544Z", "bad"),
        ("2026-12-04T14:30:16.845580544Z", "1969-01-01T00:00:00Z"),
    ] {
        assert!(trade(&TRADE.replace(from, to)).is_err(), "{from} => {to}");
    }
    assert!(trade(&TRADE.replace("\"p\":", "\"p\":1,\"p\":")).is_err());
    assert!(trade(&TRADE.replace("\"T\":", "\"T\":\"t\",\"T\":")).is_err());
}

#[test]
fn scope_limits_and_configuration() {
    let good = instrument("AAPL", Venue::Nasdaq);
    assert!(scope(&[]).is_err());
    assert!(scope(&[good.clone(), good.clone()]).is_err());
    for symbol in ["", "*", "aapl", "AAPL,IBM", "BRK.B", "1A", "ABCDEFGHIJKLM"] {
        assert!(scope(&[instrument(symbol, Venue::Nasdaq)]).is_err());
    }
    let mut wrong = good.clone();
    wrong.quote_currency = Some("EUR".into());
    assert!(scope(&[wrong]).is_err());
    let mut wrong = good.clone();
    wrong.multiplier = dec!(2);
    assert!(scope(&[wrong]).is_err());
    let mut wrong = good;
    wrong.asset_class = AssetClass::Spot;
    assert!(scope(&[wrong]).is_err());
    let many = (0..31)
        .map(|i| instrument(&format!("A{i}"), Venue::Nasdaq))
        .collect::<Vec<_>>();
    assert!(scope(&many).is_err());
    assert_eq!(scope(&many[..30]).unwrap().len(), 30);
    for invalid in ["", "a b", "a\n", "é"] {
        assert!(matches!(
            AlpacaIexProvider::new(invalid, SECRET),
            Err(FeedFailure::Credential)
        ));
        assert!(matches!(
            AlpacaIexProvider::new(KEY, invalid),
            Err(FeedFailure::Credential)
        ));
    }
    assert!(AlpacaIexProvider::new(&"a".repeat(257), SECRET).is_err());
}

#[test]
fn exact_ack_and_handshake_contract() {
    assert!(subscription(ACK, &selected()).is_ok());
    for raw in [
        ACK.replace("\"trades\":[\"AAPL\"]", "\"trades\":[]"),
        ACK.replace("\"corrections\":[\"AAPL\"]", "\"corrections\":[]"),
        ACK.replace(
            "\"cancelErrors\":[\"AAPL\"]",
            "\"cancelErrors\":[\"AAPL\",\"AAPL\"]",
        ),
        ACK.replace("\"quotes\":[]", "\"quotes\":[\"AAPL\"]"),
        ACK.replace("\"bars\":[]", "\"bars\":[\"*\"]"),
    ] {
        assert_eq!(subscription(&raw, &selected()), Err(FeedFailure::Protocol));
    }
    assert!(success(r#"[{"T":"success","msg":"connected"}]"#, "connected").is_ok());
    assert!(success(r#"[{"T":"success","msg":"connected"}]"#, "authenticated").is_err());
    assert!(success(TRADE, "connected").is_err());
    assert!(decode("[]").is_err());
    assert!(decode("{}").is_err());
    assert!(decode(&" ".repeat(MAX_MESSAGE + 1)).is_err());
    let too_many = format!("[{}]", vec![r#"{"T":"c"}"#; MAX_BATCH + 1].join(","));
    assert!(decode(&too_many).is_err());
}

#[test]
fn error_classification_is_closed_and_redacted() {
    for (code, expected) in [
        (402, FeedFailure::Authentication),
        (405, FeedFailure::Limit),
        (406, FeedFailure::Limit),
        (407, FeedFailure::SlowClient),
        (409, FeedFailure::Entitlement),
        (429, FeedFailure::Limit),
        (500, FeedFailure::Transport),
        (999, FeedFailure::Protocol),
    ] {
        let raw = format!(r#"[{{"T":"error","code":{code},"msg":"{SECRET}"}}]"#);
        assert_eq!(success(&raw, "connected"), Err(expected));
        assert!(!expected.core().to_string().contains(SECRET));
        assert_eq!(expected.retryable_startup(), code == 500);
    }
    assert_eq!(
        trade(r#"[{"T":"c","S":"AAPL"}]"#),
        Err(FeedFailure::Correction)
    );
    assert_eq!(
        trade(r#"[{"T":"x","S":"AAPL"}]"#),
        Err(FeedFailure::Correction)
    );
}

type ServerSocket = WebSocketStream<TcpStream>;

async fn text(socket: &mut ServerSocket, value: &str) {
    socket.send(Message::Text(value.into())).await.unwrap();
}

async fn receive(socket: &mut ServerSocket) -> serde_json::Value {
    let message = socket.next().await.unwrap().unwrap();
    let Message::Text(raw) = message else {
        panic!("expected text");
    };
    serde_json::from_str(&raw).unwrap()
}

async fn accept(listener: &TcpListener) -> ServerSocket {
    let (tcp, _) = listener.accept().await.unwrap();
    accept_async(tcp).await.unwrap()
}

async fn handshake(socket: &mut ServerSocket) {
    text(socket, r#"[{"T":"success","msg":"connected"}]"#).await;
    assert_eq!(
        receive(socket).await,
        json!({"action":"auth","key":KEY,"secret":SECRET})
    );
    text(socket, r#"[{"T":"success","msg":"authenticated"}]"#).await;
    assert_eq!(
        receive(socket).await,
        json!({"action":"subscribe","trades":["AAPL"]})
    );
    text(socket, ACK).await;
}

async fn listener() -> (TcpListener, String) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    (listener, url)
}

#[tokio::test]
async fn real_loopback_subscription_batch_and_explicit_reconnect() {
    let (listener, url) = listener().await;
    let server = tokio::spawn(async move {
        for epoch in 0..2 {
            let mut socket = accept(&listener).await;
            handshake(&mut socket).await;
            if epoch == 0 {
                socket
                    .send(Message::Ping(vec![1, 2, 3].into()))
                    .await
                    .unwrap();
                let batch = format!(
                    "[{},{}]",
                    TRADE.trim_matches(['[', ']']),
                    TRADE
                        .trim_matches(['[', ']'])
                        .replace("\"i\":42", "\"i\":43")
                );
                text(&mut socket, &batch).await;
            } else {
                text(&mut socket, TRADE).await;
            }
            socket.send(Message::Close(None)).await.unwrap();
            // Observe the peer closing or dropping; never require it to
            // continue polling after the terminal observation.
            while let Some(Ok(msg)) = socket.next().await {
                if matches!(msg, Message::Close(_)) {
                    break;
                }
            }
        }
    });
    let provider = AlpacaIexProvider::new(KEY, SECRET).unwrap();
    let instruments = [instrument("AAPL", Venue::Nasdaq)];
    let mut stream = provider.subscribe_at(&instruments, &url).await.unwrap();
    assert!(matches!(
        provider.clone().subscribe_at(&instruments, &url).await,
        Err(FeedFailure::Busy)
    ));
    for id in ["V:42", "V:43"] {
        let value = timeout(Duration::from_secs(3), stream.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(value.trade_id.as_deref(), Some(id));
    }
    assert_eq!(stream.next().await.unwrap(), Err(FeedFailure::Disconnected));
    assert!(stream.next().await.is_none());
    let mut stream = provider.subscribe_at(&instruments, &url).await.unwrap();
    assert_eq!(
        stream.next().await.unwrap().unwrap().trade_id.as_deref(),
        Some("V:42")
    );
    assert_eq!(stream.next().await.unwrap(), Err(FeedFailure::Disconnected));
    assert!(stream.next().await.is_none());
    timeout(Duration::from_secs(3), server)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn mixed_batch_correction_refuses_before_any_trade_is_emitted() {
    let (listener, url) = listener().await;
    let server = tokio::spawn(async move {
        let mut socket = accept(&listener).await;
        handshake(&mut socket).await;
        let batch = format!(
            r#"[{},{{"T":"c","S":"AAPL"}}]"#,
            TRADE.trim_matches(['[', ']'])
        );
        text(&mut socket, &batch).await;
    });
    let provider = AlpacaIexProvider::new(KEY, SECRET).unwrap();
    let mut stream = provider
        .subscribe_at(&[instrument("AAPL", Venue::Nasdaq)], &url)
        .await
        .unwrap();
    assert_eq!(stream.next().await.unwrap(), Err(FeedFailure::Correction));
    assert!(stream.next().await.is_none());
    server.await.unwrap();
}

#[tokio::test]
async fn rate_limit_and_authentication_refusal_do_not_retry() {
    for (code, expected) in [
        (402, FeedFailure::Authentication),
        (406, FeedFailure::Limit),
        (409, FeedFailure::Entitlement),
    ] {
        let (listener, url) = listener().await;
        let server = tokio::spawn(async move {
            let mut socket = accept(&listener).await;
            text(&mut socket, r#"[{"T":"success","msg":"connected"}]"#).await;
            assert_eq!(receive(&mut socket).await["action"], "auth");
            text(
                &mut socket,
                &format!(r#"[{{"T":"error","code":{code},"msg":"{SECRET}"}}]"#),
            )
            .await;
        });
        let provider = AlpacaIexProvider::new(KEY, SECRET).unwrap();
        let result = timeout(
            Duration::from_secs(1),
            provider.subscribe_at(&[instrument("AAPL", Venue::Nasdaq)], &url),
        )
        .await
        .unwrap();
        assert!(matches!(result, Err(error) if error == expected));
        server.await.unwrap();
    }
}

#[tokio::test]
async fn transient_startup_failure_reconnects_with_bounded_delay() {
    let (listener, url) = listener().await;
    let server = tokio::spawn(async move {
        let mut first = accept(&listener).await;
        text(&mut first, r#"[{"T":"error","code":500,"msg":"fixture"}]"#).await;
        drop(first);
        let mut second = accept(&listener).await;
        handshake(&mut second).await;
        text(&mut second, TRADE).await;
    });
    let provider = AlpacaIexProvider::new(KEY, SECRET).unwrap();
    let started = tokio::time::Instant::now();
    let mut stream = timeout(
        Duration::from_secs(8),
        provider.subscribe_at(&[instrument("AAPL", Venue::Nasdaq)], &url),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(started.elapsed() >= Duration::from_secs(2));
    assert_eq!(
        stream.next().await.unwrap().unwrap().price,
        dec!(172.60000000000000000001)
    );
    server.await.unwrap();
}

fn assert_trace(
    trace: &StartupTrace,
    expected: &[(StartupPhase, Option<FeedFailure>, Option<u64>)],
    failure: Option<FeedFailure>,
) {
    assert_eq!(trace.terminal_failure(), failure);
    assert_eq!(trace.admitted(), failure.is_none());
    assert_eq!(trace.attempts().len(), expected.len());
    let mut prior_end = 0;
    for (index, (attempt, &(phase, error, delay))) in
        trace.attempts().iter().zip(expected).enumerate()
    {
        assert_eq!(attempt.ordinal(), index + 1);
        assert_eq!(attempt.phase(), phase);
        assert_eq!(attempt.failure(), error);
        assert_eq!(attempt.retry_delay_seconds(), delay);
        assert!(attempt.started_elapsed_ns() >= prior_end);
        assert!(attempt.ended_elapsed_ns() >= attempt.started_elapsed_ns());
        assert!(attempt.ended_elapsed_ns() <= trace.elapsed_ns());
        if let Some(delay) = delay {
            let next = &trace.attempts()[index + 1];
            assert!(
                next.started_elapsed_ns() - attempt.ended_elapsed_ns()
                    >= Duration::from_secs(delay).as_nanos() as u64
            );
        }
        prior_end = attempt.ended_elapsed_ns();
    }
    let raw = serde_json::to_string(trace).unwrap();
    assert!(raw.len() < 4096);
    for private in [KEY, SECRET, "AAPL", "127.0.0.1", "private-marker"] {
        assert!(!raw.contains(private), "trace retained private detail");
    }
    let value: serde_json::Value = serde_json::from_str(&raw).unwrap();
    assert_eq!(value["schema_version"], 1);
    assert_eq!(value["kind"], "alpaca_iex_startup_trace");
    assert_eq!(value["handshake_timeout_seconds"], 8);
    assert_eq!(value["configured_retry_delays_seconds"], json!([2, 4]));
    assert_eq!(value["admitted"], failure.is_none());
    for key in [
        "source_completeness_verified",
        "continuity_verified",
        "independent_execution_verified",
        "deployment_authorized",
    ] {
        assert_eq!(value[key], false);
    }
}

#[tokio::test]
async fn startup_trace_preserves_scope_and_busy_refusals_without_connection_attempts() {
    let provider = AlpacaIexProvider::new(KEY, SECRET).unwrap();
    // Public method must refuse invalid scope before any network activity.
    let (result, trace) = provider.subscribe_trades_with_startup_trace(&[]).await;
    assert!(matches!(result, Err(FeedFailure::Scope)));
    assert_trace(&trace, &[], Some(FeedFailure::Scope));

    let (listener, url) = listener().await;
    let server = tokio::spawn(async move {
        let mut socket = accept(&listener).await;
        handshake(&mut socket).await;
        text(&mut socket, TRADE).await;
        socket.send(Message::Close(None)).await.unwrap();
    });
    let instruments = [instrument("AAPL", Venue::Nasdaq)];
    let (result, trace) = provider.subscribe_at_with_trace(&instruments, &url).await;
    assert_trace(&trace, &[(StartupPhase::Subscription, None, None)], None);
    let mut stream = result.unwrap();
    let (busy, busy_trace) = provider
        .clone()
        .subscribe_trades_with_startup_trace(&instruments)
        .await;
    assert!(matches!(busy, Err(FeedFailure::Busy)));
    assert_trace(&busy_trace, &[], Some(FeedFailure::Busy));
    assert_eq!(
        stream.next().await.unwrap().unwrap().trade_id.as_deref(),
        Some("V:42")
    );
    assert_eq!(stream.next().await.unwrap(), Err(FeedFailure::Disconnected));
    assert!(stream.next().await.is_none());
    server.await.unwrap();
    // Terminal stream errors cannot retroactively change admission history.
    assert_trace(&trace, &[(StartupPhase::Subscription, None, None)], None);
}

#[tokio::test]
async fn startup_trace_records_http_rate_refusal_before_greeting() {
    use tokio_tungstenite::{
        accept_hdr_async,
        tungstenite::handshake::server::{ErrorResponse, Request, Response},
    };
    let (listener, url) = listener().await;
    let server = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        // The upstream Callback contract requires an unboxed ErrorResponse.
        #[allow(clippy::result_large_err)]
        let reject = |_: &Request, _: Response| -> Result<Response, ErrorResponse> {
            Err(tokio_tungstenite::tungstenite::http::Response::builder()
                .status(429)
                .body(Some("private-marker".into()))
                .unwrap())
        };
        assert!(accept_hdr_async(socket, reject).await.is_err());
    });
    let provider = AlpacaIexProvider::new(KEY, SECRET).unwrap();
    let (result, trace) = timeout(
        Duration::from_secs(1),
        provider.subscribe_at_with_trace(&[instrument("AAPL", Venue::Nasdaq)], &url),
    )
    .await
    .unwrap();
    assert!(matches!(result, Err(FeedFailure::Limit)));
    assert_trace(
        &trace,
        &[(StartupPhase::Connect, Some(FeedFailure::Limit), None)],
        Some(FeedFailure::Limit),
    );
    server.await.unwrap();
}

#[tokio::test]
async fn startup_trace_records_greeting_authentication_and_subscription_failures() {
    for (phase, code, failure) in [
        (StartupPhase::Greeting, 406, FeedFailure::Limit),
        (
            StartupPhase::Authentication,
            402,
            FeedFailure::Authentication,
        ),
        (StartupPhase::Authentication, 407, FeedFailure::SlowClient),
        (StartupPhase::Subscription, 409, FeedFailure::Entitlement),
        (StartupPhase::Subscription, 999, FeedFailure::Protocol),
    ] {
        let (listener, url) = listener().await;
        let server = tokio::spawn(async move {
            let mut socket = accept(&listener).await;
            if phase != StartupPhase::Greeting {
                text(&mut socket, r#"[{"T":"success","msg":"connected"}]"#).await;
                assert_eq!(receive(&mut socket).await["action"], "auth");
            }
            if phase == StartupPhase::Subscription {
                text(&mut socket, r#"[{"T":"success","msg":"authenticated"}]"#).await;
                assert_eq!(receive(&mut socket).await["action"], "subscribe");
            }
            text(
                &mut socket,
                &format!(r#"[{{"T":"error","code":{code},"msg":"private-marker"}}]"#),
            )
            .await;
        });
        let provider = AlpacaIexProvider::new(KEY, SECRET).unwrap();
        let (result, trace) = timeout(
            Duration::from_secs(1),
            provider.subscribe_at_with_trace(&[instrument("AAPL", Venue::Nasdaq)], &url),
        )
        .await
        .unwrap();
        assert!(matches!(result, Err(error) if error == failure));
        assert_trace(&trace, &[(phase, Some(failure), None)], Some(failure));
        server.await.unwrap();
    }
}

#[tokio::test]
async fn startup_trace_records_two_transient_retries_then_admission() {
    let (listener, url) = listener().await;
    let server = tokio::spawn(async move {
        let mut first = accept(&listener).await;
        text(
            &mut first,
            r#"[{"T":"error","code":500,"msg":"private-marker"}]"#,
        )
        .await;
        drop(first);

        let mut second = accept(&listener).await;
        text(&mut second, r#"[{"T":"success","msg":"connected"}]"#).await;
        assert_eq!(receive(&mut second).await["action"], "auth");
        text(
            &mut second,
            r#"[{"T":"error","code":500,"msg":"private-marker"}]"#,
        )
        .await;
        drop(second);

        let mut third = accept(&listener).await;
        handshake(&mut third).await;
        text(&mut third, TRADE).await;
    });
    let provider = AlpacaIexProvider::new(KEY, SECRET).unwrap();
    let (result, trace) = timeout(
        Duration::from_secs(15),
        provider.subscribe_at_with_trace(&[instrument("AAPL", Venue::Nasdaq)], &url),
    )
    .await
    .unwrap();
    assert_trace(
        &trace,
        &[
            (
                StartupPhase::Greeting,
                Some(FeedFailure::Transport),
                Some(2),
            ),
            (
                StartupPhase::Authentication,
                Some(FeedFailure::Transport),
                Some(4),
            ),
            (StartupPhase::Subscription, None, None),
        ],
        None,
    );
    let mut stream = result.unwrap();
    assert_eq!(
        stream.next().await.unwrap().unwrap().price,
        dec!(172.60000000000000000001)
    );
    server.await.unwrap();
}

#[tokio::test]
async fn startup_trace_exhausts_budget_without_fourth_connection() {
    let (listener, url) = listener().await;
    let server = tokio::spawn(async move {
        for _ in 0..3 {
            let mut socket = accept(&listener).await;
            text(
                &mut socket,
                r#"[{"T":"error","code":500,"msg":"private-marker"}]"#,
            )
            .await;
        }
        assert!(
            timeout(Duration::from_millis(100), listener.accept())
                .await
                .is_err()
        );
    });
    let provider = AlpacaIexProvider::new(KEY, SECRET).unwrap();
    let (result, trace) = timeout(
        Duration::from_secs(15),
        provider.subscribe_at_with_trace(&[instrument("AAPL", Venue::Nasdaq)], &url),
    )
    .await
    .unwrap();
    assert!(matches!(result, Err(FeedFailure::Transport)));
    assert_trace(
        &trace,
        &[
            (
                StartupPhase::Greeting,
                Some(FeedFailure::Transport),
                Some(2),
            ),
            (
                StartupPhase::Greeting,
                Some(FeedFailure::Transport),
                Some(4),
            ),
            (StartupPhase::Greeting, Some(FeedFailure::Transport), None),
        ],
        Some(FeedFailure::Transport),
    );
    server.await.unwrap();
}

#[tokio::test]
async fn startup_trace_refusal_after_retry_is_terminal_even_with_budget_remaining() {
    let (listener, url) = listener().await;
    let server = tokio::spawn(async move {
        let mut first = accept(&listener).await;
        text(&mut first, r#"[{"T":"error","code":500,"msg":"fixture"}]"#).await;
        drop(first);
        let mut second = accept(&listener).await;
        text(&mut second, r#"[{"T":"error","code":406,"msg":"fixture"}]"#).await;
        drop(second);
        assert!(
            timeout(Duration::from_millis(100), listener.accept())
                .await
                .is_err()
        );
    });
    let provider = AlpacaIexProvider::new(KEY, SECRET).unwrap();
    let (result, trace) = timeout(
        Duration::from_secs(5),
        provider.subscribe_at_with_trace(&[instrument("AAPL", Venue::Nasdaq)], &url),
    )
    .await
    .unwrap();
    assert!(matches!(result, Err(FeedFailure::Limit)));
    assert_trace(
        &trace,
        &[
            (
                StartupPhase::Greeting,
                Some(FeedFailure::Transport),
                Some(2),
            ),
            (StartupPhase::Greeting, Some(FeedFailure::Limit), None),
        ],
        Some(FeedFailure::Limit),
    );
    server.await.unwrap();
}

#[tokio::test]
async fn startup_trace_timeout_reports_last_entered_phase() {
    let (listener, url) = listener().await;
    let server = tokio::spawn(async move {
        let mut first = accept(&listener).await;
        text(&mut first, r#"[{"T":"success","msg":"connected"}]"#).await;
        assert_eq!(receive(&mut first).await["action"], "auth");
        // Retain the first peer without acknowledging authentication until
        // the client times out and closes it.
        assert!(timeout(Duration::from_secs(10), first.next()).await.is_ok());
        let mut second = accept(&listener).await;
        handshake(&mut second).await;
        text(&mut second, TRADE).await;
    });
    let provider = AlpacaIexProvider::new(KEY, SECRET).unwrap();
    let (result, trace) = timeout(
        Duration::from_secs(20),
        provider.subscribe_at_with_trace(&[instrument("AAPL", Venue::Nasdaq)], &url),
    )
    .await
    .unwrap();
    assert_trace(
        &trace,
        &[
            (
                StartupPhase::Authentication,
                Some(FeedFailure::Timeout),
                Some(2),
            ),
            (StartupPhase::Subscription, None, None),
        ],
        None,
    );
    let first = &trace.attempts()[0];
    assert!(first.ended_elapsed_ns() - first.started_elapsed_ns() >= 8_000_000_000);
    let mut stream = result.unwrap();
    assert!(stream.next().await.unwrap().is_ok());
    server.await.unwrap();
}

mod batches {
    use super::*;

    async fn subscribe(
        provider: &AlpacaIexProvider,
        url: &str,
    ) -> (TradeBatchStream, StartupTrace) {
        let (result, trace) = provider
            .subscribe_batches_at_with_trace(&[instrument("AAPL", Venue::Nasdaq)], url)
            .await;
        assert_trace(&trace, &[(StartupPhase::Subscription, None, None)], None);
        (result.unwrap(), trace)
    }

    fn message(rows: &[&str]) -> String {
        format!(
            "[{}]",
            rows.iter()
                .map(|s| s.trim_matches(['[', ']']))
                .collect::<Vec<_>>()
                .join(",")
        )
    }

    #[tokio::test]
    async fn complete_messages_keep_ordinals_order_and_duplicate_ids() {
        let (listener, url) = listener().await;
        let server = tokio::spawn(async move {
            let mut socket = accept(&listener).await;
            handshake(&mut socket).await;
            let second = TRADE.replace("\"i\":42", "\"i\":41");
            text(&mut socket, &message(&[TRADE, &second, TRADE])).await;
            socket.send(Message::Ping(vec![7].into())).await.unwrap();
            text(&mut socket, &second).await;
            socket.send(Message::Close(None)).await.unwrap();
        });
        let provider = AlpacaIexProvider::new(KEY, SECRET).unwrap();
        let (mut stream, _) = subscribe(&provider, &url).await;
        let first = stream.next().await.unwrap().unwrap();
        assert_eq!(first.ordinal(), 1);
        assert_eq!(
            first
                .trades()
                .iter()
                .map(|t| t.trade_id.as_deref().unwrap())
                .collect::<Vec<_>>(),
            ["V:42", "V:41", "V:42"]
        );
        assert_eq!(first.trades()[0].price, dec!(172.60000000000000000001));
        let second = stream.next().await.unwrap().unwrap();
        assert_eq!(second.ordinal(), 2);
        assert_eq!(second.into_trades()[0].trade_id.as_deref(), Some("V:41"));
        assert_eq!(stream.next().await.unwrap(), Err(FeedFailure::Disconnected));
        assert!(stream.next().await.is_none());
        assert!(stream.next().await.is_none());
        server.await.unwrap();
    }

    #[tokio::test]
    async fn batch_stream_preserves_interleaved_listing_scopes() {
        let (listener, url) = listener().await;
        let server = tokio::spawn(async move {
            let mut socket = accept(&listener).await;
            text(&mut socket, r#"[{"T":"success","msg":"connected"}]"#).await;
            assert_eq!(receive(&mut socket).await["action"], "auth");
            text(&mut socket, r#"[{"T":"success","msg":"authenticated"}]"#).await;
            assert_eq!(
                receive(&mut socket).await,
                json!({"action":"subscribe","trades":["AAPL","IBM"]})
            );
            text(
                &mut socket,
                &ACK.replace("[\"AAPL\"]", "[\"AAPL\",\"IBM\"]"),
            )
            .await;
            let ibm = TRADE.replace("AAPL", "IBM").replace("\"C\"", "\"A\"");
            text(&mut socket, &message(&[TRADE, &ibm, TRADE])).await;
            socket.send(Message::Close(None)).await.unwrap();
        });
        let provider = AlpacaIexProvider::new(KEY, SECRET).unwrap();
        let (result, _) = provider
            .subscribe_batches_at_with_trace(
                &[
                    instrument("IBM", Venue::Nyse),
                    instrument("AAPL", Venue::Nasdaq),
                ],
                &url,
            )
            .await;
        let mut stream = result.unwrap();
        let batch = stream.next().await.unwrap().unwrap();
        assert_eq!(
            batch
                .trades()
                .iter()
                .map(|row| row.venue)
                .collect::<Vec<_>>(),
            [Venue::Nasdaq, Venue::Nyse, Venue::Nasdaq]
        );
        assert!(batch.trades().iter().all(|row| row.side.is_none()));
        assert_eq!(stream.next().await.unwrap(), Err(FeedFailure::Disconnected));
        server.await.unwrap();
    }

    #[tokio::test]
    async fn rejected_batch_never_exposes_valid_prefix_and_releases_gate() {
        for (bad, expected) in [
            (
                r#"{"T":"c","S":"AAPL"}"#.to_owned(),
                FeedFailure::Correction,
            ),
            (
                r#"{"T":"x","S":"AAPL"}"#.to_owned(),
                FeedFailure::Correction,
            ),
            (
                r#"{"T":"error","code":406,"msg":"private-marker"}"#.to_owned(),
                FeedFailure::Limit,
            ),
            (TRADE.replace("AAPL", "MSFT"), FeedFailure::Scope),
            (
                TRADE.replace("172.60000000000000000001", "0"),
                FeedFailure::Protocol,
            ),
        ] {
            let (listener, url) = listener().await;
            let server = tokio::spawn(async move {
                let mut socket = accept(&listener).await;
                handshake(&mut socket).await;
                text(&mut socket, TRADE).await;
                text(&mut socket, &message(&[TRADE, &bad])).await;
                // Terminal admission should drop the first socket before the
                // caller polls EOF, permitting a fresh explicit subscription.
                while socket.next().await.is_some_and(|r| r.is_ok()) {}
                let mut second = accept(&listener).await;
                handshake(&mut second).await;
                text(&mut second, TRADE).await;
            });
            let provider = AlpacaIexProvider::new(KEY, SECRET).unwrap();
            let (mut stream, _) = subscribe(&provider, &url).await;
            assert_eq!(stream.next().await.unwrap().unwrap().ordinal(), 1);
            assert_eq!(stream.next().await.unwrap(), Err(expected));
            let (mut new, _) = timeout(Duration::from_secs(3), subscribe(&provider, &url))
                .await
                .unwrap();
            assert_eq!(new.next().await.unwrap().unwrap().ordinal(), 1);
            assert!(stream.next().await.is_none());
            assert!(stream.next().await.is_none());
            server.await.unwrap();
        }
    }

    #[tokio::test]
    async fn shared_gate_covers_both_interfaces_and_drop_releases() {
        let (listener, url) = listener().await;
        let server = tokio::spawn(async move {
            for _ in 0..2 {
                let mut socket = accept(&listener).await;
                handshake(&mut socket).await;
                text(&mut socket, &message(&[TRADE, TRADE])).await;
                while socket.next().await.is_some_and(|r| r.is_ok()) {}
            }
        });
        let provider = AlpacaIexProvider::new(KEY, SECRET).unwrap();
        let instruments = [instrument("AAPL", Venue::Nasdaq)];
        let (stream, _) = subscribe(&provider, &url).await;
        let (blocked, trace) = provider
            .clone()
            .subscribe_at_with_trace(&instruments, &url)
            .await;
        assert!(matches!(blocked, Err(FeedFailure::Busy)));
        assert_trace(&trace, &[], Some(FeedFailure::Busy));
        drop(stream);
        let mut trades = provider.subscribe_at(&instruments, &url).await.unwrap();
        assert!(trades.next().await.unwrap().is_ok());
        // The legacy stream still owns the pending second row and connection.
        let (blocked, trace) = provider
            .subscribe_batches_at_with_trace(&instruments, &url)
            .await;
        assert!(matches!(blocked, Err(FeedFailure::Busy)));
        assert_trace(&trace, &[], Some(FeedFailure::Busy));
        drop(trades);
        timeout(Duration::from_secs(3), server)
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn legacy_flatten_preserves_rows_and_releases_on_terminal_without_eof_poll() {
        let (listener, url) = listener().await;
        let server = tokio::spawn(async move {
            for _ in 0..2 {
                let mut socket = accept(&listener).await;
                handshake(&mut socket).await;
                text(&mut socket, &message(&[TRADE, TRADE])).await;
                socket.send(Message::Close(None)).await.unwrap();
            }
        });
        let provider = AlpacaIexProvider::new(KEY, SECRET).unwrap();
        let instruments = [instrument("AAPL", Venue::Nasdaq)];
        let mut legacy = provider.subscribe_at(&instruments, &url).await.unwrap();
        let first = legacy.next().await.unwrap().unwrap();
        assert_eq!(legacy.next().await.unwrap().unwrap(), first);
        assert_eq!(legacy.next().await.unwrap(), Err(FeedFailure::Disconnected));
        let (mut batch, _) = subscribe(&provider, &url).await;
        assert_eq!(
            batch.next().await.unwrap().unwrap().into_trades(),
            [first.clone(), first]
        );
        assert!(legacy.next().await.is_none());
        assert!(legacy.next().await.is_none());
        server.await.unwrap();
    }

    #[tokio::test]
    async fn exact_message_limit_and_over_limit_batch_refusal() {
        let (listener, url) = listener().await;
        let server = tokio::spawn(async move {
            let mut socket = accept(&listener).await;
            handshake(&mut socket).await;
            let raw = message(&vec![TRADE; MAX_BATCH]);
            assert!(raw.len() < MAX_MESSAGE);
            text(&mut socket, &raw).await;
            text(&mut socket, &message(&vec![TRADE; MAX_BATCH + 1])).await;
        });
        let provider = AlpacaIexProvider::new(KEY, SECRET).unwrap();
        let (mut stream, _) = subscribe(&provider, &url).await;
        let batch = stream.next().await.unwrap().unwrap();
        assert_eq!(batch.trades().len(), MAX_BATCH);
        assert_eq!(batch.ordinal(), 1);
        assert_eq!(stream.next().await.unwrap(), Err(FeedFailure::Protocol));
        assert!(stream.next().await.is_none());
        server.await.unwrap();
    }

    #[tokio::test]
    async fn pending_read_can_be_cancelled_then_resumed_without_losing_batch() {
        let (listener, url) = listener().await;
        let (send, recv) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let mut socket = accept(&listener).await;
            handshake(&mut socket).await;
            recv.await.unwrap();
            text(&mut socket, TRADE).await;
            socket.send(Message::Close(None)).await.unwrap();
        });
        let provider = AlpacaIexProvider::new(KEY, SECRET).unwrap();
        let (mut stream, _) = subscribe(&provider, &url).await;
        assert!(
            timeout(Duration::from_millis(20), stream.next())
                .await
                .is_err()
        );
        let (_, trace) = provider
            .subscribe_trade_batches_with_startup_trace(&[instrument("AAPL", Venue::Nasdaq)])
            .await;
        assert_trace(&trace, &[], Some(FeedFailure::Busy));
        send.send(()).unwrap();
        assert_eq!(stream.next().await.unwrap().unwrap().ordinal(), 1);
        assert_eq!(stream.next().await.unwrap(), Err(FeedFailure::Disconnected));
        server.await.unwrap();
    }

    #[tokio::test]
    async fn dropping_pending_read_and_stream_releases_connection() {
        let (listener, url) = listener().await;
        let server = tokio::spawn(async move {
            let mut socket = accept(&listener).await;
            handshake(&mut socket).await;
            while socket.next().await.is_some_and(|r| r.is_ok()) {}
            let mut next = accept(&listener).await;
            handshake(&mut next).await;
            text(&mut next, TRADE).await;
        });
        let provider = AlpacaIexProvider::new(KEY, SECRET).unwrap();
        let (mut stream, _) = subscribe(&provider, &url).await;
        assert!(
            timeout(Duration::from_millis(20), stream.next())
                .await
                .is_err()
        );
        drop(stream);
        let (mut next, _) = subscribe(&provider, &url).await;
        assert_eq!(next.next().await.unwrap().unwrap().ordinal(), 1);
        server.await.unwrap();
    }

    #[tokio::test]
    async fn public_batch_admission_refuses_invalid_scope_without_network() {
        let provider = AlpacaIexProvider::new(KEY, SECRET).unwrap();
        assert!(matches!(
            provider.subscribe_trade_batches(&[]).await,
            Err(FeedFailure::Scope)
        ));
        let (result, trace) = provider
            .subscribe_trade_batches_with_startup_trace(&[])
            .await;
        assert!(matches!(result, Err(FeedFailure::Scope)));
        assert_trace(&trace, &[], Some(FeedFailure::Scope));
    }
    #[tokio::test]
    async fn non_trade_messages_do_not_advance_the_batch_ordinal() {
        for invalid in [
            Message::Text("[]".into()),
            Message::Text("{}".into()),
            Message::Text(r#"[{"T":"success","msg":"authenticated"}]"#.into()),
            Message::Binary(vec![1, 2, 3].into()),
        ] {
            let (listener, url) = listener().await;
            let server = tokio::spawn(async move {
                let mut socket = accept(&listener).await;
                handshake(&mut socket).await;
                text(&mut socket, TRADE).await;
                socket.send(invalid).await.unwrap();
            });
            let provider = AlpacaIexProvider::new(KEY, SECRET).unwrap();
            let (mut stream, _) = subscribe(&provider, &url).await;
            assert_eq!(stream.next().await.unwrap().unwrap().ordinal(), 1);
            assert_eq!(stream.next().await.unwrap(), Err(FeedFailure::Protocol));
            assert!(stream.next().await.is_none());
            server.await.unwrap();
        }
    }

    #[tokio::test]
    async fn cancelled_startup_releases_shared_gate() {
        let (listener, url) = listener().await;
        let (entered, greeting_received) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let mut first = accept(&listener).await;
            text(&mut first, r#"[{"T":"success","msg":"connected"}]"#).await;
            assert_eq!(receive(&mut first).await["action"], "auth");
            entered.send(()).unwrap();
            // Do not finish the authentication phase.
            while first.next().await.is_some_and(|r| r.is_ok()) {}
            let mut second = accept(&listener).await;
            handshake(&mut second).await;
            text(&mut second, TRADE).await;
        });
        let provider = AlpacaIexProvider::new(KEY, SECRET).unwrap();
        let instruments = [instrument("AAPL", Venue::Nasdaq)];
        let mut admission = Box::pin(provider.subscribe_batches_at_with_trace(&instruments, &url));
        tokio::select! {
            result = &mut admission => panic!("startup unexpectedly ended: {:?}", result.1.terminal_failure()),
            result = greeting_received => result.unwrap(),
        }
        let (blocked, trace) = provider.subscribe_at_with_trace(&instruments, &url).await;
        assert!(matches!(blocked, Err(FeedFailure::Busy)));
        assert_trace(&trace, &[], Some(FeedFailure::Busy));
        drop(admission);
        let mut legacy = timeout(
            Duration::from_secs(3),
            provider.subscribe_at(&instruments, &url),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            legacy.next().await.unwrap().unwrap().trade_id.as_deref(),
            Some("V:42")
        );
        server.await.unwrap();
    }
}
