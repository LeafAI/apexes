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
