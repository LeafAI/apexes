use super::*;
use futures::{SinkExt, stream};
use rust_decimal_macros::dec;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio_tungstenite::{accept_async, tungstenite::Message};

fn config() -> ObservationConfig {
    ObservationConfig::new("NASDAQ:AAPL,NYSE:IBM", 2, 3).unwrap()
}

fn event(symbol: &str, venue: Venue, seconds: i64, id: u64) -> TradeEvent {
    TradeEvent {
        symbol: symbol.into(),
        venue,
        price: dec!(172.60000000000000000001),
        quantity: dec!(100),
        side: None,
        trade_id: Some(format!("V:{id}")),
        timestamp: DateTime::from_timestamp(seconds, 845580544).unwrap(),
    }
}

fn apple(seconds: i64, id: u64) -> TradeEvent {
    event("AAPL", Venue::Nasdaq, seconds, id)
}

fn ibm(seconds: i64, id: u64) -> TradeEvent {
    event("IBM", Venue::Nyse, seconds, id)
}

fn output(report: &ObservationReport) -> Value {
    let bytes = report.encode().unwrap();
    assert!(bytes.ends_with(b"\n"));
    assert!(bytes.len() <= MAX_REPORT_BYTES);
    serde_json::from_slice(&bytes).unwrap()
}

async fn attempt(
    config: &ObservationConfig,
    events: Result<TradeStream, FeedFailure>,
) -> ObservationReport {
    finish_attempt(config, Utc::now(), Instant::now(), events).await
}

#[test]
fn explicit_scope_and_limits_refuse_ambiguous_selection() {
    for spec in [
        "",
        "AAPL",
        "nasdaq:AAPL",
        "NASDAQ:aapl",
        "NASDAQ:AAPL,",
        "NASDAQ:AAPL,NYSE:AAPL",
        "NYSE:*",
        "NYSE:BRK.B",
        "NYSE:1A",
        "NYSE:AAPL:USD",
        "HKEX:0700",
        "NYSE:AAPL, NYSE:IBM",
    ] {
        assert!(ObservationConfig::new(spec, 1, 1).is_err(), "{spec}");
    }
    let many = (0..31).map(|i| format!("NASDAQ:A{i}")).collect::<Vec<_>>();
    assert!(ObservationConfig::new(&many[..30].join(","), MAX_SECONDS, MAX_TRADES).is_ok());
    assert!(ObservationConfig::new(&many.join(","), 1, 1).is_err());
    assert!(ObservationConfig::new("NYSE:IBM", 0, 1).is_err());
    assert!(ObservationConfig::new("NYSE:IBM", MAX_SECONDS + 1, 1).is_err());
    assert!(ObservationConfig::new("NYSE:IBM", 1, 0).is_err());
    assert!(ObservationConfig::new("NYSE:IBM", 1, MAX_TRADES + 1).is_err());
}

#[tokio::test]
async fn count_bound_preserves_order_exact_price_and_independent_scope_summary() {
    let selected = config();
    let report = attempt(
        &selected,
        Ok(stream::iter([
            Ok(apple(1700000003, 1)),
            Ok(ibm(1700000002, 1)),
            Ok(apple(1700000001, 2)),
            Ok(ibm(1700000004, 3)),
        ])
        .boxed()),
    )
    .await;
    assert!(report.completed());
    assert_eq!(report.stop, Stop::CountLimit);
    assert_eq!(report.count, 3);
    assert_eq!(
        report
            .trades
            .iter()
            .map(|row| row.ordinal)
            .collect::<Vec<_>>(),
        [1, 2, 3]
    );
    assert_eq!(report.trades[0].trade.symbol, "AAPL");
    assert_eq!(report.trades[1].trade.symbol, "IBM");
    assert_eq!(report.trades[2].trade.symbol, "AAPL");
    assert_eq!(report.trades[0].trade.price, dec!(172.60000000000000000001));
    let a = &report.scope["AAPL"];
    assert_eq!(a.count, 2);
    assert_eq!(a.source_time_regressions, 1);
    assert_eq!(a.first_source_time, Some(apple(1700000003, 1).timestamp));
    assert_eq!(a.last_source_time, Some(apple(1700000001, 2).timestamp));
    assert_eq!(a.min_source_time, a.last_source_time);
    assert_eq!(a.max_source_time, a.first_source_time);
    assert_eq!(report.scope["IBM"].source_time_regressions, 0);
    let data = output(&report);
    assert_eq!(
        data["trades"][0]["trade"]["price"],
        "172.60000000000000000001"
    );
    assert_eq!(data["stop"]["reason"], "count_limit");
    for claim in [
        "raw_wire_retained",
        "source_completeness_verified",
        "continuity_verified",
        "independent_provenance_verified",
        "deployment_authorized",
    ] {
        assert_eq!(data[claim], false);
    }
}

#[tokio::test(start_paused = true)]
async fn duration_bound_closes_even_when_no_further_messages_arrive() {
    let selected = config();
    let events = stream::iter([Ok(apple(1700000001, 1)), Ok(ibm(1700000002, 2))])
        .chain(stream::pending())
        .boxed();
    let report = attempt(&selected, Ok(events)).await;
    assert!(report.completed());
    assert_eq!(report.stop, Stop::DurationLimit);
    assert_eq!(report.count, 2);
    assert!(report.observation_elapsed_ns >= 2_000_000_000);
    assert!(
        report
            .trades
            .windows(2)
            .all(|pair| pair[0].observed_elapsed_ns <= pair[1].observed_elapsed_ns)
    );
}

#[tokio::test(start_paused = true)]
async fn quiet_market_or_partial_scope_never_means_completed() {
    let selected = config();
    let report = attempt(&selected, Ok(stream::pending().boxed())).await;
    assert_eq!(report.stop, Stop::DurationLimit);
    assert_eq!(report.count, 0);
    assert!(!report.completed());
    let missing = &report.scope["AAPL"];
    assert_eq!(missing.count, 0);
    assert!(missing.first_source_time.is_none());
    assert!(missing.min_source_time.is_none());
    let report = attempt(
        &selected,
        Ok(stream::iter([
            Ok(apple(1700000001, 1)),
            Ok(apple(1700000002, 2)),
            Ok(apple(1700000003, 3)),
        ])
        .boxed()),
    )
    .await;
    assert_eq!(report.stop, Stop::CountLimit);
    assert_eq!(report.count, 3);
    assert!(!report.completed());
    assert_eq!(report.scope["IBM"].count, 0);
}

#[tokio::test]
async fn refusal_and_unexpected_eof_retain_explicit_termination() {
    let selected = config();
    for failure in [
        FeedFailure::Authentication,
        FeedFailure::Entitlement,
        FeedFailure::Limit,
    ] {
        let report = attempt(&selected, Err(failure)).await;
        assert_eq!(report.stop, Stop::AdmissionFailure { failure });
        assert!(report.observation_started_at.is_none());
        assert_eq!(report.observation_elapsed_ns, 0);
        assert_eq!(report.count, 0);
        assert!(!report.completed());
    }
    for failure in [
        FeedFailure::Correction,
        FeedFailure::Disconnected,
        FeedFailure::Timeout,
    ] {
        let report = attempt(
            &selected,
            Ok(stream::iter([
                Ok(apple(1700000001, 1)),
                Ok(ibm(1700000002, 1)),
                Err(failure),
                Ok(apple(1700000003, 2)),
            ])
            .boxed()),
        )
        .await;
        assert_eq!(report.stop, Stop::StreamFailure { failure });
        assert!(report.observed_all_symbols);
        assert!(!report.completed());
        assert_eq!(report.count, 2);
    }
    let report = attempt(&selected, Ok(stream::empty().boxed())).await;
    assert_eq!(report.stop, Stop::UnexpectedEof);
    assert!(!report.completed());
}

#[tokio::test]
async fn defensive_scope_mismatch_does_not_pollute_evidence() {
    let selected = config();
    for wrong in [
        event("OTHER", Venue::Nasdaq, 1700000001, 1),
        event("AAPL", Venue::Nyse, 1700000001, 1),
    ] {
        let report = attempt(&selected, Ok(stream::iter([Ok(wrong)]).boxed())).await;
        assert_eq!(
            report.stop,
            Stop::StreamFailure {
                failure: FeedFailure::Scope
            }
        );
        assert_eq!(report.count, 0);
        assert!(!report.completed());
    }
}

#[tokio::test]
async fn repeated_ids_and_equal_timestamps_are_retained_without_guessed_deduplication() {
    let selected = config();
    let first = apple(1700000001, 42);
    let report = attempt(
        &selected,
        Ok(stream::iter([Ok(first.clone()), Ok(first), Ok(ibm(1700000001, 42))]).boxed()),
    )
    .await;
    assert!(report.completed());
    assert_eq!(report.count, 3);
    assert_eq!(report.scope["AAPL"].source_time_regressions, 0);
    assert_eq!(report.trades[0].trade, report.trades[1].trade);
}

#[tokio::test]
async fn actual_loopback_stream_retains_normalized_trade_before_terminal_correction() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(tcp).await.unwrap();
        ws.send(Message::Text(
            r#"[{"T":"success","msg":"connected"}]"#.into(),
        ))
        .await
        .unwrap();
        let Message::Text(auth) = ws.next().await.unwrap().unwrap() else {
            panic!("auth")
        };
        assert_eq!(
            serde_json::from_str::<Value>(&auth).unwrap(),
            json!({
                "action": "auth", "key": "fixture-key", "secret": "fixture-secret"
            })
        );
        ws.send(Message::Text(
            r#"[{"T":"success","msg":"authenticated"}]"#.into(),
        ))
        .await
        .unwrap();
        let Message::Text(sub) = ws.next().await.unwrap().unwrap() else {
            panic!("subscribe")
        };
        assert_eq!(
            serde_json::from_str::<Value>(&sub).unwrap(),
            json!({
                "action": "subscribe", "trades": ["AAPL", "IBM"]
            })
        );
        ws.send(Message::Text(r#"[{"T":"subscription","trades":["AAPL","IBM"],"quotes":[],"bars":[],"corrections":["AAPL","IBM"],"cancelErrors":["AAPL","IBM"]}]"#.into())).await.unwrap();
        ws.send(Message::Text(r#"[{"T":"t","S":"AAPL","i":42,"x":"V","p":172.60000000000000000001,"s":100,"t":"2026-12-04T14:30:16.845580544Z","z":"C","c":["@"]}]"#.into())).await.unwrap();
        ws.send(Message::Text(r#"[{"T":"c","S":"AAPL"}]"#.into()))
            .await
            .unwrap();
    });
    let selected = config();
    let provider = AlpacaIexProvider::new("fixture-key", "fixture-secret").unwrap();
    let wall = Utc::now();
    let started = Instant::now();
    let (result, trace) = provider
        .subscribe_at_with_trace(&selected.instruments, &url)
        .await;
    let report = finish_attempt(&selected, wall, started, result).await;
    assert_eq!(report.count, 1);
    assert!(trace.admitted());
    assert_eq!(trace.attempts().len(), 1);
    assert!(trace.terminal_failure().is_none());
    assert!(trace.elapsed_ns() <= report.subscription_elapsed_ns);
    // Subsequent correction invalidates the observation, not the recorded
    // successful admission. Keep the original observation JSON contract.
    assert!(output(&report).get("startup_trace").is_none());
    assert_eq!(
        report.stop,
        Stop::StreamFailure {
            failure: FeedFailure::Correction
        }
    );
    assert!(!report.completed());
    let raw = String::from_utf8(report.encode().unwrap()).unwrap();
    assert!(!raw.contains("fixture-key"));
    assert!(!raw.contains("fixture-secret"));
    assert_eq!(
        report.trades[0].trade.timestamp.timestamp_subsec_nanos(),
        845580544
    );
    server.await.unwrap();
}

#[tokio::test]
async fn maximum_count_report_is_bounded_and_provider_stream_is_dropped() {
    let selected = ObservationConfig::new("NASDAQ:AAPL", MAX_SECONDS, MAX_TRADES).unwrap();
    struct Dropped(std::sync::Arc<std::sync::atomic::AtomicBool>);
    impl Drop for Dropped {
        fn drop(&mut self) {
            self.0.store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }
    let flag = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let marker = Dropped(flag.clone());
    let events = stream::unfold((0u64, marker), |(id, marker)| async move {
        Some((Ok(apple(1700000001, id)), (id + 1, marker)))
    })
    .boxed();
    let report = attempt(&selected, Ok(events)).await;
    assert!(report.completed());
    assert_eq!(report.count, MAX_TRADES);
    assert!(flag.load(std::sync::atomic::Ordering::SeqCst));
    assert!(report.encode().unwrap().len() < MAX_REPORT_BYTES);
}
