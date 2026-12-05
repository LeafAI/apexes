use super::*;
use crate::alpaca::StartupPhase;
use futures::SinkExt;
use futures::stream;
use rust_decimal_macros::dec;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio_tungstenite::{accept_async, tungstenite::Message};

fn config(max_epochs: usize) -> ReconnectConfig {
    ReconnectConfig::new(
        ObservationConfig::new("NASDAQ:AAPL", 2, 2).unwrap(),
        max_epochs,
    )
    .unwrap()
}

fn report_json(report: &ReconnectReport) -> Value {
    let bytes = report.encode().unwrap();
    assert!(bytes.ends_with(b"\n"));
    assert!(bytes.len() <= MAX_REPORT_BYTES);
    serde_json::from_slice(&bytes).unwrap()
}

fn trade(id: u64) -> TradeEvent {
    TradeEvent {
        symbol: "AAPL".into(),
        venue: Venue::Nasdaq,
        price: dec!(172.60000000000000000001),
        quantity: dec!(100),
        side: None,
        trade_id: Some(format!("V:{id}")),
        timestamp: DateTime::from_timestamp(1_767_225_600, 123_456_789).unwrap(),
    }
}

enum Input {
    Trades(Vec<Result<TradeEvent, FeedFailure>>),
    Refused(FeedFailure),
}

async fn selected_epoch(
    config: &ObservationConfig,
    input: Input,
) -> (ObservationReport, StartupTrace) {
    let mut trace = StartupTrace::new();
    let stream = match input {
        Input::Trades(items) => {
            trace.record(
                StartupPhase::Subscription,
                Duration::ZERO,
                Duration::ZERO,
                None,
                None,
            );
            trace.finish(Duration::ZERO, None);
            Ok(stream::iter(items).boxed())
        }
        Input::Refused(failure) => {
            trace.finish(Duration::ZERO, Some(failure));
            Err(failure)
        }
    };
    (
        finish_attempt(config, Utc::now(), Instant::now(), stream).await,
        trace,
    )
}

async fn run_inputs(config: &ReconnectConfig, inputs: Vec<Input>) -> ReconnectReport {
    let mut inputs = inputs.into_iter();
    let result = campaign(config, || {
        selected_epoch(
            &config.observation,
            inputs.next().expect("unexpected new admission"),
        )
    })
    .await;
    assert!(inputs.next().is_none(), "unused selected epochs");
    result
}

fn assert_accounting(report: &ReconnectReport) {
    assert!(!report.epochs.is_empty());
    assert!(report.epochs.len() <= report.max_epochs);
    for (index, epoch) in report.epochs.iter().enumerate() {
        assert_eq!(epoch.ordinal, index + 1);
        assert!(epoch.started_elapsed_ns <= epoch.ended_elapsed_ns);
        assert!(epoch.ended_elapsed_ns <= report.elapsed_ns);
        assert_eq!(
            epoch.startup.admitted(),
            epoch.observation.observation_started_at.is_some()
        );
        if let Stop::AdmissionFailure { failure } = epoch.observation.stop {
            assert_eq!(epoch.startup.terminal_failure(), Some(failure));
        }
        if let Some(next) = report.epochs.get(index + 1) {
            assert_eq!(epoch.next_delay_seconds, Some(RECONNECT_DELAY.as_secs()));
            assert!(next.started_elapsed_ns >= epoch.ended_elapsed_ns + nanos(RECONNECT_DELAY));
        } else {
            assert_eq!(epoch.next_delay_seconds, None);
        }
    }
    assert_eq!(
        report.observed_readmissions,
        report
            .epochs
            .iter()
            .skip(1)
            .filter(|epoch| epoch.startup.admitted())
            .count()
    );
    assert!(
        report
            .epochs
            .iter()
            .map(|epoch| epoch.observation.count)
            .sum::<usize>()
            <= MAX_TRADES
    );
    let json = report_json(report);
    for key in [
        "continuity_verified",
        "source_completeness_verified",
        "independent_provenance_verified",
        "deployment_authorized",
    ] {
        assert_eq!(json[key], false);
    }
}

#[test]
fn configuration_bounds_aggregate_seconds_trades_and_epochs() {
    for (seconds, count, epochs) in [
        (1, 1, 0),
        (1, 1, 1),
        (1, 1, 5),
        (301, 1, 2),
        (1, 5001, 2),
        (151, 2500, 4),
        (150, 2501, 4),
    ] {
        let observation = ObservationConfig::new("NASDAQ:AAPL", seconds, count).unwrap();
        assert!(ReconnectConfig::new(observation, epochs).is_err());
    }
    for (seconds, count, epochs) in [(300, 5000, 2), (200, 3333, 3), (150, 2500, 4)] {
        let observation = ObservationConfig::new("NASDAQ:AAPL", seconds, count).unwrap();
        assert!(ReconnectConfig::new(observation, epochs).is_ok());
    }
}

#[tokio::test(start_paused = true)]
async fn normal_first_window_is_not_reconnection_qualification() {
    let config = config(4);
    let report = run_inputs(
        &config,
        vec![Input::Trades(vec![Ok(trade(1)), Ok(trade(2))])],
    )
    .await;
    assert_eq!(report.stop, CampaignStop::WindowEnded);
    assert_eq!(report.observed_readmissions, 0);
    assert!(!report.completed());
    assert!(report.epochs[0].observation.completed());
    assert_accounting(&report);
}

#[tokio::test(start_paused = true)]
async fn transient_failures_start_distinct_epochs_with_exact_retained_duplicates() {
    let config = config(4);
    let report = run_inputs(
        &config,
        vec![
            Input::Trades(vec![Ok(trade(1)), Err(FeedFailure::Disconnected)]),
            Input::Trades(vec![Err(FeedFailure::Timeout)]),
            Input::Trades(vec![Ok(trade(1)), Err(FeedFailure::Transport)]),
            Input::Trades(vec![Ok(trade(1)), Ok(trade(2))]),
        ],
    )
    .await;
    assert_eq!(report.stop, CampaignStop::WindowEnded);
    assert_eq!(report.observed_readmissions, 3);
    assert!(report.completed());
    assert_accounting(&report);
    let json = report_json(&report);
    assert_eq!(
        json["epochs"][0]["observation"]["trades"][0]["trade"]["trade_id"],
        "V:1"
    );
    assert_eq!(
        json["epochs"][2]["observation"]["trades"][0]["trade"]["trade_id"],
        "V:1"
    );
    assert_eq!(json["epochs"][3]["observation"]["trades"][0]["ordinal"], 1);
    assert_eq!(report.elapsed_ns, nanos(RECONNECT_DELAY * 3));
}

#[tokio::test(start_paused = true)]
async fn exhausted_epoch_budget_has_no_extra_delay_or_connection() {
    let config = config(2);
    let report = run_inputs(
        &config,
        vec![
            Input::Trades(vec![Err(FeedFailure::Timeout)]),
            Input::Trades(vec![Err(FeedFailure::Disconnected)]),
        ],
    )
    .await;
    assert_eq!(report.stop, CampaignStop::EpochLimit);
    assert_eq!(report.observed_readmissions, 1);
    assert!(!report.completed());
    assert_eq!(report.elapsed_ns, nanos(RECONNECT_DELAY));
    assert_accounting(&report);
}

#[tokio::test(start_paused = true)]
async fn every_nonretryable_failure_stops_after_one_epoch() {
    let config = config(4);
    for failure in [
        FeedFailure::Scope,
        FeedFailure::Credential,
        FeedFailure::Busy,
        FeedFailure::Protocol,
        FeedFailure::Authentication,
        FeedFailure::Entitlement,
        FeedFailure::Limit,
        FeedFailure::SlowClient,
        FeedFailure::Correction,
    ] {
        let report = run_inputs(
            &config,
            vec![Input::Trades(vec![Ok(trade(1)), Err(failure)])],
        )
        .await;
        assert_eq!(report.stop, CampaignStop::NonretryableStreamFailure);
        assert_eq!(
            report.epochs[0].observation.stop,
            Stop::StreamFailure { failure }
        );
        assert_eq!(report.elapsed_ns, 0);
        assert!(!report.completed());
        assert_accounting(&report);
    }
    let report = run_inputs(&config, vec![Input::Trades(vec![])]).await;
    assert_eq!(report.stop, CampaignStop::NonretryableStreamFailure);
    assert_eq!(report.epochs[0].observation.stop, Stop::UnexpectedEof);
    assert_accounting(&report);
}

#[tokio::test(start_paused = true)]
async fn admission_failure_is_terminal_even_when_startup_failure_is_transient() {
    let config = config(4);
    for failure in [
        FeedFailure::Busy,
        FeedFailure::Authentication,
        FeedFailure::Limit,
        FeedFailure::Transport,
        FeedFailure::Timeout,
        FeedFailure::Disconnected,
    ] {
        let report = run_inputs(&config, vec![Input::Refused(failure)]).await;
        assert_eq!(report.stop, CampaignStop::AdmissionRefused);
        assert_eq!(report.observed_readmissions, 0);
        assert!(!report.completed());
        assert_accounting(&report);
        let report = run_inputs(
            &config,
            vec![
                Input::Trades(vec![Err(FeedFailure::Disconnected)]),
                Input::Refused(failure),
            ],
        )
        .await;
        assert_eq!(report.stop, CampaignStop::AdmissionRefused);
        assert_eq!(report.observed_readmissions, 0);
        assert!(!report.completed());
        assert_accounting(&report);
    }
}

#[tokio::test(start_paused = true)]
async fn recovery_requires_full_final_symbol_coverage() {
    let config = ReconnectConfig::new(
        ObservationConfig::new("NASDAQ:AAPL,NYSE:IBM", 1, 2).unwrap(),
        2,
    )
    .unwrap();
    let report = run_inputs(
        &config,
        vec![
            Input::Trades(vec![Err(FeedFailure::Disconnected)]),
            Input::Trades(vec![Ok(trade(1)), Ok(trade(2))]),
        ],
    )
    .await;
    assert_eq!(report.stop, CampaignStop::WindowEnded);
    assert_eq!(report.observed_readmissions, 1);
    assert!(!report.completed());
    assert_accounting(&report);
}

#[tokio::test(start_paused = true)]
async fn dropping_campaign_during_delay_never_starts_another_epoch() {
    let config = config(3);
    let mut calls = 0;
    {
        let mut future = Box::pin(campaign(&config, || {
            calls += 1;
            selected_epoch(
                &config.observation,
                Input::Trades(vec![Err(FeedFailure::Disconnected)]),
            )
        }));
        assert!(futures::poll!(&mut future).is_pending());
        drop(future);
    }
    assert_eq!(calls, 1);
    tokio::time::advance(RECONNECT_DELAY * 4).await;
    assert_eq!(calls, 1);
}

async fn serve_epoch(listener: &TcpListener, suffix: &str) {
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
        json!({"action":"auth","key":"fixture-key","secret":"fixture-secret"})
    );
    ws.send(Message::Text(
        r#"[{"T":"success","msg":"authenticated"}]"#.into(),
    ))
    .await
    .unwrap();
    let Message::Text(sub) = ws.next().await.unwrap().unwrap() else {
        panic!("subscription")
    };
    assert_eq!(
        serde_json::from_str::<Value>(&sub).unwrap(),
        json!({"action":"subscribe","trades":["AAPL"]})
    );
    ws.send(Message::Text(r#"[{"T":"subscription","trades":["AAPL"],"quotes":[],"bars":[],"corrections":["AAPL"],"cancelErrors":["AAPL"]}]"#.into())).await.unwrap();
    const TRADE: &str = r#"[{"T":"t","S":"AAPL","i":42,"x":"V","p":172.60000000000000000001,"s":100,"t":"2026-12-04T14:30:16.845580544Z","z":"C","c":["@"]}]"#;
    ws.send(Message::Text(TRADE.into())).await.unwrap();
    if suffix == "close" {
        ws.send(Message::Close(None)).await.unwrap();
    } else {
        ws.send(Message::Text(suffix.into())).await.unwrap();
    }
    while let Some(Ok(msg)) = ws.next().await {
        if matches!(msg, Message::Close(_)) {
            break;
        }
    }
}

#[tokio::test]
async fn loopback_reconnect_retains_two_independent_startup_traces_and_epochs() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("ws://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        serve_epoch(&listener, "close").await;
        serve_epoch(&listener,r#"[{"T":"t","S":"AAPL","i":43,"x":"V","p":173.25,"s":1,"t":"2026-12-04T14:30:16.845580545Z","z":"C","c":["@"]}]"#).await;
    });
    let provider = AlpacaIexProvider::new("fixture-key", "fixture-secret").unwrap();
    let config = config(2);
    let report = tokio::time::timeout(
        Duration::from_secs(10),
        campaign(&config, || async {
            let wall = Utc::now();
            let started = Instant::now();
            let (stream, trace) = provider
                .subscribe_at_with_trace(&config.observation.instruments, &endpoint)
                .await;
            (
                finish_attempt(&config.observation, wall, started, stream).await,
                trace,
            )
        }),
    )
    .await
    .unwrap();
    assert!(report.completed());
    assert_accounting(&report);
    assert_eq!(report.epochs.len(), 2);
    assert_eq!(
        report.epochs[0].observation.stop,
        Stop::StreamFailure {
            failure: FeedFailure::Disconnected
        }
    );
    assert_eq!(report.epochs[1].observation.stop, Stop::CountLimit);
    for epoch in &report.epochs {
        assert_eq!(epoch.startup.attempts().len(), 1);
        assert!(epoch.startup.admitted());
    }
    let bytes = String::from_utf8(report.encode().unwrap()).unwrap();
    for secret in ["fixture-key", "fixture-secret", &endpoint] {
        assert!(!bytes.contains(secret));
    }
    tokio::time::timeout(Duration::from_secs(3), server)
        .await
        .unwrap()
        .unwrap();
}
