//! F04.02: qualify the real gateway router and guarded engine subscriber
//! over TCP, with controlled upstream events and an explicit bar watermark.
//! No exchange, wall-clock timer driver or storage is claimed by this test.

use super::*;
use apexes_core::BarInterval;
use apexes_market_data::bar_aggregator::BarAggregator;
use apexes_market_data_gateway::{Gateway, build_app_for_network};
use apexes_message_bus::test_support::MockMarketDataProvider;
use chrono::{TimeDelta, Utc};
use rust_decimal_macros::dec;

#[tokio::test]
async fn quiet_closed_bar_crosses_real_gateway_and_stale_close_halts_engine() {
    let instruments = vec![instrument("ETHUSDT")];
    let mock = MockMarketDataProvider::new();
    let upstream = mock.handle();
    let gateway = Arc::new(Gateway::new(Box::new(mock), 16));
    gateway.connect(&instruments).await.unwrap();
    let token = "local-observation-fixture";
    let app = build_app_for_network(
        gateway,
        None,
        instruments.clone(),
        Some(Arc::new(apexes_security::BearerToken::new(token))),
        Some("testnet".into()),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let service = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    // An hour closed before the two-second watermark; choose an age limit
    // strictly between its close and open to distinguish the guard clocks.
    let now = Utc::now();
    let watermark = now - TimeDelta::seconds(2);
    let close =
        chrono::DateTime::from_timestamp(watermark.timestamp().div_euclid(3600) * 3600, 0).unwrap();
    let max_age = (now - close + TimeDelta::minutes(30)).to_std().unwrap();
    let kill_switch = Arc::new(KillSwitch::new());
    let provider = GatewayMarketDataProvider::new(format!("ws://{address}/market"))
        .with_token(Some(token.into()))
        .with_expected_network(BinanceNetwork::Testnet)
        .with_live_guard(kill_switch.clone(), max_age);
    let mut events = provider.subscribe(&instruments).await.unwrap();

    // Upgrade completion alone does not guarantee the server subscribed.
    // Probe with a bounded retry, rather than relying on a fixed startup sleep.
    let marker = trade("ETHUSDT");
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            upstream.push_event(marker.clone());
            if let Ok(received) =
                tokio::time::timeout(Duration::from_millis(100), events.next()).await
            {
                assert_eq!(received.unwrap(), marker);
                break;
            }
        }
        // Drain any readiness probes in flight before asserting silence.
        while let Ok(received) =
            tokio::time::timeout(Duration::from_millis(100), events.next()).await
        {
            assert_eq!(received.unwrap(), marker);
        }
    })
    .await
    .unwrap();

    let mut bars = BarAggregator::new("ETHUSDT", Venue::Binance);
    assert!(
        bars.on_trade(dec!(100), dec!(2), close - TimeDelta::seconds(30))
            .is_empty()
    );
    // No subsequent trade is needed. Only the explicit watermark closes
    // populated buckets; another watermark cannot duplicate the hour.
    let bar = bars
        .advance_watermark(watermark)
        .into_iter()
        .find(|bar| bar.interval == BarInterval::OneHour)
        .unwrap();
    assert_eq!(bar.close_time, close);
    assert_eq!(bar.open_time, close - TimeDelta::hours(1));
    assert!(bars.advance_watermark(watermark).is_empty());
    assert!(!kill_switch.is_engaged());

    upstream.push_event(MarketEvent::Bar(bar.clone()));
    let observed = tokio::time::timeout(Duration::from_secs(5), events.next())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(observed, MarketEvent::Bar(bar.clone()));
    assert!(!kill_switch.is_engaged());
    assert!(
        tokio::time::timeout(Duration::from_millis(100), events.next())
            .await
            .is_err()
    );

    // Old close (not merely old open) must fail before downstream delivery.
    let mut stale = bar;
    stale.open_time -= TimeDelta::hours(2);
    stale.close_time -= TimeDelta::hours(2);
    upstream.push_event(MarketEvent::Bar(stale));
    tokio::time::timeout(Duration::from_secs(5), async {
        while !kill_switch.is_engaged() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(kill_switch.reason().unwrap().contains("stale event"));
    assert!(
        !kill_switch.flatten_requested(),
        "stale market data halts submissions but never initiates unattended flattening"
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(100), events.next())
            .await
            .is_err()
    );
    drop(events);
    service.abort();
}

// Guarded and terminal subscribers share the same bar admission rules.
// Exercise the real WebSocket frame boundary, including a second
// connection with the same per-subscription cursor.
fn closed_fixture(symbol: &str, interval: BarInterval) -> apexes_core::Bar {
    let seconds = match interval {
        BarInterval::OneSecond => 1,
        BarInterval::OneMinute => 60,
        BarInterval::FiveMinutes => 300,
        BarInterval::FifteenMinutes => 900,
        BarInterval::OneHour => 3600,
        BarInterval::OneDay => 86400,
    };
    let close = Utc::now().timestamp().div_euclid(seconds) * seconds;
    apexes_core::Bar {
        symbol: symbol.into(),
        venue: Venue::Binance,
        interval,
        open: dec!(100),
        high: dec!(103),
        low: dec!(99),
        close: dec!(102),
        volume: dec!(3),
        open_time: chrono::DateTime::from_timestamp(close - seconds, 0).unwrap(),
        close_time: chrono::DateTime::from_timestamp(close, 0).unwrap(),
    }
}

async fn send_bar(
    server: &mut tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>,
    bar: apexes_core::Bar,
) {
    server
        .send(Message::Text(
            serde_json::to_string(&MarketEvent::Bar(bar))
                .unwrap()
                .into(),
        ))
        .await
        .unwrap();
}

#[tokio::test]
async fn guarded_closed_bar_duplicate_never_reaches_consumer_across_reconnect() {
    let (mut client, mut server) = socket_pair().await;
    let filter = SymbolFilter::for_instruments(&[instrument("ETHUSDT")]);
    let (tx, mut rx) = mpsc::channel(8);
    let guard = LiveGuard {
        kill_switch: Arc::new(KillSwitch::new()),
        max_event_age: Duration::from_secs(180),
    };
    let mut cursor = ClosedBarAdmission::default();
    let mut backoff = BackoffState::new();
    let bar = closed_fixture("ETHUSDT", BarInterval::OneMinute);
    // Another symbol and another venue with the same name must neither
    // become callbacks nor consume the selected symbol's cursor.
    let mut other = bar.clone();
    other.venue = Venue::Okx;
    send_bar(&mut server, other).await;
    send_bar(
        &mut server,
        closed_fixture("BTCUSDT", BarInterval::OneMinute),
    )
    .await;
    send_bar(&mut server, bar.clone()).await;
    server.close(None).await.unwrap();
    let reason = tokio::time::timeout(
        Duration::from_secs(3),
        receive_connection(
            &mut client,
            &filter,
            Some(&guard),
            &tx,
            &mut backoff,
            &mut cursor,
        ),
    )
    .await
    .unwrap();
    assert!(!reason.contains("closed bar"));
    assert_eq!(rx.try_recv().unwrap(), MarketEvent::Bar(bar.clone()));
    assert!(rx.try_recv().is_err());
    let (mut client, mut server) = socket_pair().await;
    send_bar(&mut server, bar).await;
    let reason = tokio::time::timeout(
        Duration::from_secs(3),
        receive_connection(
            &mut client,
            &filter,
            Some(&guard),
            &tx,
            &mut backoff,
            &mut cursor,
        ),
    )
    .await
    .unwrap();
    assert!(reason.contains("duplicate or regressing"));
    assert!(rx.try_recv().is_err());
}

#[tokio::test]
async fn guarded_not_yet_closed_bar_faults_before_delivery() {
    let (client, mut server) = socket_pair().await;
    let (tx, mut rx) = mpsc::channel(8);
    let kill = Arc::new(KillSwitch::new());
    let guard = LiveGuard {
        kill_switch: kill.clone(),
        max_event_age: Duration::from_secs(180),
    };
    // Choose a close 6 seconds ahead, outside the 5s clock-skew tolerance,
    // so the closed-bar rule refuses it as not-yet-closed before freshness.
    let mut bar = closed_fixture("ETHUSDT", BarInterval::OneSecond);
    bar.open_time += TimeDelta::seconds(6);
    bar.close_time += TimeDelta::seconds(6);
    let task = tokio::spawn(run_connection_loop(
        "ws://127.0.0.1:1".into(),
        None,
        None,
        Some(client),
        SymbolFilter::for_instruments(&[instrument("ETHUSDT")]),
        Some(guard),
        tx,
    ));
    send_bar(&mut server, bar).await;
    tokio::time::timeout(Duration::from_secs(2), async {
        while !kill.is_engaged() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(kill.reason().unwrap().contains("not-yet-closed"));
    assert!(!kill.flatten_requested());
    assert!(rx.try_recv().is_err());
    task.abort();
}

fn terminal_state(socket: GatewaySocket) -> TerminalConnection {
    TerminalConnection {
        socket,
        filter: SymbolFilter::for_instruments(&[instrument("ETHUSDT")]),
        closed_bars: ClosedBarAdmission::default(),
        max_event_age: Duration::from_secs(180),
        heartbeat: tokio::time::interval_at(
            tokio::time::Instant::now() + HEARTBEAT_INTERVAL,
            HEARTBEAT_INTERVAL,
        ),
        deadline: tokio::time::Instant::now() + HEARTBEAT_TIMEOUT,
    }
}

#[tokio::test]
async fn terminal_evidence_does_not_mask_duplicate_or_malformed_bar() {
    for malformed in [false, true] {
        let (client, mut server) = socket_pair().await;
        let original = closed_fixture("ETHUSDT", BarInterval::OneMinute);
        let mut second = original.clone();
        if malformed {
            second.close_time -= TimeDelta::milliseconds(1);
        }
        send_bar(&mut server, original.clone()).await;
        send_bar(&mut server, second).await;
        let (event, state) = tokio::time::timeout(
            Duration::from_secs(3),
            terminal_next(terminal_state(client)),
        )
        .await
        .unwrap()
        .unwrap()
        .unwrap();
        assert_eq!(event, MarketEvent::Bar(original));
        let result = tokio::time::timeout(Duration::from_secs(3), terminal_next(state))
            .await
            .unwrap();
        let Err(error) = result else {
            panic!("terminal bar refusal must not be masked")
        };
        let message = error.to_string();
        assert!(message.contains(if malformed {
            "invalid closed bar"
        } else {
            "duplicate or regressing"
        }));
    }
}

#[tokio::test]
async fn terminal_accepts_distinct_intervals_without_inventing_empty_buckets() {
    let (client, mut server) = socket_pair().await;
    let latest = closed_fixture("ETHUSDT", BarInterval::OneMinute);
    let older = apexes_core::Bar {
        open_time: latest.open_time - TimeDelta::minutes(2),
        close_time: latest.close_time - TimeDelta::minutes(2),
        ..latest.clone()
    };
    let second = closed_fixture("ETHUSDT", BarInterval::OneSecond);
    for bar in [&older, &second, &latest] {
        send_bar(&mut server, bar.clone()).await;
    }
    let mut state = terminal_state(client);
    for expected in [older, second, latest] {
        let (event, next) = tokio::time::timeout(Duration::from_secs(3), terminal_next(state))
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(event, MarketEvent::Bar(expected));
        state = next;
    }
}

#[tokio::test]
async fn terminal_refuses_foreign_venue_for_selected_native_symbol() {
    let (client, mut server) = socket_pair().await;
    let mut foreign = closed_fixture("ETHUSDT", BarInterval::OneMinute);
    foreign.venue = Venue::Okx;
    send_bar(&mut server, foreign).await;
    let result = tokio::time::timeout(
        Duration::from_secs(3),
        terminal_next(terminal_state(client)),
    )
    .await
    .unwrap();
    let Err(error) = result else {
        panic!("foreign venue must refuse terminal capture")
    };
    assert!(
        error
            .to_string()
            .contains("scope, freshness or depth refused")
    );
}
