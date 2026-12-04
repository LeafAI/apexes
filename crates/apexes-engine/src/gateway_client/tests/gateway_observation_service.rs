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
