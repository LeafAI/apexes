//! F04.02: real public Spot provider -> authenticated gateway -> guarded engine
//! subscriber. Read-only; no trading session, strategy, account or database.
use apexes_core::binance_network::BinanceNetwork;
use apexes_core::{
    AssetClass, BarInterval, Instrument, MarketDataProvider, MarketEvent, MarketType, Venue,
};
use apexes_engine::GatewayMarketDataProvider;
use apexes_market_data::BinanceMarketDataProvider;
use apexes_market_data_gateway::{Gateway, build_app_for_network};
use apexes_oms::KillSwitch;
use chrono::{DateTime, TimeDelta, Utc};
use futures::StreamExt;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::{Instant, timeout_at};

fn relevant(event: &MarketEvent) -> bool {
    matches!(event, MarketEvent::Trade(_))
        || matches!(event, MarketEvent::Bar(bar) if bar.interval == BarInterval::OneSecond)
}

async fn next_relevant(
    tap: &mut tokio::sync::broadcast::Receiver<MarketEvent>,
    deadline: Instant,
) -> MarketEvent {
    loop {
        let event = timeout_at(deadline, tap.recv())
            .await
            .expect("gateway tap deadline")
            .expect("gateway tap must not lag or close");
        if relevant(&event) {
            return event;
        }
    }
}

#[derive(Default)]
struct Sample {
    first_trade_second: Option<i64>,
    trade_seconds: HashSet<i64>,
    closed: HashSet<DateTime<Utc>>,
    trades: usize,
}

impl Sample {
    fn observe(&mut self, event: &MarketEvent, observed: DateTime<Utc>) {
        assert_eq!(event.symbol(), "BTCUSDT");
        match event {
            MarketEvent::Trade(trade) => {
                assert_eq!(trade.venue, Venue::Binance);
                assert!(trade.timestamp <= observed);
                assert!(trade.price > Decimal::ZERO && trade.quantity > Decimal::ZERO);
                self.first_trade_second
                    .get_or_insert(trade.timestamp.timestamp());
                self.trade_seconds.insert(trade.timestamp.timestamp());
                self.trades += 1;
            }
            MarketEvent::Bar(bar) if bar.interval == BarInterval::OneSecond => {
                assert_eq!(bar.venue, Venue::Binance);
                assert_eq!(bar.open_time.timestamp_subsec_nanos(), 0);
                assert_eq!(bar.close_time - bar.open_time, TimeDelta::seconds(1));
                assert!(bar.close_time <= observed);
                assert!(bar.volume > Decimal::ZERO);
                // Exclude the startup bucket and earlier buffered bars: the
                // subscriber did not necessarily observe their entire prefix.
                if self
                    .first_trade_second
                    .is_some_and(|first| bar.open_time.timestamp() > first)
                {
                    assert!(
                        self.trade_seconds.contains(&bar.open_time.timestamp()),
                        "closed bar has no preceding engine-observed trade"
                    );
                    assert!(self.closed.insert(bar.open_time), "duplicate close");
                }
            }
            _ => {}
        }
    }
}

#[tokio::test]
#[ignore = "requires public Binance Spot REST/WebSocket access; no trading"]
async fn public_spot_closed_bars_cross_guarded_engine_subscriber_in_gateway_order() {
    let network = BinanceNetwork::Mainnet;
    let instrument = Instrument::new(
        "BTCUSDT",
        MarketType::Crypto,
        Venue::Binance,
        AssetClass::Spot,
        Some("BTC".into()),
        Some("USDT".into()),
        dec!(0.01),
        dec!(0.00001),
        dec!(1),
    )
    .unwrap();
    let instruments = vec![instrument];
    let upstream = BinanceMarketDataProvider::for_network(network).with_quiet_bars(true);
    let gateway = Arc::new(Gateway::new(Box::new(upstream), 8192));
    let mut tap = gateway.subscribe();
    let token = "local-read-only-public-observation";
    let app = build_app_for_network(
        gateway.clone(),
        None,
        instruments.clone(),
        Some(Arc::new(apexes_security::BearerToken::new(token))),
        Some(network.as_str().into()),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let service = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let kill = Arc::new(KillSwitch::new());
    let client = GatewayMarketDataProvider::new(format!("ws://{address}/market"))
        .with_token(Some(token.into()))
        .with_expected_network(network)
        .with_live_guard(kill.clone(), Duration::from_secs(30));
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut events = timeout_at(deadline, client.subscribe(&instruments))
        .await
        .unwrap()
        .unwrap();
    timeout_at(deadline, gateway.connect(&instruments))
        .await
        .unwrap()
        .unwrap();
    let mut sample = Sample::default();
    let mut previous = Utc::now();
    let mut anchored = false;
    let mut received = 0;
    while sample.closed.len() < 3 {
        let event = timeout_at(deadline, events.next())
            .await
            .unwrap_or_else(|_| {
                panic!(
                    "engine deadline: {received} events, {} trades, {} bars, halt={:?}",
                    sample.trades,
                    sample.closed.len(),
                    kill.reason()
                )
            })
            .expect("engine stream closed");
        received += 1;
        assert!(received <= 100_000, "bounded event sample exceeded");
        let observed = Utc::now();
        assert!(observed >= previous, "consumer wall clock regressed");
        previous = observed;
        assert!(!kill.is_engaged(), "live guard halted: {:?}", kill.reason());
        if !relevant(&event) {
            continue;
        }
        if !anchored {
            // Upgrade completion can precede server subscription. Establish
            // the first shared trade, then require exact order without skips.
            if !matches!(event, MarketEvent::Trade(_)) {
                continue;
            }
            while next_relevant(&mut tap, deadline).await != event {}
            anchored = true;
        } else {
            assert_eq!(
                next_relevant(&mut tap, deadline).await,
                event,
                "gateway and engine trade/bar order or payload diverged"
            );
        }
        sample.observe(&event, observed);
    }
    assert!(!kill.is_engaged(), "live guard halted: {:?}", kill.reason());
    eprintln!(
        "qualified gateway/engine sample: {received} events, {} trades, {} exact ordered closed bars",
        sample.trades,
        sample.closed.len()
    );
    drop(events);
    service.abort();
}
