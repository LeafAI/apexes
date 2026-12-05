//! Opt-in smoke qualification against Binance's unauthenticated public Spot
//! market-data feed. This is deliberately ignored in ordinary CI: it requires
//! outbound network access and must be run deliberately on a workstation.

use apexes_core::{AssetClass, Instrument, MarketDataProvider, MarketEvent, MarketType, Venue};
use apexes_market_data::BinanceMarketDataProvider;
use futures::StreamExt;
use rust_decimal_macros::dec;
use std::time::{Duration, Instant};

fn btc_usdt() -> Instrument {
    Instrument::new(
        "BTCUSDT",
        MarketType::Crypto,
        Venue::Binance,
        AssetClass::Spot,
        Some("BTC".into()),
        Some("USDT".into()),
        dec!(0.01),
        dec!(0.0001),
        dec!(1),
    )
    .unwrap()
}

#[tokio::test]
#[ignore = "requires outbound Binance Spot mainnet public market-data connectivity"]
async fn real_spot_feed_delivers_trade_tick_and_valid_depth_observations() {
    let provider = BinanceMarketDataProvider::new().with_quiet_bars(true);
    let mut events = provider.subscribe(&[btc_usdt()]).await.unwrap();
    let deadline = Instant::now() + Duration::from_secs(45);
    let mut trades = 0usize;
    let mut ticks = 0usize;
    let mut depth_snapshots = 0usize;
    let mut depth_deltas = 0usize;
    let mut last_depth_sequence = None;

    while Instant::now() < deadline
        && (trades == 0 || ticks == 0 || depth_snapshots == 0 || depth_deltas == 0)
    {
        let remaining = deadline.saturating_duration_since(Instant::now());
        let event = tokio::time::timeout(remaining, events.next())
            .await
            .expect("public Spot feed did not deliver all required event kinds before deadline")
            .expect("public Spot provider stream ended unexpectedly");
        assert_eq!(event.symbol(), "BTCUSDT");
        assert_eq!(event.venue(), Venue::Binance);

        match event {
            MarketEvent::Trade(trade) => {
                assert!(trade.price > dec!(0));
                assert!(trade.quantity > dec!(0));
                trades += 1;
            }
            MarketEvent::Tick(tick) => {
                assert!(tick.bid_price > dec!(0));
                assert!(tick.ask_price > dec!(0));
                assert!(tick.bid_size >= dec!(0));
                assert!(tick.ask_size >= dec!(0));
                ticks += 1;
            }
            MarketEvent::Depth(update) => {
                update
                    .validate_source_range()
                    .expect("live depth source range must be internally consistent");
                if update.is_invalidation() {
                    continue;
                }
                assert!(update.sequence.is_some());
                if update.is_snapshot {
                    assert!(!update.bids.is_empty());
                    assert!(!update.asks.is_empty());
                    depth_snapshots += 1;
                } else {
                    if let (Some(previous), Some(current)) = (last_depth_sequence, update.sequence)
                    {
                        assert!(current > previous, "depth sequence must advance");
                    }
                    depth_deltas += 1;
                }
                last_depth_sequence = update.sequence;
            }
            MarketEvent::Bar(_) | MarketEvent::MarkPrice(_) => {}
        }
    }

    println!(
        "Binance Spot live feed observations: trades={trades}, ticks={ticks}, depth_snapshots={depth_snapshots}, depth_deltas={depth_deltas}"
    );
    assert!(
        trades > 0 && ticks > 0 && depth_snapshots > 0 && depth_deltas > 0,
        "incomplete live feed qualification: trades={trades}, ticks={ticks}, depth_snapshots={depth_snapshots}, depth_deltas={depth_deltas}"
    );
}
