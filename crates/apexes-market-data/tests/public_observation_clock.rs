//! Explicit external, read-only F04.02 qualification. No API keys, account,
//! orders, database, or live engine. The exchange time endpoint is a coarse
//! consistency reference, not an independently certified UTC time source.
use apexes_core::binance_network::BinanceNetwork;
use apexes_core::{
    AssetClass, BarInterval, Instrument, MarketDataProvider, MarketEvent, MarketType, Venue,
};
use apexes_market_data::BinanceMarketDataProvider;
use chrono::{DateTime, TimeDelta, Utc};
use futures::StreamExt;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::Deserialize;
use std::collections::HashSet;
use std::time::Duration;
use tokio::time::{Instant, timeout_at};

const MAX_RTT: Duration = Duration::from_secs(3);
const CLOCK_TOLERANCE: TimeDelta = TimeDelta::seconds(1);
const WALL_STEP_TOLERANCE: TimeDelta = TimeDelta::milliseconds(250);

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ExchangeTime {
    server_time: i64,
}

fn clock_sample(
    before: DateTime<Utc>,
    after: DateTime<Utc>,
    elapsed: Duration,
    server_ms: i64,
) -> Result<(), &'static str> {
    if elapsed > MAX_RTT {
        return Err("public clock request exceeds bounded RTT");
    }
    let wall = after - before;
    let monotonic = TimeDelta::from_std(elapsed).map_err(|_| "invalid RTT")?;
    if wall < TimeDelta::zero() || (wall - monotonic).abs() > WALL_STEP_TOLERANCE {
        return Err("local UTC and monotonic elapsed time disagree");
    }
    let server = DateTime::from_timestamp_millis(server_ms).ok_or("invalid exchange timestamp")?;
    if server < before - CLOCK_TOLERANCE || server > after + CLOCK_TOLERANCE {
        return Err("exchange time outside local request bracket plus tolerance");
    }
    Ok(())
}

async fn check_public_time(client: &reqwest::Client, network: BinanceNetwork) {
    let url = format!("{}/api/v3/time", network.endpoints().spot_rest);
    let before = Utc::now();
    let started = Instant::now();
    let sample: ExchangeTime = client
        .get(url)
        .send()
        .await
        .expect("public time request")
        .error_for_status()
        .expect("public time HTTP status")
        .json()
        .await
        .expect("public time response");
    let after = Utc::now();
    let elapsed = started.elapsed();
    clock_sample(before, after, elapsed, sample.server_time)
        .expect("coarse exchange clock consistency");
    eprintln!(
        "public clock sample RTT={elapsed:?}, exchange_ms={}, local bracket=[{},{}]",
        sample.server_time,
        before.timestamp_millis(),
        after.timestamp_millis()
    );
}

#[test]
fn clock_sample_refuses_skew_wall_steps_and_slow_responses() {
    let before = DateTime::from_timestamp(1_800_000_000, 0).unwrap();
    let after = before + TimeDelta::milliseconds(100);
    let elapsed = Duration::from_millis(100);
    assert!(clock_sample(before, after, elapsed, before.timestamp_millis() + 50).is_ok());
    assert!(clock_sample(before, after, elapsed, before.timestamp_millis() + 5000).is_err());
    assert!(clock_sample(before, after, elapsed, before.timestamp_millis() - 5000).is_err());
    assert!(
        clock_sample(
            before,
            before - TimeDelta::milliseconds(1),
            elapsed,
            before.timestamp_millis()
        )
        .is_err()
    );
    assert!(
        clock_sample(
            before,
            before + TimeDelta::seconds(2),
            elapsed,
            before.timestamp_millis()
        )
        .is_err()
    );
    assert!(
        clock_sample(
            before,
            before + TimeDelta::seconds(4),
            Duration::from_secs(4),
            before.timestamp_millis()
        )
        .is_err()
    );
}

#[tokio::test]
#[ignore = "requires public Binance Spot REST and WebSocket access; no trading"]
async fn public_spot_trade_and_closed_bar_clock_consistency() {
    let _ = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::INFO)
        .with_test_writer()
        .try_init();
    let network = BinanceNetwork::Mainnet;
    let client = reqwest::Client::builder().timeout(MAX_RTT).build().unwrap();
    check_public_time(&client, network).await;
    let provider = BinanceMarketDataProvider::for_network(network).with_quiet_bars(true);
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
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut stream = timeout_at(deadline, provider.subscribe(&[instrument]))
        .await
        .unwrap()
        .unwrap();
    let start_wall = Utc::now();
    let start_mono = Instant::now();
    let mut previous = start_wall;
    let mut trade_seconds = HashSet::new();
    let mut closed = HashSet::new();
    let mut trades = 0usize;
    let mut ticks = 0usize;
    let mut depth_last: Option<u64> = None;
    let mut snapshots = 0usize;
    let mut deltas = 0usize;
    let mut consecutive_deltas = 0usize;
    let mut received = 0usize;
    while closed.len() < 3 || ticks < 3 || consecutive_deltas < 3 {
        assert!(
            Instant::now() < deadline,
            "public observations deadline: {received} events, {trades} trades, {ticks} ticks, {snapshots} snapshots, {deltas} deltas, {} closed bars",
            closed.len()
        );
        let event = match timeout_at(deadline, stream.next()).await {
            Ok(Some(event)) => event,
            Ok(None) => panic!(
                "public stream ended: {received} events, {trades} trades, {ticks} ticks, {snapshots} snapshots, {deltas} deltas, {} closed bars",
                closed.len()
            ),
            Err(_) => panic!(
                "public observations deadline: {received} events, {trades} trades, {ticks} ticks, {snapshots} snapshots, {deltas} deltas, {} closed bars",
                closed.len()
            ),
        };
        received += 1;
        assert!(received <= 100_000, "bounded qualification sample exceeded");
        let observed_at = Utc::now();
        assert!(observed_at >= previous, "consumer wall clock regressed");
        previous = observed_at;
        let elapsed = TimeDelta::from_std(start_mono.elapsed()).unwrap();
        assert!(
            ((observed_at - start_wall) - elapsed).abs() <= WALL_STEP_TOLERANCE,
            "wall clock diverged from monotonic elapsed time"
        );
        match event {
            MarketEvent::Trade(trade) => {
                assert_eq!(trade.venue, Venue::Binance);
                assert_eq!(trade.symbol, "BTCUSDT");
                assert!(
                    trade.timestamp <= observed_at,
                    "source trade is in consumer future"
                );
                assert!(trade.price > Decimal::ZERO && trade.quantity > Decimal::ZERO);
                trade_seconds.insert(trade.timestamp.timestamp());
                trades += 1;
            }
            MarketEvent::Tick(tick) => {
                assert_eq!(tick.venue, Venue::Binance);
                assert_eq!(tick.symbol, "BTCUSDT");
                assert!(tick.bid_price > Decimal::ZERO && tick.ask_price >= tick.bid_price);
                assert!(tick.bid_size > Decimal::ZERO && tick.ask_size > Decimal::ZERO);
                assert!(tick.timestamp <= observed_at, "tick is in consumer future");
                ticks += 1;
            }
            MarketEvent::Depth(depth) => {
                assert_eq!(depth.venue, Venue::Binance);
                assert_eq!(depth.symbol, "BTCUSDT");
                assert!(
                    depth.timestamp <= observed_at,
                    "depth is in consumer future"
                );
                depth.validate_source_range().unwrap();
                if depth.is_invalidation() {
                    depth_last = None;
                    consecutive_deltas = 0;
                } else if depth.is_snapshot {
                    assert!(!depth.bids.is_empty() && !depth.asks.is_empty());
                    assert!(depth.bids[0].price < depth.asks[0].price);
                    assert!(depth.source_range.is_none());
                    depth_last = Some(depth.sequence.expect("native snapshot ID"));
                    snapshots += 1;
                    consecutive_deltas = 0;
                } else {
                    let range = depth.source_range.expect("native Spot delta range");
                    let last = depth_last.expect("delta before synchronized snapshot");
                    let next = last.checked_add(1).unwrap();
                    assert!(range.first <= next && next <= range.last);
                    assert!(range.previous_final.is_none());
                    depth_last = Some(range.last);
                    deltas += 1;
                    consecutive_deltas += 1;
                }
            }
            MarketEvent::Bar(bar) if bar.interval == BarInterval::OneSecond => {
                assert_eq!(bar.venue, Venue::Binance);
                assert_eq!(bar.symbol, "BTCUSDT");
                assert_eq!(bar.open_time.timestamp_subsec_nanos(), 0);
                assert_eq!(bar.close_time - bar.open_time, TimeDelta::seconds(1));
                assert!(bar.close_time <= observed_at, "bar delivered before close");
                assert!(bar.volume > Decimal::ZERO, "empty bar");
                assert!(
                    trade_seconds.contains(&bar.open_time.timestamp()),
                    "no preceding observed trade in populated bucket"
                );
                assert!(closed.insert(bar.open_time), "duplicate closed bucket");
            }
            _ => {}
        }
    }
    drop(stream);
    check_public_time(&client, network).await;
    eprintln!(
        "qualified sample: {trades} public trades, {ticks} public ticks, {snapshots} depth snapshots, {deltas} depth deltas, {} populated one-second bars",
        closed.len()
    );
}
