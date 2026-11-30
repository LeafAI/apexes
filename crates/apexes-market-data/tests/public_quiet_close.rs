//! Opt-in read-only qualification of the actual supervised public Spot trade
//! task. Its output sends each trade before any bars it closes; a populated
//! one-second bar with no observed trade at or beyond its close therefore
//! cannot have been emitted by the trade-driven path.
use apexes_core::binance_network::BinanceNetwork;
use apexes_core::{BarInterval, MarketEvent, Venue};
use apexes_market_data::{provider::BinanceExchangeKind, trade_task};
use chrono::{DateTime, TimeDelta, Utc};
use rust_decimal::Decimal;
use std::collections::{HashMap, HashSet};
use std::time::Duration;
use tokio::time::{Instant, timeout_at};

#[tokio::test]
#[ignore = "requires public Spot WebSocket connectivity; no credentials or orders"]
async fn public_spot_timer_closes_populated_bar_without_later_trade() {
    let symbols = ["LTCUSDC", "LINKUSDC", "BCHUSDC"];
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let worker = std::thread::spawn(move || {
        trade_task::run(
            symbols.iter().map(|s| (*s).to_owned()).collect(),
            BinanceExchangeKind::Spot,
            BinanceNetwork::Mainnet,
            tx,
            true,
        );
    });
    let deadline = Instant::now() + Duration::from_secs(45);
    let mut latest = HashMap::<String, DateTime<Utc>>::new();
    let mut populated = HashSet::new();
    let mut closed = HashSet::new();
    let mut qualified = 0;
    let mut trades = 0;
    let mut received = 0;
    let mut previous = Utc::now();
    let mut failure = None;
    while qualified < 3 {
        let event = match timeout_at(deadline, rx.recv()).await {
            Ok(Some(event)) => event,
            _ => {
                failure = Some("deadline or stream end");
                break;
            }
        };
        received += 1;
        if received > 100_000 {
            failure = Some("event budget exhausted");
            break;
        }
        let observed = Utc::now();
        assert!(observed >= previous, "consumer clock regressed");
        previous = observed;
        match event {
            MarketEvent::Trade(trade) => {
                assert_eq!(trade.venue, Venue::Binance);
                assert!(symbols.contains(&trade.symbol.as_str()));
                assert!(trade.timestamp <= observed);
                assert!(trade.price > Decimal::ZERO && trade.quantity > Decimal::ZERO);
                populated.insert((trade.symbol.clone(), trade.timestamp.timestamp()));
                latest
                    .entry(trade.symbol)
                    .and_modify(|last| *last = (*last).max(trade.timestamp))
                    .or_insert(trade.timestamp);
                trades += 1;
            }
            MarketEvent::Bar(bar) if bar.interval == BarInterval::OneSecond => {
                assert_eq!(bar.venue, Venue::Binance);
                assert_eq!(bar.close_time - bar.open_time, TimeDelta::seconds(1));
                assert_eq!(bar.open_time.timestamp_subsec_nanos(), 0);
                assert!(bar.close_time <= observed && bar.volume > Decimal::ZERO);
                let key = (bar.symbol.clone(), bar.open_time.timestamp());
                assert!(populated.contains(&key), "no preceding observed trade");
                assert!(closed.insert(key), "duplicate closed bucket");
                let last = latest[&bar.symbol];
                if last < bar.close_time {
                    assert!(last >= bar.open_time);
                    assert!(observed >= bar.close_time + TimeDelta::seconds(2));
                    qualified += 1;
                    eprintln!(
                        "timer-only {} open={} close={} last_trade={} observed={}",
                        bar.symbol, bar.open_time, bar.close_time, last, observed
                    );
                }
            }
            _ => {}
        }
    }
    drop(rx);
    // The production timer checks receiver closure; bound shutdown without
    // blocking the async runtime or waiting indefinitely on reconnect.
    timeout_at(Instant::now() + Duration::from_secs(25), async {
        while !worker.is_finished() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("trade task shutdown");
    worker.join().unwrap();
    assert_eq!(
        failure,
        None,
        "{trades} trades, {} closed bars, {qualified} timer-only closes",
        closed.len()
    );
    assert_eq!(qualified, 3);
    eprintln!(
        "qualified {qualified} timer-only bars, {trades} trades, {} total one-second bars",
        closed.len()
    );
}
