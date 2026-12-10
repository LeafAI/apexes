use crate::depth_converter;
use crate::provider::BinanceExchangeKind;
use crate::supervised::{self, Flow, Timings};
use crate::symbol::{split_symbol, symbol_of};
use apexes_core::{AssetClass, DepthSource, DepthUpdate, MarketEvent, PriceLevel, Venue};
use barter_data::{
    exchange::binance::{futures::BinanceFuturesUsd, spot::BinanceSpot},
    streams::Streams,
    subscription::book::OrderBooksL2,
};
use barter_instrument::instrument::market_data::kind::MarketDataInstrumentKind;
use chrono::{DateTime, TimeDelta, Utc};
use futures::StreamExt;
use futures::stream::LocalBoxStream;
use rust_decimal::Decimal;
use std::collections::{BTreeMap, HashMap, HashSet};
use tokio::sync::mpsc::UnboundedSender;

// Barter 0.11 validates the native U/u/pu chain but emits absolute
// quantity *deltas*, not materialized books. Only publish the full-book
// contract after applying those deltas to the retained snapshot.
const MAX_LEVELS: usize = 20_000;
const MAX_AGE: TimeDelta = TimeDelta::seconds(1);

#[derive(Default)]
struct MaterializedBook {
    sequence: Option<u64>,
    available_at: Option<DateTime<Utc>>,
    bids: BTreeMap<Decimal, Decimal>,
    asks: BTreeMap<Decimal, Decimal>,
}

impl MaterializedBook {
    fn apply(
        &mut self,
        mut update: DepthUpdate,
        now: DateTime<Utc>,
    ) -> Result<Option<DepthUpdate>, &'static str> {
        let sequence = update
            .sequence
            .filter(|s| *s > 0)
            .ok_or("missing sequence")?;
        if update.timestamp > now || now - update.timestamp > MAX_AGE {
            return Err("stale or future depth frame");
        }
        if update.is_snapshot {
            self.bids.clear();
            self.asks.clear();
        } else {
            let prior = self.sequence.ok_or("delta before snapshot")?;
            // Futures permits the first bridged delta to end exactly at the
            // snapshot sequence. It is already represented by the snapshot.
            if sequence == prior {
                return Ok(None);
            }
            if sequence < prior {
                return Err("regressed sequence");
            }
        }
        for (levels, side) in [
            (&update.bids, &mut self.bids),
            (&update.asks, &mut self.asks),
        ] {
            if levels.len() > MAX_LEVELS {
                return Err("depth frame exceeds capacity");
            }
            let mut prices = HashSet::new();
            for level in levels {
                if level.price <= Decimal::ZERO
                    || level.quantity < Decimal::ZERO
                    || (update.is_snapshot && level.quantity.is_zero())
                    || !prices.insert(level.price)
                {
                    return Err("invalid or duplicate depth level");
                }
                if level.quantity.is_zero() {
                    side.remove(&level.price);
                } else {
                    side.insert(level.price, level.quantity);
                }
            }
            if side.len() > MAX_LEVELS {
                return Err("materialized depth exceeds capacity");
            }
        }
        let (Some((bid, _)), Some((ask, _))) =
            (self.bids.last_key_value(), self.asks.first_key_value())
        else {
            return Err("empty depth side");
        };
        if bid >= ask {
            return Err("crossed materialized depth");
        }
        self.sequence = Some(sequence);
        // A buffered advancing delta can have an engine timestamp before
        // the REST snapshot became available. It cannot be observable before
        // the snapshot; preserve causal availability without reviving stale
        // source frames (the independent source-age check above is mandatory).
        update.timestamp = update
            .timestamp
            .max(self.available_at.unwrap_or(update.timestamp));
        self.available_at = Some(update.timestamp);
        update.bids = self
            .bids
            .iter()
            .rev()
            .map(|(price, quantity)| PriceLevel {
                price: *price,
                quantity: *quantity,
            })
            .collect();
        update.asks = self
            .asks
            .iter()
            .map(|(price, quantity)| PriceLevel {
                price: *price,
                quantity: *quantity,
            })
            .collect();
        Ok(Some(update))
    }
}

/// Subscribes to Binance L2 order book updates for `symbols` on `exchange`
/// (`BinanceExchangeKind::Spot` or `::Perpetual`; snapshot + incremental,
/// synchronized and gap-checked by `barter-data` itself) and converts each
/// event into `MarketEvent::Depth` via `depth_converter::convert`.
///
/// Runs until the output channel closes; the connection is supervised
/// (`crate::supervised`), and a replaced connection starts from a fresh
/// snapshot. Blocks the calling thread.
pub fn run(symbols: Vec<String>, exchange: BinanceExchangeKind, tx: UnboundedSender<MarketEvent>) {
    if !symbols.iter().any(|s| split_symbol(s).is_some()) {
        tracing::warn!(
            ?symbols,
            "depth_task: no valid Binance subscriptions derived from symbols"
        );
        return;
    }
    let invalidate_tx = tx.clone();
    let mut attempted = false;
    supervised::run_isolated(
        "depth_task",
        Timings::default(),
        move || {
            // Outer supervisor replaces half-open connections as well as
            // failed connections. Invalidate before attempting recovery.
            if attempted {
                for symbol in &symbols {
                    let _ = invalidate_tx.send(invalidate_book(symbol, exchange));
                }
            }
            attempted = true;
            connect(symbols.clone(), exchange, invalidate_tx.clone())
        },
        move |depth: MarketEvent| {
            if tx.send(depth).is_err() {
                tracing::warn!("depth_task: output channel closed, stopping");
                Flow::Stop
            } else {
                Flow::Continue
            }
        },
    );
}

async fn connect(
    symbols: Vec<String>,
    exchange: BinanceExchangeKind,
    invalidate_tx: UnboundedSender<MarketEvent>,
) -> Option<LocalBoxStream<'static, MarketEvent>> {
    let streams = match exchange {
        BinanceExchangeKind::Spot => {
            let subs = build_subscriptions(&symbols, |base, quote| {
                (
                    BinanceSpot::default(),
                    base,
                    quote,
                    MarketDataInstrumentKind::Spot,
                    OrderBooksL2,
                )
            });
            Streams::<OrderBooksL2>::builder()
                .subscribe(subs)
                .init()
                .await
        }
        BinanceExchangeKind::Perpetual => {
            let subs = build_subscriptions(&symbols, |base, quote| {
                (
                    BinanceFuturesUsd::default(),
                    base,
                    quote,
                    MarketDataInstrumentKind::Perpetual,
                    OrderBooksL2,
                )
            });
            Streams::<OrderBooksL2>::builder()
                .subscribe(subs)
                .init()
                .await
        }
    };
    match streams {
        Ok(streams) => Some({
            let mut books = HashMap::<String, MaterializedBook>::new();
            streams
                .select_all()
                .scan((), move |_, event| {
                    use barter_data::streams::reconnect::Event;
                    let update = match event {
                        Event::Item(Ok(event)) => {
                            let symbol = symbol_of(&event.instrument);
                            let mut update =
                                depth_converter::convert(&symbol, Venue::Binance, &event.kind);
                            update.asset_class = Some(product(exchange));
                            update.source = Some(DepthSource::BinanceBarterFullBook);
                            let result = if symbols.contains(&symbol) {
                                books.entry(symbol).or_default().apply(update, Utc::now())
                            } else {
                                Err("unexpected depth symbol")
                            };
                            match result {
                                Ok(update) => Some(update.map(MarketEvent::Depth)),
                                Err(reason) => {
                                    tracing::warn!(
                                        reason,
                                        "invalid materialized depth; reconnecting"
                                    );
                                    books.clear();
                                    for symbol in &symbols {
                                        let _ =
                                            invalidate_tx.send(invalidate_book(symbol, exchange));
                                    }
                                    None
                                }
                            }
                        }
                        Event::Item(Err(error)) => {
                            tracing::warn!(
                                ?error,
                                "depth stream error; rebuild connection from snapshot"
                            );
                            books.clear();
                            for symbol in &symbols {
                                let _ = invalidate_tx.send(invalidate_book(symbol, exchange));
                            }
                            None
                        }
                        Event::Reconnecting(reconnecting) => {
                            tracing::info!(
                                ?reconnecting,
                                "depth stream reconnecting; rebuild connection from snapshot"
                            );
                            books.clear();
                            for symbol in &symbols {
                                let _ = invalidate_tx.send(invalidate_book(symbol, exchange));
                            }
                            None
                        }
                    };
                    std::future::ready(update)
                })
                .filter_map(std::future::ready)
                .boxed_local()
        }),
        Err(error) => {
            tracing::warn!(
                ?error,
                "depth_task: failed to initialize the OrderBooksL2 stream"
            );
            None
        }
    }
}

fn product(exchange: BinanceExchangeKind) -> AssetClass {
    match exchange {
        BinanceExchangeKind::Spot => AssetClass::Spot,
        BinanceExchangeKind::Perpetual => AssetClass::Perpetual,
    }
}

/// An empty snapshot without an exchange sequence explicitly invalidates
/// only the selected product. It is not a tradable quote.
fn invalidate_book(symbol: &str, exchange: BinanceExchangeKind) -> MarketEvent {
    MarketEvent::Depth(DepthUpdate {
        source: Some(DepthSource::BinanceBarterFullBook),
        asset_class: Some(product(exchange)),
        symbol: symbol.to_string(),
        venue: Venue::Binance,
        bids: Vec::new(),
        asks: Vec::new(),
        sequence: None,
        source_range: None,
        is_snapshot: true,
        timestamp: chrono::Utc::now(),
    })
}

/// Builds one subscription tuple per valid symbol via `make_tuple`,
/// skipping (with a warning) any symbol whose quote currency isn't
/// recognized by `split_symbol`. Shared helper so the Spot/Perpetual
/// branches above don't duplicate this filter-and-log logic.
fn build_subscriptions<T>(symbols: &[String], make_tuple: impl Fn(String, String) -> T) -> Vec<T> {
    symbols
        .iter()
        .filter_map(|symbol| {
            let (base, quote) = match split_symbol(symbol) {
                Some(pair) => pair,
                None => {
                    tracing::warn!(
                        %symbol,
                        "depth_task: skipping symbol with unrecognized quote currency"
                    );
                    return None;
                }
            };
            Some(make_tuple(base, quote))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    use rust_decimal_macros::dec;

    fn frame(seq: u64, snapshot: bool, now: DateTime<Utc>) -> DepthUpdate {
        DepthUpdate {
            source: Some(DepthSource::BinanceBarterFullBook),
            asset_class: Some(AssetClass::Perpetual),
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            bids: vec![
                PriceLevel {
                    price: dec!(99),
                    quantity: dec!(2),
                },
                PriceLevel {
                    price: dec!(98),
                    quantity: dec!(3),
                },
            ],
            asks: vec![
                PriceLevel {
                    price: dec!(101),
                    quantity: dec!(2),
                },
                PriceLevel {
                    price: dec!(102),
                    quantity: dec!(3),
                },
            ],
            sequence: Some(seq),
            source_range: None,
            is_snapshot: snapshot,
            timestamp: now,
        }
    }

    #[test]
    fn real_barter_delta_preserves_unchanged_levels_and_applies_deletions() {
        let now = Utc::now();
        let mut book = MaterializedBook::default();
        let snapshot = book.apply(frame(10, true, now), now).unwrap().unwrap();
        assert!(snapshot.is_snapshot);
        // Barter Futures can deliver an equal-anchor first delta.
        assert!(book.apply(frame(10, false, now), now).unwrap().is_none());
        let mut update = frame(15, false, now);
        update.bids = vec![
            PriceLevel {
                price: dec!(99),
                quantity: Decimal::ZERO,
            },
            PriceLevel {
                price: dec!(97),
                quantity: dec!(4),
            },
        ];
        update.asks.clear();
        let result = book.apply(update, now).unwrap().unwrap();
        assert!(!result.is_snapshot);
        assert_eq!(result.sequence, Some(15));
        assert_eq!(
            result.bids.iter().map(|l| l.price).collect::<Vec<_>>(),
            vec![dec!(98), dec!(97)]
        );
        assert_eq!(result.asks, snapshot.asks);
        assert!(result.bids.iter().all(|l| l.quantity > Decimal::ZERO));
        let mut next = frame(16, false, now);
        next.bids.clear();
        next.asks = vec![PriceLevel {
            price: dec!(101),
            quantity: Decimal::ZERO,
        }];
        let result = book.apply(next, now).unwrap().unwrap();
        assert_eq!(result.asks[0].price, dec!(102));
        assert_eq!(result.bids[0].price, dec!(98));
    }

    #[test]
    fn buffered_advancing_delta_is_causal_but_stale_frames_refuse() {
        let now = Utc::now();
        let mut book = MaterializedBook::default();
        assert!(book.apply(frame(11, false, now), now).is_err());
        book.apply(frame(10, true, now), now).unwrap();
        let result = book
            .apply(frame(11, false, now - TimeDelta::milliseconds(100)), now)
            .unwrap()
            .unwrap();
        assert_eq!(result.timestamp, now);
        assert!(
            book.apply(frame(12, false, now - TimeDelta::seconds(2)), now)
                .is_err()
        );
        assert!(
            book.apply(frame(12, false, now + TimeDelta::milliseconds(1)), now)
                .is_err()
        );
        assert!(book.apply(frame(9, false, now), now).is_err());
    }

    #[test]
    fn malformed_or_crossed_books_refuse_and_cannot_claim_full_book() {
        let now = Utc::now();
        for bad in [
            PriceLevel {
                price: dec!(99),
                quantity: dec!(-1),
            },
            PriceLevel {
                price: dec!(0),
                quantity: dec!(1),
            },
            PriceLevel {
                price: dec!(105),
                quantity: dec!(1),
            },
        ] {
            let mut book = MaterializedBook::default();
            book.apply(frame(10, true, now), now).unwrap();
            let mut update = frame(11, false, now);
            update.bids = vec![bad];
            update.asks.clear();
            assert!(book.apply(update, now).is_err());
        }
        let mut book = MaterializedBook::default();
        book.apply(frame(10, true, now), now).unwrap();
        let mut update = frame(11, false, now);
        update.bids.push(update.bids[0]);
        assert!(book.apply(update, now).is_err());
    }

    #[test]
    fn both_live_subscription_products_mark_invalidation() {
        for (exchange, expected) in [
            (BinanceExchangeKind::Spot, AssetClass::Spot),
            (BinanceExchangeKind::Perpetual, AssetClass::Perpetual),
        ] {
            let MarketEvent::Depth(update) = invalidate_book("BTCUSDT", exchange) else {
                panic!("expected depth invalidation");
            };
            assert_eq!(update.asset_class, Some(expected));
            assert_eq!(update.source, Some(DepthSource::BinanceBarterFullBook));
            assert_eq!(product(exchange), expected);
            assert!(update.is_invalidation());
        }
    }
}
