//! Adapter for opt-in mainnet Spot depth. The existing raw synchronizer
//! owns each symbol's snapshot, source ranges, invalidations and reconnects.
//! A terminal capture error must invalidate that symbol on the shared feed.
use crate::{provider::BinanceExchangeKind, raw_depth_capture};
use apexes_core::{AssetClass, DepthSource, MarketEvent};
use chrono::Utc;
use std::{collections::HashSet, future::Future};
use tokio::sync::mpsc;

// The raw synchronizer can publish a snapshot plus up to 4096 buffered
// deltas atomically. Leave room for that batch without changing its limits.
const CAPACITY: usize = 8192;

pub(crate) fn run(symbols: Vec<String>, tx: mpsc::UnboundedSender<MarketEvent>) {
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            tracing::error!(?error, "public Spot depth runtime failed");
            for symbol in symbols {
                let _ = tx.send(spot_invalidation(&symbol, Utc::now()));
            }
            return;
        }
    };
    let mut seen = HashSet::new();
    runtime.block_on(futures::future::join_all(
        symbols
            .into_iter()
            .filter(|symbol| seen.insert(symbol.clone()))
            .map(|symbol| {
                let tx = tx.clone();
                async move {
                    let (capture_tx, rx) = mpsc::channel(CAPACITY);
                    let capture =
                        raw_depth_capture::capture(&symbol, BinanceExchangeKind::Spot, capture_tx);
                    relay(&symbol, capture, rx, tx).await;
                }
            }),
    ));
}

async fn relay(
    symbol: &str,
    capture: impl Future<Output = Result<(), String>>,
    mut rx: mpsc::Receiver<MarketEvent>,
    tx: mpsc::UnboundedSender<MarketEvent>,
) {
    tokio::pin!(capture);
    let mut last_published = None;
    let reason = loop {
        tokio::select! {
            biased;
            _ = tx.closed() => return,
            result = &mut capture => break match result {
                Ok(()) => "capture ended".to_owned(),
                Err(reason) => reason,
            },
            event = rx.recv() => match event {
                Some(MarketEvent::Depth(mut depth)) if depth.symbol == symbol
                    && depth.asset_class.is_none_or(|product| product == AssetClass::Spot)
                    && depth.source.is_none_or(|source| source == DepthSource::BinanceNativeSpotRange) => {
                    depth.asset_class = Some(AssetClass::Spot);
                    depth.source = Some(DepthSource::BinanceNativeSpotRange);
                    if depth.validate_live_source().is_err() { break "invalid native depth source contract".to_owned(); }
                    last_published = Some(depth.timestamp);
                    if tx.send(MarketEvent::Depth(depth)).is_err() {
                        return;
                    }
                }
                Some(_) => break "unexpected capture event or symbol".to_owned(),
                None => break "capture channel ended".to_owned(),
            },
        }
    };
    // Do not drain queued updates after failure: that book is no longer
    // trustworthy. Publish invalidation after any already relayed events.
    tracing::error!(%symbol, %reason, "public Spot depth terminated; invalidating book");
    let now = Utc::now();
    let at = now.max(last_published.unwrap_or(now));
    let _ = tx.send(spot_invalidation(symbol, at));
}

fn spot_invalidation(symbol: &str, at: chrono::DateTime<Utc>) -> MarketEvent {
    let mut event = raw_depth_capture::invalidation(symbol, at);
    if let MarketEvent::Depth(depth) = &mut event {
        depth.asset_class = Some(AssetClass::Spot);
        depth.source = Some(DepthSource::BinanceNativeSpotRange);
    }
    event
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_core::{DepthUpdate, PriceLevel, Venue};
    use rust_decimal_macros::dec;
    use std::time::Duration;
    use tokio::{sync::oneshot, time::timeout};

    #[tokio::test]
    async fn terminal_capture_failure_invalidates_after_forwarded_snapshot() {
        let (source, rx) = mpsc::channel(CAPACITY);
        let (tx, mut output) = mpsc::unbounded_channel();
        let (fail, wait) = oneshot::channel();
        let snapshot = MarketEvent::Depth(DepthUpdate {
            source: None,
            asset_class: None,
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            bids: vec![PriceLevel {
                price: dec!(99),
                quantity: dec!(1),
            }],
            asks: vec![PriceLevel {
                price: dec!(101),
                quantity: dec!(1),
            }],
            sequence: Some(42),
            source_range: None,
            is_snapshot: true,
            timestamp: Utc::now(),
        });
        let mut expected = snapshot.clone();
        if let MarketEvent::Depth(depth) = &mut expected {
            depth.asset_class = Some(AssetClass::Spot);
            depth.source = Some(DepthSource::BinanceNativeSpotRange);
        }
        let capture = async move {
            source.send(snapshot).await.unwrap();
            wait.await.unwrap();
            Err("capture failed".into())
        };
        timeout(Duration::from_secs(2), async {
            tokio::join!(relay("BTCUSDT", capture, rx, tx), async {
                assert_eq!(output.recv().await.unwrap(), expected);
                fail.send(()).unwrap();
                let MarketEvent::Depth(invalidation) = output.recv().await.unwrap() else {
                    panic!("expected depth invalidation");
                };
                assert_eq!(invalidation.symbol, "BTCUSDT");
                assert_eq!(invalidation.asset_class, Some(AssetClass::Spot));
                assert_eq!(
                    invalidation.source,
                    Some(DepthSource::BinanceNativeSpotRange)
                );
                assert!(invalidation.is_invalidation());
                assert!(output.recv().await.is_none());
            });
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn closed_shared_consumer_cancels_pending_capture() {
        let (_source, rx) = mpsc::channel(CAPACITY);
        let (tx, output) = mpsc::unbounded_channel();
        drop(output);
        timeout(
            Duration::from_secs(2),
            relay("BTCUSDT", std::future::pending(), rx, tx),
        )
        .await
        .unwrap();
    }
}
