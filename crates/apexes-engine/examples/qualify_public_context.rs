//! Credential-free smoke of the same public provider and owned strategy
//! caches used by the F04.03 qualifier. Run on an eligible host only:
//! cargo run --locked --release -p apexes-engine --example qualify_public_context
//! No private API, database, account access or order path is constructed.
use apexes_core::{AssetClass, Instrument, MarketDataProvider, MarketEvent, MarketType, Venue};
use apexes_market_data::BinanceMarketDataProvider;
use apexes_strategy::{DepthBookIntegrity, LiveDepthCache, LiveFundingCache};
use chrono::Utc;
use futures::StreamExt;
use rust_decimal::Decimal;
use serde::Serialize;
use std::time::{Duration, Instant};

#[derive(Default, Serialize)]
struct Observation {
    events: u64,
    depth_snapshots: u64,
    depth_deltas: u64,
    depth_invalidations: u64,
    largest_depth_frame: usize,
    synchronized_callbacks: u64,
    mark_events: u64,
    funding_callbacks: u64,
    joint_depth_funding_callbacks: u64,
}

async fn observe(product: AssetClass) -> Result<Observation, &'static str> {
    let spot = product == AssetClass::Spot;
    let i = Instrument::new(
        "BTCUSDT",
        MarketType::Crypto,
        Venue::Binance,
        product,
        Some("BTC".into()),
        Some("USDT".into()),
        if spot {
            Decimal::new(1, 2)
        } else {
            Decimal::new(1, 1)
        },
        if spot {
            Decimal::new(1, 5)
        } else {
            Decimal::new(1, 3)
        },
        Decimal::ONE,
    )
    .map_err(|_| "invalid selected public instrument")?;
    let provider = BinanceMarketDataProvider::new().with_quiet_bars(true);
    let mut depth = LiveDepthCache::default();
    let mut funding = LiveFundingCache::default();
    let mut report = Observation::default();
    if let Ok(result) = tokio::time::timeout(Duration::from_secs(20), async {
        let mut stream = provider
            .subscribe(std::slice::from_ref(&i))
            .await
            .map_err(|_| "public subscription unavailable")?;
        while let Some(event) = stream.next().await {
            if !event.matches_instrument(&i) {
                return Err("unexpected public event scope");
            }
            report.events += 1;
            match &event {
                MarketEvent::Depth(d) => {
                    if d.is_invalidation() {
                        report.depth_invalidations += 1;
                    } else if d.is_snapshot {
                        report.depth_snapshots += 1;
                    } else {
                        report.depth_deltas += 1;
                    }
                    report.largest_depth_frame = report
                        .largest_depth_frame
                        .max(d.bids.len().max(d.asks.len()));
                }
                MarketEvent::MarkPrice(_) => report.mark_events += 1,
                _ => {}
            }
            let decision = Utc::now();
            let book = depth.observe_with_clocks(&event, decision, Utc::now(), Instant::now());
            let mark =
                funding.observe_with_clocks(&event, &i, decision, Utc::now(), Instant::now());
            let synchronized = book.is_some_and(|b| {
                matches!(
                    b.integrity,
                    DepthBookIntegrity::VerifiedRanges | DepthBookIntegrity::Contiguous
                )
            });
            let funding_available = mark.is_some();
            report.synchronized_callbacks += u64::from(synchronized);
            report.funding_callbacks += u64::from(funding_available);
            report.joint_depth_funding_callbacks += u64::from(synchronized && funding_available);
            if (spot && report.synchronized_callbacks > 0)
                || (!spot && report.joint_depth_funding_callbacks > 0)
            {
                break;
            }
            if report.events >= 50_000 {
                break;
            }
        }
        Ok(())
    })
    .await
    {
        result?;
    }
    Ok(report)
}

#[tokio::main]
async fn main() {
    let (spot, usdm) = tokio::join!(observe(AssetClass::Spot), observe(AssetClass::Perpetual));
    let (Ok(spot), Ok(usdm)) = (spot, usdm) else {
        eprintln!("public context scope/subscription refused");
        std::process::exit(1);
    };
    let complete = spot.synchronized_callbacks > 0 && usdm.joint_depth_funding_callbacks > 0;
    println!(
        "{}",
        serde_json::json!({
            "spot": spot, "usdm": usdm, "both_public_contexts_complete": complete,
            "private_account_qualification": false, "trading_authorization": false,
        })
    );
    if !complete {
        std::process::exit(2);
    }
}
