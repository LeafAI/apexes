//! Prospective exchange event-time funding-rate provenance capture.
use apexes_backtest::{
    BacktestConfig, CostModel, FlatFeeSchedule, InMemoryMarketDataSource, ReplaySpeed, run_backtest,
};
use apexes_core::{
    AssetClass, FundingRateObservation, Instrument, MarkPriceUpdate, MarketEvent, MarketType,
    Venue, registry::Registry,
};
use apexes_strategy::{OrderIntent, Strategy, StrategyContext};
use chrono::{DateTime, NaiveDate, TimeDelta, Utc};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use sha2::Digest;
use std::collections::HashMap;

struct Noop;

impl Strategy for Noop {
    fn on_market_event(
        &mut self,
        _event: &MarketEvent,
        _ctx: &StrategyContext,
    ) -> Vec<OrderIntent> {
        Vec::new()
    }
}

fn at(seconds: i64) -> DateTime<Utc> {
    DateTime::from_timestamp(1_796_515_200 + seconds, 0).unwrap()
}

fn mark(seconds: i64, rate: &str) -> MarketEvent {
    let event_time = at(seconds);
    let next_funding_time = at(14_400);
    let raw = serde_json::json!({
        "stream": "btcusdt@markPrice@1s",
        "data": {
            "e": "markPriceUpdate",
            "E": event_time.timestamp_millis(),
            "s": "BTCUSDT",
            "p": "65012.34",
            "r": rate,
            "T": next_funding_time.timestamp_millis(),
        }
    })
    .to_string();
    MarketEvent::MarkPrice(MarkPriceUpdate {
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        mark_price: dec!(65012.34),
        timestamp: event_time,
        funding: Some(FundingRateObservation {
            rate: rate.parse().unwrap(),
            next_funding_time,
            source_id: "binance-usdm-mark-price-1s".into(),
            source_payload_sha256: format!("{:x}", sha2::Sha256::digest(raw.as_bytes())),
            source_payload: raw,
            received_at: event_time + TimeDelta::milliseconds(50),
        }),
    })
}

#[tokio::test]
async fn unified_loop_retains_rate_changes_and_deduplicates_repeated_stream_events() {
    let events = vec![
        mark(0, "0.00010000"),
        mark(1, "0.00010000"),
        mark(2, "0.00020000"),
    ];
    let instrument = Instrument::new(
        "BTCUSDT",
        MarketType::Crypto,
        Venue::Binance,
        AssetClass::Perpetual,
        Some("BTC".into()),
        Some("USDT".into()),
        dec!(0.01),
        dec!(0.001),
        Decimal::ONE,
    )
    .unwrap();
    let date = NaiveDate::from_ymd_opt(2026, 12, 6).unwrap();
    let config = BacktestConfig {
        instruments: vec![instrument],
        date_range: date..date.succ_opt().unwrap(),
        initial_balances: HashMap::from([("USDT".into(), dec!(1000))]),
        cost_model: CostModel {
            fee_schedule: Box::new(FlatFeeSchedule {
                maker_bps: Decimal::ZERO,
                taker_bps: Decimal::ZERO,
            }),
            funding_rate_bps: None,
        },
        speed: ReplaySpeed::AsFastAsPossible,
        queue_position_factor: Decimal::ZERO,
        risk_free_return: Decimal::ZERO,
        margin_tiers: HashMap::new(),
        market_condition_config: None,
        control: None,
    };
    let report = run_backtest(
        config,
        &Registry::new(),
        &InMemoryMarketDataSource::new(events),
        Noop,
    )
    .await
    .unwrap();
    let funding = report.funding.expect("funding evidence report");
    assert_eq!(funding.rate_observations.len(), 2);
    assert_eq!(funding.rate_observations[0].rate, dec!(0.0001));
    assert_eq!(funding.rate_observations[1].rate, dec!(0.0002));
    assert_eq!(funding.rate_observations[0].event_time, at(0));
    assert_eq!(funding.rate_observations[1].event_time, at(2));
    assert!(funding.rate_observations.iter().all(|observation| {
        observation.event_time < observation.next_funding_time
            && observation.received_at > observation.event_time
    }));
}
