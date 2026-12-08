//! Exercise explicit contract intents through the real Drift interpreter,
//! risk checker, simulated execution, and fill accounting. No exchange.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

use apexes_backtest::{
    BacktestConfig, BacktestReport, CostModel, EventLatencyPolicy, FlatFeeSchedule,
    InMemoryMarketDataSource, ReplaySpeed, run_backtest,
};
use apexes_core::{
    AssetClass, DepthUpdate, Instrument, MarginMode, MarketEvent, MarketType, PriceLevel, Side,
    TradeEvent, Venue, registry::Registry,
};
use apexes_risk::{CompositeRiskChecker, LimitChecker, RiskLimits};
use apexes_strategy::drift_dsl::DriftScriptStrategy;
use chrono::{Duration, TimeZone, Utc};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;

fn fixture() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../apexes-strategy/tests/fixtures/futures_explicit_terms.drift")
}

fn config(balance: Decimal, asset: AssetClass) -> BacktestConfig {
    let instrument = Instrument::new(
        "BTCUSDT",
        MarketType::Crypto,
        Venue::Binance,
        asset,
        Some("BTC".into()),
        Some("USDT".into()),
        dec!(0.01),
        dec!(0.001),
        Decimal::ONE,
    )
    .unwrap();
    BacktestConfig {
        instruments: vec![instrument],
        date_range: chrono::NaiveDate::from_ymd_opt(2026, 1, 1).unwrap()
            ..chrono::NaiveDate::from_ymd_opt(2026, 1, 2).unwrap(),
        initial_balances: HashMap::from([("USDT".into(), balance)]),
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
    }
}

fn events() -> Vec<MarketEvent> {
    let time = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();
    let depth = |offset, seq| {
        MarketEvent::Depth(DepthUpdate {
            source: None,
            asset_class: None,
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            bids: vec![PriceLevel {
                price: dec!(99),
                quantity: dec!(100),
            }],
            asks: vec![PriceLevel {
                price: dec!(100),
                quantity: dec!(100),
            }],
            sequence: Some(seq),
            source_range: None,
            is_snapshot: true,
            timestamp: time + Duration::milliseconds(offset),
        })
    };
    vec![
        depth(0, 1),
        MarketEvent::Trade(TradeEvent {
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            price: dec!(100),
            quantity: dec!(1),
            side: Some(Side::Buy),
            trade_id: Some("fixture:1".into()),
            timestamp: time + Duration::milliseconds(1000),
        }),
        depth(1500, 2),
        depth(2000, 3),
    ]
}

fn run(
    balance: Decimal,
    asset: AssetClass,
    fields: &[(&str, Decimal)],
    max_notional: Option<Decimal>,
    delayed: bool,
) -> BacktestReport {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _guard = runtime.enter();
    let strategy = DriftScriptStrategy::from_file_with_params(
        &fixture(),
        fields.iter().map(|(k, v)| ((*k).to_owned(), *v)).collect(),
    )
    .unwrap();
    let registry = Registry::new();
    registry
        .register::<Arc<CompositeRiskChecker>, ()>(
            (),
            Arc::new(CompositeRiskChecker::new().with_pre_trade_check(Box::new(
                LimitChecker::new(RiskLimits {
                    max_order_notional: max_notional,
                    ..Default::default()
                }),
            ))),
        )
        .unwrap();
    if delayed {
        registry
            .register::<EventLatencyPolicy, ()>((), EventLatencyPolicy { delay_ms: 500 })
            .unwrap();
    }
    futures::executor::block_on(run_backtest(
        config(balance, asset),
        &registry,
        InMemoryMarketDataSource::new(events()),
        strategy,
    ))
    .unwrap()
}

#[test]
fn drift_long_and_short_keep_terms_through_delayed_execution() {
    for (short, side, price) in [
        (dec!(0), Side::Buy, dec!(100)),
        (dec!(1), Side::Sell, dec!(99)),
    ] {
        let report = run(
            dec!(60),
            AssetClass::Perpetual,
            &[("short", short)],
            None,
            true,
        );
        assert_eq!(
            report.trades.len(),
            1,
            "contract order must fill: {:?}",
            report.trades
        );
        let fill = &report.trades[0];
        assert_eq!(fill.side, side);
        assert_eq!(fill.price, price);
        assert_eq!(fill.quantity, dec!(1));
        assert_eq!(fill.leverage, Some(dec!(2)));
        assert_eq!(fill.margin_mode, Some(MarginMode::Isolated));
    }
}

#[test]
fn explicit_cross_mode_reaches_simulated_fill() {
    let report = run(
        dec!(60),
        AssetClass::Perpetual,
        &[("cross", dec!(1))],
        None,
        true,
    );
    assert_eq!(report.trades.len(), 1);
    assert_eq!(report.trades[0].margin_mode, Some(MarginMode::Cross));
}

#[test]
fn explicit_leverage_does_not_bypass_capital_or_notional_limits() {
    let report = run(dec!(10), AssetClass::Perpetual, &[], None, true);
    assert!(report.trades.is_empty());
    let report = run(dec!(100), AssetClass::Perpetual, &[], Some(dec!(50)), true);
    assert!(report.trades.is_empty());
}

#[test]
fn malformed_or_unsupported_protection_never_reaches_simulated_execution() {
    for fields in [
        vec![("reduce_only", dec!(1))],
        vec![("leverage", dec!(2.5))],
        vec![("omit_margin", dec!(1))],
    ] {
        let report = run(dec!(100), AssetClass::Perpetual, &fields, None, true);
        assert!(report.trades.is_empty());
    }
}
