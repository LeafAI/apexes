//! Reproducible sealed historical fixtures; synthetic prices, no external provenance claim.
use apexes_backtest::{
    BacktestConfig, CostModel, EventLatencyPolicy, FlatFeeSchedule, InMemoryMarketDataSource,
    ReplaySpeed,
    benchmark::BenchmarkEvidence,
    execution_performance::SymbolExecutionPerformance,
    exit_attribution::ExitReason,
    funding_attribution::{FundingPriceSource, SymbolFunding},
    historical_dataset::{DatasetDefinition, DatasetStream, StreamKind, seal_dataset},
    leveraged_benchmark::LeveragedBenchmarkPolicy,
    observed_funding::{FundingObservation, ObservedFundingPolicy},
    replay_identity::{ReplayIdentityPolicy, canonical_report_sha256},
    run_backtest,
};
use apexes_core::{
    AssetClass, Bar, BarInterval, DepthUpdate, Instrument, MarketEvent, MarketType, OrderType,
    PriceLevel, Side, TradeEvent, Venue, order::ExitMotive, registry::Registry,
};
use apexes_strategy::{OrderIntent, OrderRouting, Strategy, StrategyContext};
use chrono::{DateTime, TimeDelta, TimeZone, Utc};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use std::collections::HashMap;

fn at(seconds: i64) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 1, 1, 7, 59, 50).unwrap() + TimeDelta::seconds(seconds)
}
fn trade(seconds: i64, price: Decimal) -> MarketEvent {
    MarketEvent::Trade(TradeEvent {
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        price,
        quantity: dec!(10),
        side: None,
        trade_id: Some(format!("fixture-{seconds}")),
        timestamp: at(seconds),
    })
}
fn depth(seconds: i64, price: Decimal) -> MarketEvent {
    MarketEvent::Depth(DepthUpdate {
        source: None,
        asset_class: None,
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        bids: vec![PriceLevel {
            price,
            quantity: dec!(10),
        }],
        asks: vec![PriceLevel {
            price,
            quantity: dec!(10),
        }],
        sequence: Some(seconds as u64 + 1),
        source_range: None,
        is_snapshot: true,
        timestamp: at(seconds),
    })
}
struct RoundTrip(
    Side,
    ExitMotive,
    apexes_strategy::drift_dsl::DriftScriptStrategy,
);
impl Strategy for RoundTrip {
    fn on_market_event(&mut self, event: &MarketEvent, ctx: &StrategyContext) -> Vec<OrderIntent> {
        let costs = ctx.costs.as_ref().expect("frozen simulated fee context");
        // Even at a settlement boundary, a final observed historical rate
        // is not a fixed assumption or a prediction for the next interval.
        assert_eq!(costs.funding_rate_bps(), None);
        assert_eq!(costs.estimate_funding_payment(dec!(1000)), None);
        let observed = ctx.market.unwrap().observed_funding();
        let expected = if ctx.now == at(10) {
            Some((dec!(10), dec!(120), dec!(0.12)))
        } else if ctx.now == at(28810) {
            Some((dec!(-5), dec!(110), dec!(-0.055)))
        } else {
            None
        };
        if let Some((rate, price, payment)) = expected {
            let observed = observed.expect("exact boundary context");
            assert_eq!(observed.boundary, ctx.now);
            assert_eq!(observed.published_at, ctx.now);
            assert_eq!(observed.source_id, "fixture final settlement rates v1");
            assert_eq!(observed.quote_currency, "USDT");
            assert_eq!(observed.rate_bps, rate);
            assert_eq!(observed.settlement_price, price);
            assert_eq!(observed.estimate_payment(Decimal::ONE), Some(payment));
            assert_eq!(observed.estimate_payment(-Decimal::ONE), Some(-payment));
        } else {
            assert!(observed.is_none());
        }
        let marker = self.2.on_market_event(event, ctx);
        assert_eq!(marker.len(), 1);
        assert_eq!(
            marker[0].quantity,
            if expected.is_some() {
                dec!(2)
            } else {
                Decimal::ONE
            }
        );
        let MarketEvent::Trade(t) = event else {
            return vec![];
        };
        let side = if t.timestamp == at(0) {
            self.0
        } else if t.timestamp == at(28811) {
            if self.0 == Side::Buy {
                Side::Sell
            } else {
                Side::Buy
            }
        } else {
            return vec![];
        };
        vec![OrderIntent {
            reduce_only: false,
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            asset_class: AssetClass::Perpetual,
            side,
            order_type: OrderType::Market,
            quantity: Decimal::ONE,
            price: None,
            stop_price: None,
            execution_algo: None,
            routing: OrderRouting::Fixed,
            leverage: Some(dec!(2)),
            margin_mode: None,
        }]
    }

    fn exit_motive(&self, intent: &OrderIntent) -> ExitMotive {
        if intent.side == self.0 {
            ExitMotive::Unknown
        } else {
            self.1
        }
    }
}

async fn replay(
    side: Side,
    missing: bool,
    gap: bool,
    fixed: bool,
    bar_mode: u8,
) -> Result<apexes_backtest::BacktestReport, apexes_core::ApexesError> {
    let boundary_event = if bar_mode == 0 {
        trade(10, dec!(120))
    } else {
        MarketEvent::Bar(Bar {
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            open: dec!(120),
            high: dec!(120),
            low: dec!(120),
            close: dec!(120),
            volume: dec!(10),
            interval: BarInterval::OneSecond,
            open_time: at(if bar_mode == 1 { 10 } else { 9 }),
            close_time: at(if bar_mode == 1 { 28810 } else { 10 }),
        })
    };
    let events = vec![
        trade(-1, dec!(100)),
        depth(0, dec!(100)),
        trade(0, dec!(100)),
        depth(1, dec!(100)),
        boundary_event,
        trade(if gap { 28809 } else { 28810 }, dec!(110)),
        trade(28811, dec!(110)),
        depth(28812, dec!(110)),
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
    let config = BacktestConfig {
        instruments: vec![instrument],
        date_range: at(0).date_naive()..at(0).date_naive().succ_opt().unwrap(),
        initial_balances: HashMap::from([("USDT".into(), dec!(1000))]),
        cost_model: CostModel {
            fee_schedule: Box::new(FlatFeeSchedule {
                maker_bps: dec!(10),
                taker_bps: dec!(10),
            }),
            funding_rate_bps: fixed.then_some(dec!(10)),
        },
        speed: ReplaySpeed::AsFastAsPossible,
        queue_position_factor: Decimal::ZERO,
        risk_free_return: Decimal::ZERO,
        margin_tiers: HashMap::new(),
        market_condition_config: None,
        control: None,
    };
    let registry = Registry::new();
    registry
        .register::<_, ()>(
            (),
            LeveragedBenchmarkPolicy {
                symbol: "BTCUSDT".into(),
                leverage: dec!(2),
                max_end_age_ms: 1000,
                entry_cost_bps: Decimal::ZERO,
                exit_cost_bps: Decimal::ZERO,
                holding_cost_bps_per_day: Decimal::ZERO,
            },
        )
        .unwrap();
    let manifest = seal_dataset(
        DatasetDefinition {
            dataset_id: "funding-fixture".into(),
            version: "v1".into(),
            source_id: "synthetic unit-price historical fixture".into(),
            start_day: at(0).date_naive(),
            end_day_exclusive: at(0).date_naive().succ_opt().unwrap(),
            streams: [StreamKind::Trade, StreamKind::Depth]
                .into_iter()
                .chain((bar_mode != 0).then_some(StreamKind::Bar))
                .map(|kind| DatasetStream {
                    symbol: "BTCUSDT".into(),
                    venue: Venue::Binance,
                    kind,
                })
                .collect(),
        },
        &events,
    )
    .unwrap();
    registry.register::<_, ()>((), manifest).unwrap();
    registry
        .register::<_, ()>(
            (),
            ReplayIdentityPolicy {
                namespace: uuid::Uuid::from_u128(3505),
            },
        )
        .unwrap();
    registry
        .register::<_, ()>((), EventLatencyPolicy { delay_ms: 1 })
        .unwrap();
    let observation = |seconds, rate_bps, settlement_price| FundingObservation {
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        boundary: at(seconds),
        published_at: at(seconds),
        rate_bps,
        settlement_price,
    };
    let observations = if missing {
        vec![observation(10, dec!(10), dec!(120))]
    } else {
        vec![
            observation(10, dec!(10), dec!(120)),
            observation(28810, dec!(-5), dec!(110)),
        ]
    };
    registry
        .register::<_, ()>(
            (),
            ObservedFundingPolicy {
                source_id: "fixture final settlement rates v1".into(),
                observations,
            },
        )
        .unwrap();
    run_backtest(
        config,
        &registry,
        &InMemoryMarketDataSource::new(events),
        RoundTrip(
            side,
            if side == Side::Buy {
                ExitMotive::StopLoss
            } else {
                ExitMotive::TakeProfit
            },
            apexes_strategy::drift_dsl::DriftScriptStrategy::from_file(
                &std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                    .join("tests/fixtures/observed_funding_context.drift"),
            )
            .unwrap(),
        ),
    )
    .await
}

#[test]
fn observed_rates_reconcile_actual_cash_and_fee_adjusted_realized_pnl() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _guard = runtime.enter();
    futures::executor::block_on(async {
        // The deliberately cross-paired motives prove they come from the
        // strategy declaration, not from whether the close made or lost money.
        for (side, net, final_equity, motive, realized) in [
            (
                Side::Buy,
                dec!(-0.065),
                dec!(1009.725),
                ExitMotive::StopLoss,
                dec!(9.79),
            ),
            (
                Side::Sell,
                dec!(0.065),
                dec!(989.855),
                ExitMotive::TakeProfit,
                dec!(-10.21),
            ),
        ] {
            let report = replay(side, false, false, false, 0).await.unwrap();
            let repeated = replay(side, false, false, false, 0).await.unwrap();
            let report_digest = canonical_report_sha256(&report).unwrap();
            assert_eq!(report_digest, canonical_report_sha256(&repeated).unwrap());
            let encoded = serde_json::to_vec(&report).unwrap();
            let restored: apexes_backtest::BacktestReport =
                serde_json::from_slice(&encoded).unwrap();
            assert_eq!(report_digest, canonical_report_sha256(&restored).unwrap());
            assert_eq!(report.trades.len(), 2);
            let Some(BenchmarkEvidence::LeveragedAvailable { comparison, .. }) = &report.benchmark
            else {
                panic!(
                    "expected reconciled leveraged comparison: {:?}",
                    report.benchmark
                );
            };
            assert_eq!(comparison.final_strategy_equity, final_equity);
            assert_eq!(comparison.final_benchmark_equity, dec!(1200));
            let execution = report.execution_performance.as_ref().unwrap();
            let SymbolExecutionPerformance::Available(execution) = &execution.per_symbol["BTCUSDT"]
            else {
                panic!("unavailable execution performance");
            };
            let exits = execution.exit_attribution.as_ref().unwrap();
            assert_eq!(exits.closes.len(), 1);
            assert_eq!(exits.closes[0].reason, ExitReason::Strategy);
            assert_eq!(exits.closes[0].motive, motive);
            assert_eq!(exits.closes[0].net_realized, realized);
            assert_eq!(exits.by_motive[&motive].net_realized, realized);
            assert_eq!(
                exits.by_reason[&ExitReason::Strategy].net_realized,
                realized
            );
            let funding = report.funding.as_ref().unwrap();
            assert_eq!(funding.rate_bps, None);
            assert_eq!(funding.settlements.len(), 2);
            assert_eq!(funding.observed_settlement_passes, 2);
            assert!(funding.observed_policy.is_some());
            assert!(
                funding
                    .settlements
                    .iter()
                    .all(|s| s.boundary == s.observed_at
                        && s.movement.price_source == FundingPriceSource::ObservedSettlement)
            );
            let SymbolFunding::Available(totals) = &funding.per_symbol["BTCUSDT"] else {
                panic!("unavailable funding")
            };
            assert_eq!(totals.net_funding, net);
            let (income, expenses) = if side == Side::Buy {
                (dec!(0.055), dec!(0.12))
            } else {
                (dec!(0.12), dec!(0.055))
            };
            assert_eq!((totals.income, totals.expenses), (income, expenses));
            assert_eq!(report.equity_curve.last().unwrap().1, final_equity);
            assert_eq!(
                totals.net_realized_plus_funding,
                Some(final_equity - dec!(1000))
            );
            let encoded = serde_json::to_string(funding).unwrap();
            assert_eq!(
                serde_json::from_str::<apexes_backtest::funding_attribution::FundingReport>(
                    &encoded
                )
                .unwrap(),
                *funding
            );
        }
    });
}

#[test]
fn missing_rate_gap_and_conflicting_fixed_rate_are_rejected() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _guard = runtime.enter();
    futures::executor::block_on(async {
        assert!(
            replay(Side::Buy, true, false, false, 0)
                .await
                .unwrap_err()
                .to_string()
                .contains("missing boundary observation")
        );
        assert!(
            replay(Side::Buy, false, true, false, 0)
                .await
                .unwrap_err()
                .to_string()
                .contains("boundary")
        );
        assert!(
            replay(Side::Buy, false, false, true, 0)
                .await
                .unwrap_err()
                .to_string()
                .contains("no fixed funding rate")
        );
    });
}

#[test]
fn bar_close_not_open_time_determines_observed_boundary_coverage() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _guard = runtime.enter();
    futures::executor::block_on(async {
        let error = replay(Side::Buy, false, false, false, 1).await.unwrap_err();
        assert!(error.to_string().contains("boundary"), "{error}");
        let report = replay(Side::Buy, false, false, false, 2).await.unwrap();
        let funding = report.funding.unwrap();
        assert_eq!(funding.settlements.len(), 2);
        assert_eq!(funding.settlements[0].boundary, at(10));
        assert_eq!(funding.settlements[0].observed_at, at(10));
        assert_eq!(funding.settlements[0].movement.balance_delta, dec!(-0.12));
    });
}
