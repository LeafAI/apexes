//! F03.05: sealed replay qualification of fixed-unit leveraged references.
use apexes_backtest::{
    BacktestConfig, BacktestReport, CostModel, FlatFeeSchedule, InMemoryMarketDataSource,
    ReplaySpeed,
    benchmark::{BenchmarkEvidence, BenchmarkPolicy},
    historical_dataset::{DatasetDefinition, DatasetStream, StreamKind, seal_dataset},
    leveraged_benchmark::{
        LeveragedBenchmarkMethod, LeveragedBenchmarkPolicy, LeveragedComparison,
    },
    run_backtest,
};
use apexes_core::{
    AssetClass, Instrument, MarketEvent, MarketType, TradeEvent, Venue, registry::Registry,
};
use apexes_strategy::{OrderIntent, Strategy, StrategyContext};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use std::collections::HashMap;

fn at(ms: i64) -> DateTime<Utc> {
    DateTime::from_timestamp_millis(1_767_225_600_000 + ms).unwrap()
}
fn config() -> BacktestConfig {
    BacktestConfig {
        instruments: vec![
            Instrument::new(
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
            .unwrap(),
        ],
        date_range: at(0).date_naive()..at(0).date_naive().succ_opt().unwrap(),
        initial_balances: HashMap::from([("USDT".into(), dec!(1000))]),
        cost_model: CostModel {
            fee_schedule: Box::new(FlatFeeSchedule {
                maker_bps: dec!(10),
                taker_bps: dec!(10),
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
fn policy() -> LeveragedBenchmarkPolicy {
    LeveragedBenchmarkPolicy {
        symbol: "BTCUSDT".into(),
        leverage: dec!(2),
        max_end_age_ms: 1000,
        entry_cost_bps: dec!(10),
        exit_cost_bps: dec!(20),
        holding_cost_bps_per_day: dec!(5),
    }
}
fn events(prices: &[Decimal]) -> Vec<MarketEvent> {
    prices
        .iter()
        .enumerate()
        .map(|(n, price)| {
            MarketEvent::Trade(TradeEvent {
                symbol: "BTCUSDT".into(),
                venue: Venue::Binance,
                price: *price,
                quantity: Decimal::ONE,
                side: None,
                trade_id: None,
                timestamp: at(n as i64 * 3_600_000),
            })
        })
        .collect()
}
struct Idle;
impl Strategy for Idle {
    fn on_market_event(&mut self, _: &MarketEvent, _: &StrategyContext) -> Vec<OrderIntent> {
        vec![]
    }
}
fn registry(config: &BacktestConfig, events: &[MarketEvent], verified: bool) -> Registry {
    let registry = Registry::new();
    if verified {
        let manifest = seal_dataset(
            DatasetDefinition {
                dataset_id: "leveraged-fixture".into(),
                version: "v1".into(),
                source_id: "synthetic".into(),
                start_day: config.date_range.start,
                end_day_exclusive: config.date_range.end,
                streams: [StreamKind::Trade, StreamKind::Depth]
                    .into_iter()
                    .filter(|kind| {
                        *kind == StreamKind::Trade
                            || events.iter().any(|e| matches!(e, MarketEvent::Depth(_)))
                    })
                    .map(|kind| DatasetStream {
                        symbol: "BTCUSDT".into(),
                        venue: Venue::Binance,
                        kind,
                    })
                    .collect(),
            },
            events,
        )
        .unwrap();
        registry.register::<_, ()>((), manifest).unwrap();
    }
    registry
}
async fn evaluate(
    config: BacktestConfig,
    events: Vec<MarketEvent>,
    policy: LeveragedBenchmarkPolicy,
    verified: bool,
) -> BenchmarkEvidence {
    let registry = registry(&config, &events, verified);
    registry.register::<_, ()>((), policy).unwrap();
    run_backtest(
        config,
        &registry,
        InMemoryMarketDataSource::new(events),
        Idle,
    )
    .await
    .unwrap()
    .benchmark
    .unwrap()
}
fn available(evidence: &BenchmarkEvidence) -> &LeveragedComparison {
    match evidence {
        BenchmarkEvidence::LeveragedAvailable { comparison, .. } => comparison,
        other => panic!("expected leveraged comparison: {other:?}"),
    }
}
fn unavailable(evidence: BenchmarkEvidence, fragment: &str) {
    assert!(
        matches!(evidence, BenchmarkEvidence::LeveragedUnavailable { reason, .. } if reason.contains(fragment))
    );
}
#[tokio::test]
async fn fixed_units_costs_and_unleveraged_return_are_explicit() {
    let p = LeveragedBenchmarkPolicy {
        holding_cost_bps_per_day: Decimal::ZERO,
        ..policy()
    };
    let evidence = evaluate(
        config(),
        events(&[dec!(100), dec!(110), dec!(121)]),
        p,
        true,
    )
    .await;
    let c = available(&evidence);
    assert_eq!(
        c.method,
        LeveragedBenchmarkMethod::FixedUnitLinearBuyAndHold
    );
    assert_eq!(c.units, dec!(20));
    assert_eq!(c.opening_notional, dec!(2000));
    assert_eq!(c.gross_pnl, dec!(420));
    assert_eq!(c.entry_cost, dec!(2));
    assert_eq!(c.exit_cost, dec!(4.84));
    assert_eq!(c.final_benchmark_equity, dec!(1413.16));
    assert_eq!(c.benchmark_return, dec!(0.41316));
    assert_eq!(c.unleveraged_price_return, dec!(0.21));
    assert_eq!(c.strategy_return, Decimal::ZERO);
    assert_eq!(c.excess_vs_benchmark, dec!(-0.41316));
    let encoded = serde_json::to_string(&evidence).unwrap();
    assert_eq!(
        serde_json::from_str::<BenchmarkEvidence>(&encoded).unwrap(),
        evidence
    );
}
#[tokio::test]
async fn holding_cost_uses_elapsed_time_and_opening_notional() {
    let evidence = evaluate(
        config(),
        events(&[dec!(100), dec!(100), dec!(100)]),
        policy(),
        true,
    )
    .await;
    let c = available(&evidence);
    assert_eq!(
        c.holding_cost,
        dec!(2000)
            .checked_mul(dec!(5))
            .unwrap()
            .checked_mul(dec!(7200000))
            .unwrap()
            .checked_div(dec!(864000000000))
            .unwrap()
    );
    assert_eq!(
        c.final_benchmark_equity,
        dec!(1000) - c.entry_cost - c.exit_cost - c.holding_cost
    );
}
#[tokio::test]
async fn fails_closed_for_unverified_replay_and_path_insolvency() {
    unavailable(
        evaluate(config(), events(&[dec!(100), dec!(110)]), policy(), false).await,
        "verified",
    );
    unavailable(
        evaluate(
            config(),
            events(&[dec!(100), dec!(40), dec!(120)]),
            policy(),
            true,
        )
        .await,
        "exhausted",
    );
}
#[tokio::test]
async fn invalid_policy_and_overflow_are_unavailable() {
    for p in [
        LeveragedBenchmarkPolicy {
            leverage: Decimal::ZERO,
            ..policy()
        },
        LeveragedBenchmarkPolicy {
            entry_cost_bps: dec!(-1),
            ..policy()
        },
        LeveragedBenchmarkPolicy {
            leverage: Decimal::MAX,
            ..policy()
        },
    ] {
        let evidence = evaluate(config(), events(&[dec!(100), dec!(110)]), p, true).await;
        assert!(matches!(
            evidence,
            BenchmarkEvidence::LeveragedUnavailable { .. }
        ));
    }
}
#[tokio::test]
async fn policy_is_opt_in_and_conflicts_with_legacy_policy() {
    let config = config();
    let events = events(&[dec!(100), dec!(110)]);
    let registry = registry(&config, &events, true);
    let report: BacktestReport = run_backtest(
        config,
        &registry,
        InMemoryMarketDataSource::new(events.clone()),
        Idle,
    )
    .await
    .unwrap();
    assert!(report.benchmark.is_none());
    registry.register::<_, ()>((), policy()).unwrap();
    registry
        .register::<_, ()>(
            (),
            BenchmarkPolicy {
                symbol: "BTCUSDT".into(),
                max_end_age_ms: 1000,
            },
        )
        .unwrap();
    assert!(
        run_backtest(
            super_config(),
            &registry,
            InMemoryMarketDataSource::new(events),
            Idle
        )
        .await
        .is_err()
    );
}
fn super_config() -> BacktestConfig {
    config()
}

#[tokio::test]
async fn nonzero_cost_must_not_silently_round_to_zero() {
    let p = LeveragedBenchmarkPolicy {
        entry_cost_bps: dec!(0.0000000000000000000000000001),
        ..policy()
    };
    unavailable(
        evaluate(config(), events(&[dec!(100), dec!(110)]), p, true).await,
        "precision",
    );
}

fn depth(ms: i64) -> MarketEvent {
    use apexes_core::{DepthUpdate, PriceLevel};
    MarketEvent::Depth(DepthUpdate {
        source: None,
        asset_class: None,
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        timestamp: at(ms),
        bids: vec![PriceLevel {
            price: dec!(99),
            quantity: dec!(100),
        }],
        asks: vec![PriceLevel {
            price: dec!(100),
            quantity: dec!(100),
        }],
        sequence: Some(1),
        is_snapshot: true,
        source_range: None,
    })
}
struct BuyLeveraged;
impl Strategy for BuyLeveraged {
    fn on_market_event(&mut self, event: &MarketEvent, _: &StrategyContext) -> Vec<OrderIntent> {
        use apexes_core::{MarginMode, OrderType, Side};
        use apexes_strategy::OrderRouting;
        if !matches!(event, MarketEvent::Depth(_)) {
            return vec![];
        }
        vec![OrderIntent {
            reduce_only: false,
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            asset_class: AssetClass::Perpetual,
            side: Side::Buy,
            order_type: OrderType::Market,
            quantity: dec!(2),
            price: None,
            stop_price: None,
            execution_algo: None,
            routing: OrderRouting::Fixed,
            leverage: Some(dec!(2)),
            margin_mode: Some(MarginMode::Isolated),
        }]
    }
}
#[tokio::test]
async fn open_leveraged_equity_missing_margin_and_unrealized_pnl_fails_closed() {
    let config = config();
    let trades = events(&[dec!(100), dec!(110)]);
    let events = vec![trades[0].clone(), depth(0), trades[1].clone()];
    let registry = registry(&config, &events, true);
    registry.register::<_, ()>((), policy()).unwrap();
    let report = run_backtest(
        config,
        &registry,
        InMemoryMarketDataSource::new(events),
        BuyLeveraged,
    )
    .await
    .unwrap();
    assert_eq!(report.trades.len(), 1);
    assert_eq!(report.equity_curve.last().unwrap().1, dec!(899.8));
    unavailable(report.benchmark.unwrap(), "does not reconcile");
}
#[tokio::test]
async fn stale_final_trade_and_missing_first_trade_are_unavailable() {
    let trades = events(&[dec!(100)]);
    unavailable(
        evaluate(
            config(),
            vec![trades[0].clone(), depth(2000)],
            policy(),
            true,
        )
        .await,
        "stale",
    );
    unavailable(
        evaluate(config(), vec![depth(0), trades[0].clone()], policy(), true).await,
        "first-event",
    );
}
#[tokio::test]
async fn unit_precision_and_unsupported_contracts_fail_closed() {
    unavailable(
        evaluate(
            BacktestConfig {
                initial_balances: HashMap::from([(
                    "USDT".into(),
                    dec!(0.0000000000000000000000000001),
                )]),
                ..config()
            },
            events(&[dec!(100), dec!(110)]),
            policy(),
            true,
        )
        .await,
        "precision",
    );
    let original = config();
    let instrument = Instrument {
        multiplier: dec!(10),
        ..original.instruments[0].clone()
    };
    let config = BacktestConfig {
        instruments: vec![instrument],
        ..original
    };
    unavailable(
        evaluate(config, events(&[dec!(100), dec!(110)]), policy(), true).await,
        "unit-multiplier",
    );
}

struct RoundTrip;
impl Strategy for RoundTrip {
    fn on_market_event(
        &mut self,
        event: &MarketEvent,
        context: &StrategyContext,
    ) -> Vec<OrderIntent> {
        BuyLeveraged
            .on_market_event(event, context)
            .into_iter()
            .map(|intent| OrderIntent {
                side: if matches!(event, MarketEvent::Depth(d) if d.timestamp > at(0)) {
                    apexes_core::Side::Sell
                } else {
                    apexes_core::Side::Buy
                },
                ..intent
            })
            .collect()
    }
}
#[tokio::test]
async fn closed_leveraged_execution_includes_both_fees() {
    let config = config();
    let trades = events(&[dec!(100), dec!(110)]);
    let events = vec![
        trades[0].clone(),
        depth(0),
        trades[1].clone(),
        depth(3_600_000),
    ];
    let registry = registry(&config, &events, true);
    registry.register::<_, ()>((), policy()).unwrap();
    let report = run_backtest(
        config,
        &registry,
        InMemoryMarketDataSource::new(events),
        RoundTrip,
    )
    .await
    .unwrap();
    assert_eq!(report.trades.len(), 2);
    let c = available(report.benchmark.as_ref().unwrap());
    assert_eq!(c.final_strategy_equity, dec!(997.602));
    assert_eq!(c.strategy_return, dec!(-0.002398));
}

#[tokio::test]
async fn holding_charge_exhaustion_at_depth_cannot_be_hidden_by_later_recovery() {
    let trades = events(&[dec!(100), dec!(200)]);
    let MarketEvent::Trade(last) = &trades[1] else {
        unreachable!()
    };
    let events = vec![
        trades[0].clone(),
        depth(43_200_000),
        MarketEvent::Trade(TradeEvent {
            timestamp: at(46_800_000),
            ..last.clone()
        }),
    ];
    let p = LeveragedBenchmarkPolicy {
        entry_cost_bps: Decimal::ZERO,
        exit_cost_bps: Decimal::ZERO,
        holding_cost_bps_per_day: dec!(10000),
        ..policy()
    };
    unavailable(evaluate(config(), events, p, true).await, "exhausted");
}
#[tokio::test]
async fn intermediate_collateral_does_not_pay_terminal_exit_cost() {
    let p = LeveragedBenchmarkPolicy {
        entry_cost_bps: Decimal::ZERO,
        exit_cost_bps: dec!(100),
        holding_cost_bps_per_day: Decimal::ZERO,
        ..policy()
    };
    let evidence = evaluate(
        config(),
        events(&[dec!(100), dec!(50.1), dec!(100)]),
        p,
        true,
    )
    .await;
    assert_eq!(available(&evidence).final_benchmark_equity, dec!(980));
}
#[tokio::test]
async fn nonzero_gross_pnl_must_not_silently_round_to_zero() {
    let config = BacktestConfig {
        initial_balances: HashMap::from([("USDT".into(), dec!(0.0000000000000000000000000001))]),
        ..config()
    };
    let p = LeveragedBenchmarkPolicy {
        leverage: Decimal::ONE,
        entry_cost_bps: Decimal::ZERO,
        exit_cost_bps: Decimal::ZERO,
        holding_cost_bps_per_day: Decimal::ZERO,
        ..policy()
    };
    unavailable(
        evaluate(config, events(&[dec!(1), dec!(1.1)]), p, true).await,
        "precision",
    );
}

#[tokio::test]
async fn nonzero_cost_must_change_reference_equity() {
    let config = BacktestConfig {
        initial_balances: HashMap::from([("USDT".into(), Decimal::MAX)]),
        ..config()
    };
    let p = LeveragedBenchmarkPolicy {
        leverage: Decimal::ONE,
        entry_cost_bps: dec!(0.0000000000000000000000000001),
        exit_cost_bps: Decimal::ZERO,
        holding_cost_bps_per_day: Decimal::ZERO,
        ..policy()
    };
    unavailable(
        evaluate(config, events(&[dec!(1), dec!(1)]), p, true).await,
        "precision",
    );
}

#[tokio::test]
async fn independent_fixed_unit_gain_and_loss_examples_reconcile() {
    // Hand-calculated results from initial cash 1000 and entry price 100.
    // No holding charge: fixed units, opening fee 10 bps, closing fee 20 bps.
    for (leverage, price, units, pnl, entry, exit, equity) in [
        (
            dec!(1),
            dec!(120),
            dec!(10),
            dec!(200),
            dec!(1),
            dec!(2.4),
            dec!(1196.6),
        ),
        (
            dec!(2),
            dec!(80),
            dec!(20),
            dec!(-400),
            dec!(2),
            dec!(3.2),
            dec!(594.8),
        ),
        (
            dec!(3),
            dec!(110),
            dec!(30),
            dec!(300),
            dec!(3),
            dec!(6.6),
            dec!(1290.4),
        ),
    ] {
        let evidence = evaluate(
            config(),
            events(&[dec!(100), price]),
            LeveragedBenchmarkPolicy {
                leverage,
                holding_cost_bps_per_day: Decimal::ZERO,
                ..policy()
            },
            true,
        )
        .await;
        let c = available(&evidence);
        assert_eq!(
            (
                c.units,
                c.gross_pnl,
                c.entry_cost,
                c.exit_cost,
                c.final_benchmark_equity
            ),
            (units, pnl, entry, exit, equity)
        );
        assert_eq!(c.final_strategy_equity, dec!(1000));
        assert_eq!(c.excess_vs_benchmark, (dec!(1000) - equity) / dec!(1000));
    }
}

#[tokio::test]
async fn independent_half_day_and_full_day_holding_charges() {
    for (elapsed, expected_charge, expected_equity) in [
        (43_200_000, dec!(0.5), dec!(993.5)),
        (86_400_000, dec!(1), dec!(993)),
    ] {
        let mut input = events(&[dec!(100), dec!(100)]);
        let MarketEvent::Trade(last) = &mut input[1] else {
            unreachable!()
        };
        last.timestamp = at(elapsed);
        let mut cfg = config();
        cfg.date_range.end = cfg.date_range.end.succ_opt().unwrap();
        let evidence = evaluate(cfg, input, policy(), true).await;
        let c = available(&evidence);
        assert_eq!(c.holding_cost, expected_charge);
        assert_eq!(c.final_benchmark_equity, expected_equity);
        assert_eq!(c.gross_pnl, Decimal::ZERO);
    }
}

#[tokio::test]
async fn final_reference_freshness_includes_exact_boundary_only() {
    let first = events(&[dec!(100)]).remove(0);
    let p = LeveragedBenchmarkPolicy {
        holding_cost_bps_per_day: Decimal::ZERO,
        ..policy()
    };
    let boundary = evaluate(config(), vec![first.clone(), depth(1000)], p.clone(), true).await;
    let c = available(&boundary);
    assert_eq!(c.last_reference_at, at(0));
    assert_eq!(c.end_at, at(1000));
    assert_eq!(c.final_benchmark_equity, dec!(994));
    unavailable(
        evaluate(config(), vec![first, depth(1001)], p, true).await,
        "stale",
    );
}

#[tokio::test]
async fn fixed_unit_reference_refuses_zero_collateral_even_if_price_recovers() {
    let p = LeveragedBenchmarkPolicy {
        entry_cost_bps: Decimal::ZERO,
        exit_cost_bps: Decimal::ZERO,
        holding_cost_bps_per_day: Decimal::ZERO,
        ..policy()
    };
    let solvent = evaluate(
        config(),
        events(&[dec!(100), dec!(50.01), dec!(100)]),
        p.clone(),
        true,
    )
    .await;
    assert_eq!(available(&solvent).final_benchmark_equity, dec!(1000));
    let exhausted = evaluate(config(), events(&[dec!(100), dec!(50), dec!(100)]), p, true).await;
    unavailable(exhausted, "collateral exhausted");
}
