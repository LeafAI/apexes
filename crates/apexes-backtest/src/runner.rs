use crate::clock::{BacktestClock, ReplaySpeed};
use crate::cost_model::CostModel;
use crate::market_data_source::HistoricalMarketDataSource;
use crate::matching_engine::MatchingEngine;
use crate::order_executor_adapter::{
    BacktestLiquidationPolicy, MatchingEngineOrderExecutor, NeverFillSupplementalFillSource,
};
use crate::report::BacktestReport;
use crate::unified_loop::{UnifiedLoopConfig, run_unified_event_loop_with_attribution};
use apexes_core::registry::Registry;
use apexes_core::{ApexesError, Instrument};
use apexes_ems::Ems;
use apexes_risk::CompositeRiskChecker;
use apexes_strategy::{MarginTierTable, OrderExecutor, Strategy, VenueScorer};
use chrono::NaiveDate;
use rust_decimal::Decimal;
use std::collections::HashMap;
use std::ops::Range;
use std::sync::{Arc, Mutex};

/// Configuration for a single backtest run (design spec §8).
pub struct BacktestConfig {
    pub instruments: Vec<Instrument>,
    /// Informational / for-caller-use only: `run_backtest` itself never
    /// reads this field -- event selection is entirely the
    /// `HistoricalMarketDataSource`'s responsibility. Kept on the config
    /// so a caller can, for example, construct a
    /// `StorageMarketDataSource` using the same range, and for future
    /// use (e.g. runner-side event filtering).
    pub date_range: Range<NaiveDate>,
    /// Required -- no implicit default (design spec §8).
    pub initial_balances: HashMap<String, Decimal>,
    pub cost_model: CostModel,
    pub speed: ReplaySpeed,
    /// 0.0 (optimistic) .. 1.0 (pessimistic), see design spec §7.3.
    pub queue_position_factor: Decimal,
    /// Risk-free return rate used for Sharpe/Sortino/Calmar calculations
    /// (design spec §8, matching `barter::statistic::metric`'s
    /// `calculate` signatures).
    pub risk_free_return: Decimal,
    /// Per-symbol tiered maintenance-margin tables driving margin
    /// monitoring and auto-liquidation (design spec §margin/leverage
    /// monitoring). Empty map (the default for every pre-existing
    /// spot-only caller) is a silent no-op: no margin status, no
    /// liquidation.
    pub margin_tiers: HashMap<String, MarginTierTable>,
    /// Extreme-market circuit breaker configuration. `None` (default)
    /// disables it entirely -- see
    /// `UnifiedLoopConfig.market_condition_config`'s doc comment.
    pub market_condition_config: Option<apexes_risk::MarketConditionConfig>,
    /// Live-tuning/monitoring control channel (design spec
    /// `2026-08-05-apexes-13c-strategy-monitoring-tuning-design.md`
    /// §5), threaded straight through to
    /// `UnifiedLoopConfig.control`. `None` (the default for every
    /// pre-existing caller) is a silent no-op: no command draining, no
    /// pause gating, no snapshot pushes -- identical to this crate's
    /// behavior before this field existed.
    pub control: Option<crate::control::ControlHandle>,
}

/// Runs a full backtest: replays `market_data` in chronological order
/// through `strategy`, simulating fills via a `MatchingEngine`, tracking
/// portfolio state via a `PortfolioLedger`, and producing a
/// `BacktestReport` with overall + per-symbol + per-venue performance
/// summaries (design spec §8). Internally delegates to the shared
/// `crate::unified_loop::run_unified_event_loop_with_attribution` core (see that module's
/// docs) -- this function's job is to adapt
/// `HistoricalMarketDataSource`'s pre-loaded `Vec<MarketEvent>` into the
/// `Stream` the shared core expects, to build the backtest-flavored
/// execution backend (a `MatchingEngine` wrapped as an `OrderExecutor`,
/// an always-auto-execute `LiquidationPolicy`, and a never-yielding
/// `SupplementalFillSource`, since historical replay has no fill source
/// independent of the event stream), and to pass
/// `stop_signal: None`/`latency_model: None` since neither concept
/// applies to historical replay.
/// `registry` (sub-project #9's registry retrofit) is used to resolve
/// an optional `CompositeRiskChecker` via
/// `registry.try_one::<Arc<CompositeRiskChecker>>()` -- absent means no
/// risk checking is performed, preserving this crate's pre-existing
/// `None`-means-no-risk-checking behavior exactly.
pub async fn run_backtest(
    mut config: BacktestConfig,
    registry: &Registry,
    market_data: impl HistoricalMarketDataSource,
    strategy: impl Strategy,
) -> Result<BacktestReport, ApexesError> {
    let risk_checker = registry
        .try_one::<Arc<CompositeRiskChecker>>()
        .map_err(|error| ApexesError::InvalidBacktestConfig {
            reason: format!("registry lookup for CompositeRiskChecker failed: {error}"),
        })?;
    let venue_scorer = registry
        .try_one::<Arc<dyn VenueScorer>>()
        .map_err(|error| ApexesError::InvalidBacktestConfig {
            reason: format!("registry lookup for VenueScorer failed: {error}"),
        })?
        .unwrap_or_else(|| Arc::new(apexes_strategy::PriceAndFeeScorer));
    let volume_curve_provider = registry
        .try_one::<Arc<dyn apexes_ems::VolumeCurveProvider>>()
        .map_err(|error| ApexesError::InvalidBacktestConfig {
            reason: format!("registry lookup for VolumeCurveProvider failed: {error}"),
        })?;

    let execution = crate::SimulatedExecution::from_registry(registry, &config.instruments)?;
    let mut depth = crate::SimulatedDepthPolicy::from_registry(registry)?;
    let latency =
        crate::EventLatencyPolicy::from_registry(registry)?.map(crate::LatencyModel::EventTime);
    let observed_funding = registry
        .try_one::<crate::observed_funding::ObservedFundingPolicy>()
        .map_err(|error| crate::observed_funding::invalid(error.to_string()))?;
    let observed_funding_source_receipt = registry
        .try_one::<crate::observed_funding::ObservedFundingSourceReceipt>()
        .map_err(|error| crate::observed_funding::invalid(error.to_string()))?;
    match (&observed_funding, &observed_funding_source_receipt) {
        (Some(policy), Some(receipt)) => receipt.validate_for_policy(policy)?,
        (None, Some(_)) => {
            return Err(crate::observed_funding::invalid(
                "raw source receipt requires an observed funding policy",
            ));
        }
        _ => {}
    }
    let simulated_fees = config.cost_model.freeze_fees(&config.instruments)?;
    let events = market_data.events().await?;
    let manifest = registry
        .try_one::<crate::historical_dataset::DatasetManifest>()
        .map_err(|error| ApexesError::InvalidBacktestConfig {
            reason: format!("registry lookup for DatasetManifest failed: {error}"),
        })?;
    let mut historical_dataset = manifest
        .as_ref()
        .map(|manifest| {
            manifest.verify_scope(&config.instruments, &config.date_range)?;
            manifest.verify(&events)
        })
        .transpose()
        .map_err(|reason| ApexesError::InvalidBacktestConfig {
            reason: format!("historical dataset verification failed: {reason}"),
        })?;

    let historical_rule_selection = registry
        .try_one::<crate::historical_rule_evidence::HistoricalRuleSelection>()
        .map_err(|error| ApexesError::InvalidBacktestConfig {
            reason: format!("historical rule selection lookup: {error}"),
        })?;
    if let Some(selection) = &historical_rule_selection {
        if historical_dataset.is_none() {
            return Err(ApexesError::InvalidBacktestConfig {
                reason: "historical rule selection requires verified dataset".into(),
            });
        }
        selection
            .verify(&config.instruments, &execution, &events)
            .map_err(|reason| ApexesError::InvalidBacktestConfig { reason })?;
    }

    // Only a process-local proof derived from the raw selected archive is
    // accepted; a serialized comparison cannot be registered as a proof.
    let historical_rule_archive = registry
        .try_one::<crate::historical_rule_source::VerifiedHistoricalRuleArchive>()
        .map_err(|error| ApexesError::InvalidBacktestConfig {
            reason: format!("historical archive selection lookup: {error}"),
        })?;
    if let Some(archive) = &historical_rule_archive
        && !historical_rule_selection
            .as_ref()
            .is_some_and(|rules| archive.matches_selection(rules))
    {
        return Err(ApexesError::InvalidBacktestConfig {
            reason: "historical archive does not match verified replay rules".into(),
        });
    }

    if let Some(policy) = &observed_funding {
        policy.prepare(
            &config,
            &events,
            historical_dataset.is_some(),
            latency.is_some(),
        )?;
    }

    let collector = registry
        .try_one::<crate::collector_receipts::CollectorEvidence>()
        .map_err(|error| ApexesError::InvalidBacktestConfig {
            reason: error.to_string(),
        })?;
    if let Some(evidence) = collector {
        let verified =
            historical_dataset
                .as_mut()
                .ok_or_else(|| ApexesError::InvalidBacktestConfig {
                    reason: "collector receipts require a verified dataset manifest".into(),
                })?;
        verified.collector_receipts = Some(
            evidence
                .verify_replay(&verified.manifest, &events, &config.instruments)
                .map_err(|reason| ApexesError::InvalidBacktestConfig {
                    reason: format!("collector receipt verification failed: {reason}"),
                })?,
        );
        // Receipt-bound segmentation verifies each native range chain and
        // preserves every invalidation. Only upgrade an explicit policy.
        if let Some(policy) = &mut depth
            && policy.sequence == crate::DepthSequence::Contiguous
        {
            policy.sequence = crate::DepthSequence::VerifiedRanges;
        }
    } else if manifest.as_ref().is_some_and(|m| {
        m.definition
            .source_id
            .starts_with(crate::collector_receipts::SOURCE_PREFIX)
    }) {
        return Err(ApexesError::InvalidBacktestConfig {
            reason: "raw collector manifest requires original receipts".into(),
        });
    }

    if let Some(coverage) = registry
        .try_one::<crate::source_coverage::SourceCoverage>()
        .map_err(|error| ApexesError::InvalidBacktestConfig {
            reason: error.to_string(),
        })?
    {
        let verified =
            historical_dataset
                .as_mut()
                .ok_or_else(|| ApexesError::InvalidBacktestConfig {
                    reason: "source coverage requires a verified dataset manifest".into(),
                })?;
        verified.source_coverage = Some(
            coverage
                .verify_receipts(&verified.manifest, &events)
                .map_err(|reason| ApexesError::InvalidBacktestConfig {
                    reason: format!("historical source coverage failed: {reason}"),
                })?,
        );
    }

    if let Some(ranges) = registry
        .try_one::<crate::depth_ranges::DepthRangeEvidence>()
        .map_err(|error| ApexesError::InvalidBacktestConfig {
            reason: error.to_string(),
        })?
    {
        let verified =
            historical_dataset
                .as_mut()
                .ok_or_else(|| ApexesError::InvalidBacktestConfig {
                    reason: "depth range evidence requires a verified dataset manifest".into(),
                })?;
        verified.depth_ranges = Some(
            ranges
                .verify_receipts(&verified.manifest, &events)
                .map_err(|reason| ApexesError::InvalidBacktestConfig {
                    reason: format!("historical depth range verification failed: {reason}"),
                })?,
        );
        // Retain the configured freshness bound; only replace the
        // unit-increment assumption after the exact input has passed
        // range verification. Snapshot-only remains snapshot-only.
        if let Some(policy) = &mut depth
            && policy.sequence == crate::DepthSequence::Contiguous
        {
            policy.sequence = crate::DepthSequence::VerifiedRanges;
        }
    }

    let replay_identity = registry
        .try_one::<crate::replay_identity::ReplayIdentityPolicy>()
        .map_err(|error| ApexesError::InvalidBacktestConfig {
            reason: error.to_string(),
        })?;
    if replay_identity.is_some()
        && (historical_dataset.is_none()
            || config.control.is_some()
            || config.speed != ReplaySpeed::AsFastAsPossible)
    {
        return Err(ApexesError::InvalidBacktestConfig {
            reason:
                "replay identity requires a verified manifest, no external control and fast replay"
                    .into(),
        });
    }

    let archive = registry
        .try_one::<crate::lifecycle_archive::LifecycleArchivePolicy>()
        .map_err(|error| ApexesError::InvalidBacktestConfig {
            reason: error.to_string(),
        })?;
    if archive.is_some() && replay_identity.is_none() {
        return Err(ApexesError::InvalidBacktestConfig {
            reason: "lifecycle archive requires deterministic replay identity".into(),
        });
    }
    if let Some(policy) = &archive {
        policy.validate_destination()?;
    }
    let mut lifecycle_evidence = archive
        .as_ref()
        .map(|_| crate::lifecycle_archive::Evidence::default());

    let observation_manifest = manifest
        .as_ref()
        .is_some_and(|m| m.schema_version == crate::historical_dataset::OBSERVATION_SCHEMA);
    if observation_manifest && latency.is_none() {
        return Err(ApexesError::InvalidBacktestConfig {
            reason: "schema 2 observation manifest requires explicit event-time latency".into(),
        });
    }
    if replay_identity.is_some() || observation_manifest {
        crate::replay_identity::validate_observation_order(&events, latency.is_some())
            .map_err(|reason| ApexesError::InvalidBacktestConfig { reason })?;
    }

    let benchmark_policy = crate::benchmark::BenchmarkPolicy::from_registry(registry)?;
    let portfolio_policy =
        crate::portfolio_benchmark::PortfolioBenchmarkPolicy::from_registry(registry)?;
    if benchmark_policy.is_some() && portfolio_policy.is_some() {
        return Err(ApexesError::InvalidBacktestConfig {
            reason: "single-instrument and portfolio benchmark policies are mutually exclusive"
                .into(),
        });
    }
    let portfolio_benchmark = portfolio_policy.map(|policy| {
        let reference = policy.prepare(
            &config,
            &events,
            historical_dataset.is_some(),
            latency.is_some(),
        );
        (policy, reference)
    });
    let benchmark = benchmark_policy.map(|policy| {
        let reference = policy.prepare(
            &config,
            &events,
            historical_dataset.is_some(),
            latency.is_some(),
        );
        (policy, reference)
    });
    let event_stream = futures::stream::iter(events);
    let clock = BacktestClock::new(config.speed);

    // `funding_rate_bps` is read off the `CostModel` BEFORE it is moved
    // into the `MatchingEngine`: the unified loop needs the rate for its
    // own funding-settlement pass (see `UnifiedLoopConfig::funding_rate_bps`),
    // while the full `CostModel` -- fee schedule included -- belongs to
    // the matching engine that computes per-fill fees.
    let funding_rate_bps = config.cost_model.funding_rate_bps;
    // `std::sync::Mutex` (not `tokio::sync::Mutex`) because both
    // `MatchingEngineOrderExecutor` and `MatchingEngineChildOrderSink`
    // take that exact type, and every access is a short synchronous
    // critical section that never holds the guard across an `.await`.
    // ONE shared engine instance backs both the executor (direct
    // strategy orders) and the EMS child-order sink (algo orders), so
    // both interact through a single order book rather than two
    // independent simulations.
    let matching_engine = Arc::new(Mutex::new(
        MatchingEngine::new(config.cost_model, config.queue_position_factor)
            .with_execution(execution.clone())
            .with_depth_policy(depth)
            .with_replay_identity(replay_identity),
    ));
    let executor: Arc<dyn OrderExecutor> = Arc::new(
        MatchingEngineOrderExecutor::new(Arc::clone(&matching_engine))
            .with_verified_historical_rules(historical_rule_selection.as_ref())
            .with_verified_historical_archive(historical_rule_archive.as_ref()),
    );
    let child_order_sink = Arc::new(
        crate::ems_adapter::MatchingEngineChildOrderSink::new(Arc::clone(&matching_engine))
            .with_event_latency(match latency {
                Some(crate::LatencyModel::EventTime(p)) => Some(p),
                _ => None,
            }),
    );
    let ems: Arc<dyn Ems> = Arc::new(
        apexes_ems::InMemoryEms::new(
            child_order_sink.clone(),
            venue_scorer,
            HashMap::new(),
            volume_curve_provider,
        )
        .with_event_time(latency.is_some())
        .with_replay_parent_namespace(replay_identity.map(|p| p.namespace)),
    );

    let performance_instruments = config.instruments.clone();
    let unified_loop_config = UnifiedLoopConfig {
        instruments: config.instruments,
        initial_balances: config.initial_balances,
        initial_positions: HashMap::new(),
        initial_ledger: None,
        initial_market_condition_monitor: None,
        funding_rate_bps,
        risk_free_return: config.risk_free_return,
        risk_checker,
        margin_tiers: config.margin_tiers,
        market_condition_config: config.market_condition_config,
        control: config.control,
        initial_prices: HashMap::new(),
        symbol_rules: HashMap::new(),
    };

    let journal_policy = registry
        .try_one::<crate::submission_journal::SubmissionJournalPolicy>()
        .map_err(|error| ApexesError::InvalidBacktestConfig {
            reason: error.to_string(),
        })?;
    let mut submission_journal = journal_policy
        .as_ref()
        .map(|policy| {
            let namespace = replay_identity
                .ok_or_else(|| ApexesError::InvalidBacktestConfig {
                    reason: "submission journal requires deterministic replay identity".into(),
                })?
                .namespace;
            let dataset =
                historical_dataset
                    .as_ref()
                    .ok_or_else(|| ApexesError::InvalidBacktestConfig {
                        reason: "submission journal requires verified dataset".into(),
                    })?;
            crate::submission_journal::Journal::create(
                policy,
                namespace,
                dataset.manifest.replay_sha256.clone(),
            )
        })
        .transpose()?;
    let mut fill_origins = Vec::new();
    let mut report = run_unified_event_loop_with_attribution(
        unified_loop_config,
        event_stream,
        clock,
        executor,
        Arc::new(BacktestLiquidationPolicy),
        NeverFillSupplementalFillSource,
        ems,
        strategy,
        None,
        latency,
        Some(crate::funding_attribution::FundingReport {
            observed_policy: observed_funding,
            observed_source_receipt: observed_funding_source_receipt,
            ..crate::funding_attribution::FundingReport::new(funding_rate_bps)
        }),
        Some(&mut fill_origins),
        lifecycle_evidence.as_mut(),
        submission_journal.as_mut(),
        None,
        None,
        None,
        None,
    )
    .await?;
    if fill_origins.len() != report.trades.len() {
        return Err(ApexesError::InvalidBacktestConfig {
            reason: "historical fill attribution alignment mismatch".into(),
        });
    }
    report.execution_performance = Some(crate::execution_performance::evaluate(
        &performance_instruments,
        &report.trades,
        Some(&fill_origins),
    ));
    if let (Some(funding), Some(execution)) = (&mut report.funding, &report.execution_performance) {
        funding.reconcile(execution);
    }
    report.drawdown_duration = Some(crate::drawdown_duration::evaluate(&report.equity_curve));
    report.benchmark = benchmark.map(|(policy, reference)| policy.finish(reference, &report));
    report.portfolio_benchmark =
        portfolio_benchmark.map(|(policy, reference)| policy.finish(reference, &report));
    report.historical_dataset = historical_dataset;
    report.replay_identity = replay_identity;
    report.simulated_fees = Some(simulated_fees);
    report.simulated_execution = Some(execution);
    report.trade_print_admission = Some(
        matching_engine
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .trade_print_admission_report(),
    );
    report.historical_rule_selection = historical_rule_selection;
    report.historical_rule_archive =
        historical_rule_archive.map(|archive| archive.review().clone());
    report.simulated_depth = depth;
    if let Some(report) = &mut report.event_latency {
        report.child_orders = child_order_sink.finish_child_latency();
    }
    if let (Some(policy), Some(evidence)) = (archive, lifecycle_evidence) {
        crate::lifecycle_archive::LifecycleArchive::publish(&policy.path, &report, evidence)?;
    }
    if let Some(journal) = submission_journal {
        journal.finish(&report)?;
    }
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clock::ReplaySpeed;
    use crate::market_data_source::InMemoryMarketDataSource;
    use apexes_core::{
        AssetClass, DepthUpdate, MarketType, OrderType, PriceLevel, Side, TradeEvent, Venue,
    };
    use apexes_strategy::{OrderIntent, OrderRouting, StrategyContext};
    use chrono::{Duration, TimeZone, Utc};
    use rust_decimal_macros::dec;

    struct BuyOnceStrategy {
        bought: bool,
    }

    impl Strategy for BuyOnceStrategy {
        fn on_market_event(
            &mut self,
            event: &apexes_core::MarketEvent,
            _ctx: &StrategyContext,
        ) -> Vec<OrderIntent> {
            if !self.bought && matches!(event, apexes_core::MarketEvent::Trade(_)) {
                self.bought = true;
                return vec![OrderIntent {
                    reduce_only: false,
                    symbol: "BTCUSDT".to_string(),
                    venue: Venue::Binance,
                    asset_class: AssetClass::Spot,
                    side: Side::Buy,
                    order_type: OrderType::Market,
                    quantity: dec!(1),
                    price: None,
                    stop_price: None,
                    execution_algo: None,
                    routing: OrderRouting::Fixed,
                    leverage: None,
                    margin_mode: None,
                }];
            }
            Vec::new()
        }
    }

    fn btcusdt_instrument() -> Instrument {
        Instrument {
            symbol: "BTCUSDT".to_string(),
            market_type: MarketType::Crypto,
            venue: Venue::Binance,
            asset_class: AssetClass::Spot,
            base_currency: Some("BTC".to_string()),
            quote_currency: Some("USDT".to_string()),
            tick_size: dec!(0.01),
            lot_size: dec!(0.00001),
            multiplier: dec!(1),
        }
    }

    fn zero_cost_model() -> CostModel {
        CostModel {
            fee_schedule: Box::new(crate::cost_model::FlatFeeSchedule {
                maker_bps: Decimal::ZERO,
                taker_bps: Decimal::ZERO,
            }),
            funding_rate_bps: None,
        }
    }

    /// Regression test for the Task 14 fix: `run_backtest` must key
    /// `last_prices` by BASE ASSET (e.g. "BTC"), not by trading-pair symbol
    /// (e.g. "BTCUSDT"), because `PortfolioLedger::equity()` looks up mark
    /// prices by asset symbol. With the old (buggy) keying, a held BTC
    /// balance silently fell back to a price of 1.0, so buying 1 BTC at
    /// 100 USDT from 10,000 USDT would report final equity of 9,901
    /// (9,900 USDT + 1 BTC * 1.0) instead of the correct 10,010
    /// (9,900 USDT + 1 BTC * 110 mark).
    #[tokio::test]
    async fn equity_curve_marks_held_base_asset_at_real_trade_price() {
        let t0 = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();
        let events = vec![
            apexes_core::MarketEvent::Depth(DepthUpdate {
                source: None,
                asset_class: None,
                symbol: "BTCUSDT".to_string(),
                venue: Venue::Binance,
                bids: vec![PriceLevel {
                    price: dec!(99),
                    quantity: dec!(10),
                }],
                asks: vec![PriceLevel {
                    price: dec!(100),
                    quantity: dec!(10),
                }],
                sequence: None,
                source_range: None,
                is_snapshot: true,
                timestamp: t0,
            }),
            apexes_core::MarketEvent::Trade(TradeEvent {
                symbol: "BTCUSDT".to_string(),
                venue: Venue::Binance,
                price: dec!(100),
                quantity: dec!(1),
                side: None,
                trade_id: None,
                timestamp: t0 + Duration::seconds(1),
            }),
            apexes_core::MarketEvent::Trade(TradeEvent {
                symbol: "BTCUSDT".to_string(),
                venue: Venue::Binance,
                price: dec!(110),
                quantity: dec!(1),
                side: None,
                trade_id: None,
                timestamp: t0 + Duration::seconds(2),
            }),
        ];

        let mut initial_balances = HashMap::new();
        initial_balances.insert("USDT".to_string(), dec!(10000));

        let config = BacktestConfig {
            instruments: vec![btcusdt_instrument()],
            date_range: chrono::NaiveDate::from_ymd_opt(2026, 1, 1).unwrap()
                ..chrono::NaiveDate::from_ymd_opt(2026, 1, 2).unwrap(),
            initial_balances,
            cost_model: zero_cost_model(),
            speed: ReplaySpeed::AsFastAsPossible,
            queue_position_factor: dec!(0.5),
            risk_free_return: Decimal::ZERO,
            margin_tiers: HashMap::new(),
            market_condition_config: None,
            control: None,
        };

        let registry = Registry::new();
        let report = run_backtest(
            config,
            &registry,
            InMemoryMarketDataSource::new(events),
            BuyOnceStrategy { bought: false },
        )
        .await
        .unwrap();

        assert_eq!(report.trades.len(), 1);
        let final_equity = report
            .equity_curve
            .last()
            .map(|(_, equity)| *equity)
            .unwrap();
        // Correct mark-to-market: 9,900 USDT + 1 BTC * 110 = 10,010.
        assert_eq!(final_equity, dec!(10010));
        // Guard against the regression's exact wrong value: with
        // symbol-keyed mark prices the held BTC fell back to price 1.0,
        // giving 9,900 + 1 = 9,901.
        assert_ne!(final_equity, dec!(9901));
    }
    #[tokio::test]
    async fn replay_identity_repeats_fills_and_canonical_report() {
        use crate::historical_dataset::{
            DatasetDefinition, DatasetStream, StreamKind, seal_dataset,
        };
        use crate::replay_identity::{ReplayIdentityPolicy, canonical_report_sha256};
        use apexes_core::MarketEvent;
        use uuid::Uuid;

        let at = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();
        // Equal timestamps must preserve the sealed snapshot-before-trade order.
        let events = vec![
            MarketEvent::Depth(DepthUpdate {
                source: None,
                asset_class: None,
                symbol: "BTCUSDT".into(),
                venue: Venue::Binance,
                bids: vec![PriceLevel {
                    price: dec!(99),
                    quantity: dec!(10),
                }],
                asks: vec![
                    PriceLevel {
                        price: dec!(100),
                        quantity: dec!(0.5),
                    },
                    PriceLevel {
                        price: dec!(101),
                        quantity: dec!(0.5),
                    },
                ],
                sequence: None,
                source_range: None,
                is_snapshot: true,
                timestamp: at,
            }),
            MarketEvent::Trade(TradeEvent {
                symbol: "BTCUSDT".into(),
                venue: Venue::Binance,
                price: dec!(100),
                quantity: dec!(1),
                side: Some(Side::Buy),
                trade_id: Some("1".into()),
                timestamp: at,
            }),
        ];
        let definition = DatasetDefinition {
            dataset_id: "deterministic-replay-fixture".into(),
            version: "v1".into(),
            source_id: "synthetic".into(),
            start_day: at.date_naive(),
            end_day_exclusive: at.date_naive().succ_opt().unwrap(),
            streams: [StreamKind::Depth, StreamKind::Trade]
                .into_iter()
                .map(|kind| DatasetStream {
                    venue: Venue::Binance,
                    symbol: "BTCUSDT".into(),
                    kind,
                })
                .collect(),
        };
        let manifest = seal_dataset(definition, &events).unwrap();
        let config = || BacktestConfig {
            instruments: vec![btcusdt_instrument()],
            date_range: at.date_naive()..at.date_naive().succ_opt().unwrap(),
            initial_balances: HashMap::from([("USDT".into(), dec!(10000))]),
            cost_model: zero_cost_model(),
            speed: ReplaySpeed::AsFastAsPossible,
            queue_position_factor: dec!(0.5),
            risk_free_return: Decimal::ZERO,
            margin_tiers: HashMap::new(),
            market_condition_config: None,
            control: None,
        };
        let policy = ReplayIdentityPolicy {
            namespace: Uuid::from_u128(42),
        };
        let registry = Registry::new();
        registry.register::<_, ()>((), manifest.clone()).unwrap();
        registry.register::<_, ()>((), policy).unwrap();
        let mut expected = None;
        for _ in 0..10 {
            let report = run_backtest(
                config(),
                &registry,
                InMemoryMarketDataSource::new(events.clone()),
                BuyOnceStrategy { bought: false },
            )
            .await
            .unwrap();
            assert_eq!(report.replay_identity, Some(policy));
            assert_eq!(report.trades.len(), 2);
            assert_eq!(report.trades[0].order_id, report.trades[1].order_id);
            assert_ne!(report.trades[0].id, report.trades[1].id);
            assert_eq!(report.trades[0].price, dec!(100));
            assert_eq!(report.trades[1].price, dec!(101));
            let hash = canonical_report_sha256(&report).unwrap();
            if let Some(previous) = &expected {
                assert_eq!(&hash, previous);
            }
            expected = Some(hash);
        }
        let absent = Registry::new();
        absent.register::<_, ()>((), policy).unwrap();
        assert!(
            run_backtest(
                config(),
                &absent,
                InMemoryMarketDataSource::new(events.clone()),
                BuyOnceStrategy { bought: false }
            )
            .await
            .is_err()
        );
        let mut bad = config();
        bad.speed = ReplaySpeed::RealTime;
        assert!(
            run_backtest(
                bad,
                &registry,
                InMemoryMarketDataSource::new(events.clone()),
                BuyOnceStrategy { bought: false }
            )
            .await
            .is_err()
        );
        let legacy = Registry::new();
        legacy.register::<_, ()>((), manifest).unwrap();
        let report = run_backtest(
            config(),
            &legacy,
            InMemoryMarketDataSource::new(events),
            BuyOnceStrategy { bought: false },
        )
        .await
        .unwrap();
        assert!(report.replay_identity.is_none());
        assert_eq!(report.trades[0].id.0.get_version_num(), 4);
        assert!(
            !serde_json::to_value(&report)
                .unwrap()
                .as_object()
                .unwrap()
                .contains_key("replay_identity")
        );
    }
}
