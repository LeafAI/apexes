//! F03.04: seeded repeatability qualification for caller-selected strategies
//! and historical market-data providers.
//!
//! The caller supplies independently retained exact input bytes and a factory
//! that rebuilds fresh configuration, registry, provider, and strategy values
//! for each run. This module pins the provider's ordered event output and
//! compares the complete canonical backtest report; it does not authenticate
//! the producer or sandbox strategy code.

use crate::{
    BacktestConfig, BacktestReport, HistoricalMarketDataSource,
    replay_identity::{ReplayIdentityPolicy, canonical_report_sha256, validate_observation_order},
    run_backtest,
};
use apexes_core::{ApexesError, MarketEvent, registry::Registry};
use apexes_strategy::Strategy;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::sync::{Arc, Mutex};

pub const MAX_REPLAY_PROVIDER_INPUT_BYTES: usize = 64 * 1024;
pub const MAX_REPLAY_STRATEGY_SOURCE_BYTES: usize = 256 * 1024;
pub const MAX_REPLAY_CONFIG_BYTES: usize = 64 * 1024;
pub const MAX_REPLAY_EVENT_BYTES: usize = 128 * 1024 * 1024;
pub const MAX_REPLAY_EVENT_COUNT: usize = 1_000_000;

/// Exact non-secret inputs used to construct each fresh replay run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StrategyProviderReplayInputs {
    pub provider: Vec<u8>,
    pub strategy: Vec<u8>,
    pub config: Vec<u8>,
}

/// Independently retained selection for a repeated strategy/provider run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StrategyProviderReplaySelection {
    pub schema_version: u32,
    pub provider_sha256: String,
    pub strategy_sha256: String,
    pub config_sha256: String,
    pub events_sha256: String,
    pub seed: u64,
    pub runs: u8,
}

impl StrategyProviderReplaySelection {
    pub fn validate(&self) -> Result<(), String> {
        let valid_digest = |value: &str| {
            value.len() == 64
                && value
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        };
        if self.schema_version != 1
            || !(2..=5).contains(&self.runs)
            || !valid_digest(&self.provider_sha256)
            || !valid_digest(&self.strategy_sha256)
            || !valid_digest(&self.config_sha256)
            || !valid_digest(&self.events_sha256)
        {
            return Err(
                "invalid strategy replay selection: require version 1, two to five runs, and four lowercase SHA-256 digests"
                    .into(),
            );
        }
        Ok(())
    }
}

/// Evidence retained only after all fresh runs match exactly.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct StrategyProviderReplayReceipt {
    pub schema_version: u32,
    pub selection: StrategyProviderReplaySelection,
    pub events_observed: usize,
    pub event_bytes: usize,
    pub fills: usize,
    pub runs_verified: u8,
    pub canonical_report_sha256: String,
}

/// Hash an ordered event stream with length framing and an explicit domain.
/// The selection containing this digest must be retained independently of the
/// provider and its candidate event output.
pub fn ordered_market_events_sha256(events: &[MarketEvent]) -> Result<String, String> {
    let (_, _, digest) = event_stream_identity(events)?;
    Ok(digest)
}

fn event_stream_identity(events: &[MarketEvent]) -> Result<(usize, usize, String), String> {
    if events.len() > MAX_REPLAY_EVENT_COUNT {
        return Err("strategy replay event count exceeds capacity".into());
    }
    let mut total_bytes = 0usize;
    let mut digest = Sha256::new();
    digest.update(b"apexes-strategy-provider-events-v1\0");
    digest.update(
        u64::try_from(events.len())
            .map_err(|_| "strategy replay event count overflow")?
            .to_be_bytes(),
    );
    for event in events {
        let bytes = serde_json::to_vec(event).map_err(|error| error.to_string())?;
        total_bytes = total_bytes
            .checked_add(bytes.len())
            .ok_or("strategy replay event bytes overflow")?;
        if total_bytes > MAX_REPLAY_EVENT_BYTES {
            return Err("strategy replay event bytes exceed capacity".into());
        }
        digest.update(
            u64::try_from(bytes.len())
                .map_err(|_| "strategy replay event size overflow")?
                .to_be_bytes(),
        );
        digest.update(bytes);
    }
    Ok((
        events.len(),
        total_bytes,
        format!("{:x}", digest.finalize()),
    ))
}

struct PinnedHistoricalSource<P> {
    inner: P,
    expected_sha256: String,
    observed: Arc<Mutex<Option<(usize, usize)>>>,
}

impl<P: HistoricalMarketDataSource + Sync> HistoricalMarketDataSource
    for PinnedHistoricalSource<P>
{
    async fn events(&self) -> Result<Vec<MarketEvent>, ApexesError> {
        let events = self.inner.events().await?;
        let (event_count, event_bytes, digest) = event_stream_identity(&events)
            .map_err(|reason| ApexesError::InvalidBacktestConfig { reason })?;
        if digest != self.expected_sha256 {
            return Err(ApexesError::InvalidBacktestConfig {
                reason: "historical provider event digest differs from selected replay input"
                    .into(),
            });
        }
        validate_observation_order(&events, true)
            .map_err(|reason| ApexesError::InvalidBacktestConfig { reason })?;
        *self
            .observed
            .lock()
            .map_err(|_| ApexesError::InvalidBacktestConfig {
                reason: "strategy replay observation receipt lock poisoned".into(),
            })? = Some((event_count, event_bytes));
        Ok(events)
    }
}

/// Rebuild a fresh run for each repetition and refuse any provider or report
/// divergence. The factory must derive its provider, strategy and BacktestConfig
/// from the supplied exact input bytes, and seed strategy-owned randomness with
/// `seed`. The replay runner derives matching IDs from the same seed.
pub async fn qualify_strategy_provider_replay<P, S, F>(
    selection: StrategyProviderReplaySelection,
    inputs: &StrategyProviderReplayInputs,
    mut build_run: F,
) -> Result<StrategyProviderReplayReceipt, String>
where
    P: HistoricalMarketDataSource + Sync,
    S: Strategy,
    F: FnMut(
        &StrategyProviderReplayInputs,
        u64,
    ) -> Result<(BacktestConfig, Registry, P, S), String>,
{
    selection.validate()?;
    if inputs.provider.len() > MAX_REPLAY_PROVIDER_INPUT_BYTES
        || inputs.strategy.len() > MAX_REPLAY_STRATEGY_SOURCE_BYTES
        || inputs.config.len() > MAX_REPLAY_CONFIG_BYTES
    {
        return Err("strategy replay selected input exceeds capacity".into());
    }
    for (bytes, expected) in [
        (&inputs.provider, &selection.provider_sha256),
        (&inputs.strategy, &selection.strategy_sha256),
        (&inputs.config, &selection.config_sha256),
    ] {
        if format!("{:x}", Sha256::digest(bytes)) != *expected {
            return Err("strategy replay selected input digest mismatch".into());
        }
    }

    let identity = ReplayIdentityPolicy::from_seed(selection.seed);
    let mut baseline: Option<(String, usize, usize, usize)> = None;
    for _ in 0..selection.runs {
        let (config, registry, provider, strategy) = build_run(inputs, selection.seed)
            .map_err(|error| format!("replay factory: {error}"))?;
        if let Some(existing) = registry
            .try_one::<ReplayIdentityPolicy>()
            .map_err(|error| format!("replay identity registry lookup: {error}"))?
        {
            if existing != identity {
                return Err("replay factory supplied a different matching identity".into());
            }
        } else {
            registry
                .register::<_, ()>((), identity)
                .map_err(|error| format!("replay identity registration: {error}"))?;
        }

        let observed = Arc::new(Mutex::new(None));
        let report: BacktestReport = run_backtest(
            config,
            &registry,
            PinnedHistoricalSource {
                inner: provider,
                expected_sha256: selection.events_sha256.clone(),
                observed: Arc::clone(&observed),
            },
            strategy,
        )
        .await
        .map_err(|error| format!("strategy/provider replay: {error}"))?;
        if report.replay_identity != Some(identity) {
            return Err("backtest report omitted the selected seeded replay identity".into());
        }
        let (events_observed, event_bytes) = observed
            .lock()
            .map_err(|_| "strategy replay observation receipt lock poisoned")?
            .take()
            .ok_or("backtest did not read the pinned historical provider")?;
        let current = (
            canonical_report_sha256(&report).map_err(|error| error.to_string())?,
            events_observed,
            event_bytes,
            report.trades.len(),
        );
        if let Some(previous) = &baseline {
            if previous != &current {
                return Err(
                    "strategy/provider canonical report changed across repeated runs".into(),
                );
            }
        } else {
            baseline = Some(current);
        }
    }

    let (canonical_report_sha256, events_observed, event_bytes, fills) =
        baseline.ok_or("no strategy/provider replay runs verified")?;
    Ok(StrategyProviderReplayReceipt {
        schema_version: 1,
        selection: selection.clone(),
        events_observed,
        event_bytes,
        fills,
        runs_verified: selection.runs,
        canonical_report_sha256,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        CostModel, DepthSequence, FlatFeeSchedule, ReplaySpeed, SimulatedDepthPolicy,
        SimulatedExecution,
        historical_dataset::{DatasetDefinition, DatasetStream, StreamKind, seal_dataset},
    };
    use apexes_core::{
        AssetClass, DepthUpdate, Instrument, MarketType, OrderType, PriceLevel, Side, SymbolRules,
        TradeEvent, Venue,
    };
    use apexes_strategy::{OrderIntent, OrderRouting, StrategyContext};
    use chrono::{TimeZone, Utc};
    use rust_decimal::Decimal;
    use rust_decimal_macros::dec;
    use std::{
        collections::{BTreeMap, HashMap},
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
    };

    const SYMBOL: &str = "BTCUSDT";

    fn events() -> Vec<MarketEvent> {
        let at = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();
        vec![
            MarketEvent::Depth(DepthUpdate {
                source: None,
                asset_class: None,
                symbol: SYMBOL.into(),
                venue: Venue::Binance,
                bids: vec![PriceLevel {
                    price: dec!(99),
                    quantity: dec!(10),
                }],
                asks: vec![PriceLevel {
                    price: dec!(100),
                    quantity: dec!(10),
                }],
                sequence: Some(1),
                source_range: None,
                is_snapshot: true,
                timestamp: at,
            }),
            MarketEvent::Trade(TradeEvent {
                symbol: SYMBOL.into(),
                venue: Venue::Binance,
                price: dec!(100),
                quantity: dec!(10),
                side: Some(Side::Sell),
                trade_id: Some("entry".into()),
                timestamp: at + chrono::TimeDelta::seconds(1),
            }),
        ]
    }

    fn inputs() -> StrategyProviderReplayInputs {
        StrategyProviderReplayInputs {
            provider: br#"{"kind":"memory","symbol":"BTCUSDT"}"#.to_vec(),
            strategy: br#"{"kind":"seeded-buyer","base_quantity":"1"}"#.to_vec(),
            config: br#"{"initial_quote_balance":"10000"}"#.to_vec(),
        }
    }

    fn selection(
        inputs: &StrategyProviderReplayInputs,
        source_events: &[MarketEvent],
        seed: u64,
        runs: u8,
    ) -> StrategyProviderReplaySelection {
        let digest = |bytes: &[u8]| format!("{:x}", Sha256::digest(bytes));
        StrategyProviderReplaySelection {
            schema_version: 1,
            provider_sha256: digest(&inputs.provider),
            strategy_sha256: digest(&inputs.strategy),
            config_sha256: digest(&inputs.config),
            events_sha256: ordered_market_events_sha256(source_events).unwrap(),
            seed,
            runs,
        }
    }

    fn config(initial_quote: Decimal) -> BacktestConfig {
        let at = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();
        BacktestConfig {
            instruments: vec![
                Instrument::new(
                    SYMBOL,
                    MarketType::Crypto,
                    Venue::Binance,
                    AssetClass::Spot,
                    Some("BTC".into()),
                    Some("USDT".into()),
                    dec!(0.01),
                    dec!(0.001),
                    dec!(1),
                )
                .unwrap(),
            ],
            date_range: at.date_naive()..at.date_naive().succ_opt().unwrap(),
            initial_balances: HashMap::from([("USDT".into(), initial_quote)]),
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

    fn registry(source_events: &[MarketEvent]) -> Registry {
        let registry = Registry::new();
        let at = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();
        let manifest = seal_dataset(
            DatasetDefinition {
                dataset_id: "seeded-provider-replay".into(),
                version: "v1".into(),
                source_id: "synthetic pinned strategy-provider fixture".into(),
                start_day: at.date_naive(),
                end_day_exclusive: at.date_naive().succ_opt().unwrap(),
                streams: [StreamKind::Depth, StreamKind::Trade]
                    .into_iter()
                    .map(|kind| DatasetStream {
                        symbol: SYMBOL.into(),
                        venue: Venue::Binance,
                        kind,
                    })
                    .collect(),
            },
            source_events,
        )
        .unwrap();
        registry.register::<_, ()>((), manifest).unwrap();
        registry
            .register::<_, ()>(
                (),
                SimulatedDepthPolicy {
                    sequence: DepthSequence::SnapshotOnly,
                    max_age_ms: 30_000,
                },
            )
            .unwrap();
        registry
            .register::<_, ()>(
                (),
                SimulatedExecution::BoundedSpotIoc {
                    rules: BTreeMap::from([(
                        SYMBOL.into(),
                        SymbolRules {
                            quantity_step: dec!(0.001),
                            min_quantity: dec!(0.001),
                            max_quantity: dec!(100),
                            price_tick: dec!(0.01),
                            min_notional: dec!(5),
                        },
                    )]),
                    max_reference_age_ms: 30_000,
                },
            )
            .unwrap();
        registry
    }

    struct SeededBuyer {
        quantity: Decimal,
        submitted: bool,
    }

    impl Strategy for SeededBuyer {
        fn on_market_event(
            &mut self,
            event: &MarketEvent,
            _: &StrategyContext,
        ) -> Vec<OrderIntent> {
            if self.submitted
                || !matches!(event, MarketEvent::Trade(trade) if trade.trade_id.as_deref() == Some("entry"))
            {
                return vec![];
            }
            self.submitted = true;
            vec![OrderIntent {
                reduce_only: false,
                symbol: SYMBOL.into(),
                venue: Venue::Binance,
                asset_class: AssetClass::Spot,
                side: Side::Buy,
                order_type: OrderType::Market,
                quantity: self.quantity,
                price: None,
                stop_price: None,
                execution_algo: None,
                routing: OrderRouting::Fixed,
                leverage: None,
                margin_mode: None,
            }]
        }
    }

    fn seeded_factory(
        inputs: &StrategyProviderReplayInputs,
        seed: u64,
        source_events: Vec<MarketEvent>,
    ) -> Result<
        (
            BacktestConfig,
            Registry,
            crate::InMemoryMarketDataSource,
            SeededBuyer,
        ),
        String,
    > {
        let provider: serde_json::Value =
            serde_json::from_slice(&inputs.provider).map_err(|e| e.to_string())?;
        let strategy: serde_json::Value =
            serde_json::from_slice(&inputs.strategy).map_err(|e| e.to_string())?;
        let config_json: serde_json::Value =
            serde_json::from_slice(&inputs.config).map_err(|e| e.to_string())?;
        if provider["kind"] != "memory"
            || provider["symbol"] != SYMBOL
            || strategy["kind"] != "seeded-buyer"
        {
            return Err("unsupported pinned replay input".into());
        }
        let base_quantity = strategy["base_quantity"]
            .as_str()
            .ok_or("missing strategy quantity")?
            .parse::<Decimal>()
            .map_err(|e| e.to_string())?;
        let initial_quote = config_json["initial_quote_balance"]
            .as_str()
            .ok_or("missing initial balance")?
            .parse::<Decimal>()
            .map_err(|e| e.to_string())?;
        Ok((
            config(initial_quote),
            registry(&source_events),
            crate::InMemoryMarketDataSource::from_observation_ordered(source_events)
                .map_err(|e| e.to_string())?,
            SeededBuyer {
                quantity: base_quantity + Decimal::from(seed % 2),
                submitted: false,
            },
        ))
    }

    #[tokio::test]
    async fn seeded_strategy_and_provider_repeat_with_pinned_inputs_and_canonical_report() {
        let inputs = inputs();
        let selected_events = events();
        let selected = selection(&inputs, &selected_events, 42, 3);
        let receipt =
            qualify_strategy_provider_replay::<crate::InMemoryMarketDataSource, SeededBuyer, _>(
                selected,
                &inputs,
                |inputs, seed| seeded_factory(inputs, seed, selected_events.clone()),
            )
            .await
            .unwrap();
        assert_eq!(receipt.runs_verified, 3);
        assert_eq!(receipt.events_observed, 2);
        assert!(receipt.event_bytes > 0);
        assert_eq!(receipt.fills, 1);
        assert_eq!(receipt.selection.seed, 42);
    }

    #[tokio::test]
    async fn a_different_seed_changes_the_replay_identity_and_report() {
        let inputs = inputs();
        let selected_events = events();
        let run = |seed| {
            let inputs = inputs.clone();
            let selected_events = selected_events.clone();
            async move {
                qualify_strategy_provider_replay::<crate::InMemoryMarketDataSource, SeededBuyer, _>(
                    selection(&inputs, &selected_events, seed, 2),
                    &inputs,
                    |inputs, seed| seeded_factory(inputs, seed, selected_events.clone()),
                )
                .await
                .unwrap()
            }
        };
        let first = run(42).await;
        let second = run(43).await;
        assert_ne!(
            first.canonical_report_sha256,
            second.canonical_report_sha256
        );
    }

    struct ChangingProvider {
        calls: Arc<AtomicUsize>,
        events: Vec<MarketEvent>,
    }

    impl HistoricalMarketDataSource for ChangingProvider {
        async fn events(&self) -> Result<Vec<MarketEvent>, ApexesError> {
            let mut events = self.events.clone();
            if self.calls.fetch_add(1, Ordering::SeqCst) > 0
                && let Some(MarketEvent::Trade(trade)) = events.get_mut(1)
            {
                trade.price = dec!(101);
            }
            Ok(events)
        }
    }

    #[tokio::test]
    async fn provider_event_drift_is_refused_before_the_second_replay() {
        let inputs = inputs();
        let selected_events = events();
        let calls = Arc::new(AtomicUsize::new(0));
        let selected = selection(&inputs, &selected_events, 42, 3);
        let result = qualify_strategy_provider_replay::<ChangingProvider, SeededBuyer, _>(
            selected,
            &inputs,
            |inputs, seed| {
                let (_, registry, _, strategy) =
                    seeded_factory(inputs, seed, selected_events.clone())?;
                Ok((
                    config(dec!(10000)),
                    registry,
                    ChangingProvider {
                        calls: Arc::clone(&calls),
                        events: selected_events.clone(),
                    },
                    strategy,
                ))
            },
        )
        .await;
        assert!(result.unwrap_err().contains("event digest differs"));
    }

    struct FixedProvider {
        events: Vec<MarketEvent>,
    }

    impl HistoricalMarketDataSource for FixedProvider {
        async fn events(&self) -> Result<Vec<MarketEvent>, ApexesError> {
            Ok(self.events.clone())
        }
    }

    #[tokio::test]
    async fn sealed_event_order_is_not_repaired_by_a_provider_adapter() {
        let inputs = inputs();
        let valid_events = events();
        let mut reversed = valid_events.clone();
        reversed.reverse();
        let selected = selection(&inputs, &reversed, 42, 2);
        let result = qualify_strategy_provider_replay::<FixedProvider, SeededBuyer, _>(
            selected,
            &inputs,
            |inputs, seed| {
                let (_, _, _, strategy) = seeded_factory(inputs, seed, valid_events.clone())?;
                Ok((
                    config(dec!(10000)),
                    registry(&valid_events),
                    FixedProvider {
                        events: reversed.clone(),
                    },
                    strategy,
                ))
            },
        )
        .await;
        assert!(
            result
                .unwrap_err()
                .contains("causal observation time regressed")
        );
    }

    #[tokio::test]
    async fn unseeded_strategy_divergence_is_refused_by_canonical_report_comparison() {
        let inputs = inputs();
        let selected_events = events();
        let calls = Arc::new(AtomicUsize::new(0));
        let selected = selection(&inputs, &selected_events, 42, 3);
        let result = qualify_strategy_provider_replay::<
            crate::InMemoryMarketDataSource,
            SeededBuyer,
            _,
        >(selected, &inputs, |inputs, seed| {
            let (config, registry, provider, mut strategy) =
                seeded_factory(inputs, seed, selected_events.clone())?;
            strategy.quantity += Decimal::from(calls.fetch_add(1, Ordering::SeqCst));
            Ok((config, registry, provider, strategy))
        })
        .await;
        assert!(result.unwrap_err().contains("canonical report changed"));
    }

    #[tokio::test]
    async fn any_changed_provider_strategy_or_config_bytes_are_refused_before_factory() {
        let original = inputs();
        let selected_events = events();
        let selected = selection(&original, &selected_events, 42, 2);
        for field in 0..3 {
            let mut candidate = original.clone();
            match field {
                0 => candidate.provider.push(b' '),
                1 => candidate.strategy.push(b' '),
                _ => candidate.config.push(b' '),
            }
            let result = qualify_strategy_provider_replay::<
                crate::InMemoryMarketDataSource,
                SeededBuyer,
                _,
            >(selected.clone(), &candidate, |_, _| {
                panic!("factory must not run for changed selected bytes")
            })
            .await;
            assert!(
                result
                    .unwrap_err()
                    .contains("selected input digest mismatch")
            );
        }
    }

    #[test]
    fn selection_rejects_invalid_run_counts_and_noncanonical_digests() {
        let inputs = inputs();
        let selected_events = events();
        let mut selected = selection(&inputs, &selected_events, 42, 2);
        selected.runs = 1;
        assert!(selected.validate().is_err());
        selected.runs = 2;
        selected.events_sha256 = "A".repeat(64);
        assert!(selected.validate().is_err());
    }
}
