//! F05.02: pinned, offline V1/V2 comparison on identical sealed observations.
use crate::{
    BacktestConfig, BacktestReport, CostModel, EventLatencyPolicy, FlatFeeSchedule,
    InMemoryMarketDataSource, ReplaySpeed, SimulatedDepthPolicy, SimulatedExecution,
    historical_dataset::{DatasetManifest, OBSERVATION_SCHEMA},
    replay_identity::{ReplayIdentityPolicy, canonical_report_sha256},
    run_backtest,
    source_coverage::SourceCoverage,
};
use apexes_core::{AssetClass, Instrument, MarketEvent, Venue, registry::Registry};
use apexes_risk::{CompositeRiskChecker, LimitChecker, RiskLimits};
use apexes_strategy::drift_dsl::DriftScriptStrategy;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{collections::HashMap, sync::Arc};
use uuid::Uuid;

const V1: &str = include_str!("../../../deploy/strategy.trend_guard.drift");
const V2: &str = include_str!("../../../research/strategies/trend_guard_v2.drift");

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TrendGuardSources {
    pub v1_sha256: String,
    pub v2_sha256: String,
}

pub fn compiled_sources() -> TrendGuardSources {
    TrendGuardSources {
        v1_sha256: format!("{:x}", Sha256::digest(V1.as_bytes())),
        v2_sha256: format!("{:x}", Sha256::digest(V2.as_bytes())),
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TrendGuardComparisonPlan {
    pub schema_version: u32,
    pub sources: TrendGuardSources,
    pub manifest: DatasetManifest,
    pub coverage: Option<SourceCoverage>,
    pub instrument: Instrument,
    pub initial_quote: Decimal,
    pub maker_bps: Decimal,
    pub taker_bps: Decimal,
    pub latency: EventLatencyPolicy,
    pub depth: SimulatedDepthPolicy,
    pub execution: SimulatedExecution,
    pub risk_limits: RiskLimits,
    pub namespace: Uuid,
}

#[derive(Debug, Serialize)]
pub struct TrendGuardCandidateReport {
    pub source_sha256: String,
    pub canonical_report_sha256: String,
    pub report: BacktestReport,
}

/// Receipt reconciliation is stronger than manifest hashing but is still
/// caller-supplied evidence, not independent authentication of the venue.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TrendGuardReceiptReconciliation {
    pub mode: String,
    pub windows_verified: usize,
    pub empty_windows: usize,
    pub sequence_checked_streams: usize,
    pub sequence_unavailable_streams: usize,
    pub receipts_independently_attested: bool,
    pub upstream_completeness_verified: bool,
}

#[derive(Debug, Serialize)]
pub struct TrendGuardComparisonReport {
    pub schema_version: u32,
    pub plan_sha256: String,
    pub plan: TrendGuardComparisonPlan,
    pub v1: TrendGuardCandidateReport,
    pub v2: TrendGuardCandidateReport,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub receipt_reconciliation: Option<TrendGuardReceiptReconciliation>,
}

impl TrendGuardComparisonPlan {
    fn validate(&self, events: &[MarketEvent]) -> Result<(), String> {
        if self.schema_version != 1 || self.sources != compiled_sources() || self.namespace.is_nil()
        {
            return Err(
                "unsupported comparison schema, selected source mismatch or nil namespace".into(),
            );
        }
        let i = &self.instrument;
        if i.venue != Venue::Binance
            || i.asset_class != AssetClass::Spot
            || i.market_type != i.venue.market_type()
            || i.multiplier != Decimal::ONE
            || i.tick_size <= Decimal::ZERO
            || i.lot_size <= Decimal::ZERO
            || i.quote_currency.as_deref() != Some("USDT")
            || i.base_currency
                .as_deref()
                .is_none_or(|b| b.is_empty() || b == "USDT")
            || self.initial_quote <= Decimal::ZERO
            || [self.maker_bps, self.taker_bps]
                .iter()
                .any(|b| *b < Decimal::ZERO || *b >= Decimal::from(10_000))
        {
            return Err("invalid comparison instrument, cash or fees".into());
        }
        if self
            .risk_limits
            .max_order_quantity
            .is_none_or(|v| v <= Decimal::ZERO)
            || self
                .risk_limits
                .max_order_notional
                .is_none_or(|v| v <= Decimal::ZERO)
            || self
                .risk_limits
                .max_position_per_symbol
                .is_none_or(|v| v <= Decimal::ZERO)
        {
            return Err(
                "comparison requires positive explicit quantity, notional and position limits"
                    .into(),
            );
        }
        self.latency.validate()?;
        self.depth.validate()?;
        self.execution.validate(std::slice::from_ref(i))?;
        if self.manifest.schema_version != OBSERVATION_SCHEMA
            || events.is_empty()
            || self
                .manifest
                .definition
                .streams
                .iter()
                .any(|s| s.symbol != i.symbol || s.venue != i.venue)
        {
            return Err(
                "comparison requires nonempty observation-sealed single-instrument inputs".into(),
            );
        }
        self.manifest.verify(events)?;
        // The single explicit synthetic identity is the only coverage-free
        // exploratory path. A caller cannot relabel a synthetic replay as a
        // historical/source-backed comparison and retain the permissive path.
        if self.manifest.definition.source_id != "synthetic" && self.coverage.is_none() {
            return Err("non-synthetic comparison requires source coverage receipts".into());
        }
        if let Some(coverage) = &self.coverage {
            coverage.verify_dataset(&self.manifest, events)?;
        }
        Ok(())
    }

    fn run_candidate(
        &self,
        events: &[MarketEvent],
        source: &str,
        digest: &str,
    ) -> Result<TrendGuardCandidateReport, String> {
        ComparisonExecution {
            manifest: &self.manifest,
            coverage: self.coverage.as_ref(),
            instruments: std::slice::from_ref(&self.instrument),
            initial_quote: self.initial_quote,
            maker_bps: self.maker_bps,
            taker_bps: self.taker_bps,
            latency: self.latency,
            depth: self.depth,
            execution: &self.execution,
            risk_limits: &self.risk_limits,
            namespace: self.namespace,
        }
        .run_candidate(events, source, digest)
    }

    /// Compare both candidates only after reconciling explicit collector
    /// windows against the exact sealed input. This proves consistency of the
    /// supplied receipts, not that a venue independently attested them.
    pub fn compare_with_receipts(
        &self,
        events: &[MarketEvent],
    ) -> Result<TrendGuardComparisonReport, String> {
        if self.coverage.is_none() {
            return Err(
                "receipt-reconciled comparison requires collection coverage receipts".into(),
            );
        }
        let mut report = self.compare(events)?;
        let v1 = report
            .v1
            .report
            .historical_dataset
            .as_ref()
            .and_then(|dataset| dataset.source_coverage.as_ref())
            .ok_or("V1 report omitted verified collection coverage")?;
        let v2 = report
            .v2
            .report
            .historical_dataset
            .as_ref()
            .and_then(|dataset| dataset.source_coverage.as_ref())
            .ok_or("V2 report omitted verified collection coverage")?;
        if v1 != v2
            || Some(&v1.evidence) != self.coverage.as_ref()
            || v1.independently_attested
            || report
                .v1
                .report
                .historical_dataset
                .as_ref()
                .is_none_or(|dataset| dataset.upstream_completeness_verified)
            || report
                .v2
                .report
                .historical_dataset
                .as_ref()
                .is_none_or(|dataset| dataset.upstream_completeness_verified)
        {
            return Err("candidate reports did not retain identical receipt evidence without overclaiming attestation".into());
        }
        report.receipt_reconciliation = Some(TrendGuardReceiptReconciliation {
            mode: "caller_receipts_reconciled".into(),
            windows_verified: v1.windows_verified,
            empty_windows: v1.empty_windows,
            sequence_checked_streams: v1.sequence_checked_streams,
            sequence_unavailable_streams: v1.sequence_unavailable_streams,
            receipts_independently_attested: v1.independently_attested,
            upstream_completeness_verified: report
                .v1
                .report
                .historical_dataset
                .as_ref()
                .is_some_and(|dataset| dataset.upstream_completeness_verified),
        });
        Ok(report)
    }

    /// Offline synchronous entry point; owns a fresh runtime. Do not call from
    /// an asynchronous runtime worker. Both candidates share the exact plan,
    /// but never a mutable strategy, risk registry, ledger or matching engine.
    pub fn compare(&self, events: &[MarketEvent]) -> Result<TrendGuardComparisonReport, String> {
        self.validate(events)?;
        if tokio::runtime::Handle::try_current().is_ok() {
            return Err("comparison must run outside a Tokio runtime".into());
        }
        let mut value = serde_json::to_value(self).map_err(|e| e.to_string())?;
        value.sort_all_objects();
        let plan_sha256 = format!(
            "{:x}",
            Sha256::digest(serde_json::to_vec(&value).map_err(|e| e.to_string())?)
        );
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .map_err(|e| e.to_string())?;
        let _guard = runtime.enter();
        let v1 = self.run_candidate(events, V1, &self.sources.v1_sha256)?;
        let v2 = self.run_candidate(events, V2, &self.sources.v2_sha256)?;
        if v1.report.historical_dataset != v2.report.historical_dataset
            || v1.report.simulated_fees != v2.report.simulated_fees
            || v1.report.simulated_depth != v2.report.simulated_depth
            || v1.report.simulated_execution != v2.report.simulated_execution
        {
            return Err("candidate replay assumptions differ".into());
        }
        Ok(TrendGuardComparisonReport {
            schema_version: 1,
            plan_sha256,
            plan: self.clone(),
            v1,
            v2,
            receipt_reconciliation: None,
        })
    }
}

/// Shared isolated execution for fixed offline research comparisons.
pub(crate) struct ComparisonExecution<'a> {
    pub manifest: &'a DatasetManifest,
    pub coverage: Option<&'a SourceCoverage>,
    pub instruments: &'a [Instrument],
    pub initial_quote: Decimal,
    pub maker_bps: Decimal,
    pub taker_bps: Decimal,
    pub latency: EventLatencyPolicy,
    pub depth: SimulatedDepthPolicy,
    pub execution: &'a SimulatedExecution,
    pub risk_limits: &'a RiskLimits,
    pub namespace: Uuid,
}
impl ComparisonExecution<'_> {
    pub(crate) fn run_candidate(
        &self,
        events: &[MarketEvent],
        source: &str,
        digest: &str,
    ) -> Result<TrendGuardCandidateReport, String> {
        let registry = Registry::new();
        registry
            .register::<_, ()>((), (*self.manifest).clone())
            .map_err(|e| e.to_string())?;
        if let Some(coverage) = self.coverage {
            registry
                .register::<_, ()>((), coverage.clone())
                .map_err(|e| e.to_string())?;
        }
        registry
            .register::<_, ()>((), self.latency)
            .map_err(|e| e.to_string())?;
        registry
            .register::<_, ()>((), self.depth)
            .map_err(|e| e.to_string())?;
        registry
            .register::<_, ()>((), (*self.execution).clone())
            .map_err(|e| e.to_string())?;
        registry
            .register::<_, ()>(
                (),
                ReplayIdentityPolicy {
                    namespace: self.namespace,
                },
            )
            .map_err(|e| e.to_string())?;
        registry
            .register::<_, ()>(
                (),
                Arc::new(CompositeRiskChecker::new().with_pre_trade_check(Box::new(
                    LimitChecker::new((*self.risk_limits).clone()),
                ))),
            )
            .map_err(|e| e.to_string())?;
        let strategy =
            DriftScriptStrategy::from_verified_source(source, digest).map_err(|e| e.to_string())?;
        let cfg = BacktestConfig {
            instruments: self.instruments.to_vec(),
            date_range: self.manifest.definition.start_day
                ..self.manifest.definition.end_day_exclusive,
            initial_balances: HashMap::from([("USDT".into(), self.initial_quote)]),
            cost_model: CostModel {
                fee_schedule: Box::new(FlatFeeSchedule {
                    maker_bps: self.maker_bps,
                    taker_bps: self.taker_bps,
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
        let data = InMemoryMarketDataSource::from_observation_ordered(events.to_vec())
            .map_err(|e| e.to_string())?;
        let report = futures::executor::block_on(run_backtest(cfg, &registry, data, strategy))
            .map_err(|e| e.to_string())?;
        if report
            .historical_dataset
            .as_ref()
            .is_none_or(|d| &d.manifest != self.manifest || d.event_count != events.len() as u64)
            || report
                .event_latency
                .as_ref()
                .is_none_or(|l| l.policy != self.latency || l.regressing_events != 0)
            || report.replay_identity
                != Some(ReplayIdentityPolicy {
                    namespace: self.namespace,
                })
        {
            return Err("comparison report did not retain selected replay assumptions".into());
        }
        Ok(TrendGuardCandidateReport {
            source_sha256: digest.into(),
            canonical_report_sha256: canonical_report_sha256(&report).map_err(|e| e.to_string())?,
            report,
        })
    }
}
