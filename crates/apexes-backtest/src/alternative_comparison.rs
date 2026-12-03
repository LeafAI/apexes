//! F05.03: fixed offline four-candidate comparison, no selection or promotion.
use crate::{
    DepthSequence, EventLatencyPolicy, SimulatedDepthPolicy, SimulatedExecution,
    historical_dataset::{DatasetManifest, OBSERVATION_SCHEMA, StreamKind},
    source_coverage::{CoverageReport, SourceCoverage},
    trend_guard_comparison::{ComparisonExecution, TrendGuardCandidateReport},
};
use apexes_core::{AssetClass, Instrument, MarketEvent, Venue};
use apexes_risk::RiskLimits;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use uuid::Uuid;

const CANDIDATES: [(&str, &str); 4] = [
    (
        "reference_trend",
        include_str!("../../../research/strategies/reference_trend.drift"),
    ),
    (
        "reference_mean_reversion",
        include_str!("../../../research/strategies/reference_mean_reversion.drift"),
    ),
    (
        "reference_breakout",
        include_str!("../../../research/strategies/reference_breakout.drift"),
    ),
    (
        "reference_relative_strength",
        include_str!("../../../research/strategies/reference_relative_strength.drift"),
    ),
];

pub fn compiled_sources() -> BTreeMap<String, String> {
    CANDIDATES
        .iter()
        .map(|(name, source)| {
            (
                name.to_string(),
                format!("{:x}", Sha256::digest(source.as_bytes())),
            )
        })
        .collect()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AlternativeComparisonPlan {
    pub schema_version: u32,
    pub sources: BTreeMap<String, String>,
    pub manifest: DatasetManifest,
    pub coverage: Option<SourceCoverage>,
    pub target: Instrument,
    pub benchmark: Instrument,
    pub initial_quote: Decimal,
    pub maker_bps: Decimal,
    pub taker_bps: Decimal,
    pub latency: EventLatencyPolicy,
    pub depth: SimulatedDepthPolicy,
    pub execution: SimulatedExecution,
    pub risk_limits: RiskLimits,
    pub namespace: Uuid,
}

/// Reconciled caller-supplied source receipts, not independent venue attestation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AlternativeReceiptReconciliation {
    pub mode: String,
    pub candidates_verified: usize,
    pub windows_verified: usize,
    pub empty_windows: usize,
    pub sequence_checked_streams: usize,
    pub sequence_unavailable_streams: usize,
    pub receipts_independently_attested: bool,
    pub upstream_completeness_verified: bool,
}

#[derive(Debug, Serialize)]
pub struct AlternativeComparisonReport {
    pub schema_version: u32,
    pub plan_sha256: String,
    pub plan: AlternativeComparisonPlan,
    pub candidates: BTreeMap<String, TrendGuardCandidateReport>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub receipt_reconciliation: Option<AlternativeReceiptReconciliation>,
}

impl AlternativeComparisonPlan {
    fn validate(&self, events: &[MarketEvent]) -> Result<(), String> {
        if self.schema_version != 1 || self.sources != compiled_sources() || self.namespace.is_nil()
        {
            return Err(
                "unsupported comparison schema, selected source mismatch or nil namespace".into(),
            );
        }
        for (i, symbol, base) in [
            (&self.target, "ETHUSDT", "ETH"),
            (&self.benchmark, "BTCUSDT", "BTC"),
        ] {
            if i.symbol != symbol
                || i.venue != Venue::Binance
                || i.asset_class != AssetClass::Spot
                || i.market_type != i.venue.market_type()
                || i.multiplier != Decimal::ONE
                || i.tick_size <= Decimal::ZERO
                || i.lot_size <= Decimal::ZERO
                || i.quote_currency.as_deref() != Some("USDT")
                || i.base_currency.as_deref() != Some(base)
            {
                return Err(
                    "comparison requires exact ETHUSDT target and BTCUSDT benchmark instruments"
                        .into(),
                );
            }
        }
        if self.initial_quote <= Decimal::ZERO
            || [self.maker_bps, self.taker_bps]
                .iter()
                .any(|b| *b < Decimal::ZERO || *b >= Decimal::from(10000))
        {
            return Err("invalid comparison cash or fees".into());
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
        if self.depth.sequence == DepthSequence::VerifiedRanges {
            return Err("verified ranges must be established by replay evidence".into());
        }
        self.execution
            .validate(&[self.target.clone(), self.benchmark.clone()])?;
        if self.manifest.schema_version != OBSERVATION_SCHEMA
            || events.is_empty()
            || self.manifest.definition.streams.iter().any(|s| {
                s.venue != Venue::Binance
                    || (s.symbol != self.target.symbol && s.symbol != self.benchmark.symbol)
            })
        {
            return Err("comparison requires exact two-instrument observation-sealed input".into());
        }
        for symbol in [&self.target.symbol, &self.benchmark.symbol] {
            if !self
                .manifest
                .definition
                .streams
                .iter()
                .any(|s| s.symbol == *symbol && s.kind == StreamKind::Bar)
                || !events
                    .iter()
                    .any(|e| matches!(e, MarketEvent::Bar(b) if b.symbol == *symbol))
            {
                return Err("comparison requires actual target and benchmark bars".into());
            }
        }
        self.manifest.verify(events)?;
        // Reserve coverage-free exploratory comparison for the exact synthetic
        // identity. A caller cannot relabel fixture bytes as historical data.
        if self.manifest.definition.source_id != "synthetic" && self.coverage.is_none() {
            return Err(
                "non-synthetic alternative comparison requires source coverage receipts".into(),
            );
        }
        if let Some(coverage) = &self.coverage {
            coverage.verify_dataset(&self.manifest, events)?;
        }
        Ok(())
    }

    /// Reconcile the selected collection receipts and verify every candidate
    /// retained the same coverage evidence. Receipts remain caller assertions,
    /// not independent exchange authentication.
    pub fn compare_with_receipts(
        &self,
        events: &[MarketEvent],
    ) -> Result<AlternativeComparisonReport, String> {
        if self.coverage.is_none() {
            return Err(
                "receipt-reconciled alternative comparison requires collection coverage receipts"
                    .into(),
            );
        }
        let mut report = self.compare(events)?;
        if report.candidates.len() != CANDIDATES.len() {
            return Err("alternative comparison omitted a compiled candidate".into());
        }
        let mut reconciled: Option<CoverageReport> = None;
        for candidate in report.candidates.values() {
            let dataset = candidate
                .report
                .historical_dataset
                .as_ref()
                .ok_or("candidate omitted verified historical dataset")?;
            if dataset.upstream_completeness_verified {
                return Err("candidate overclaimed upstream completeness".into());
            }
            let coverage = dataset
                .source_coverage
                .as_ref()
                .ok_or("candidate omitted reconciled source coverage")?;
            if coverage.independently_attested || Some(&coverage.evidence) != self.coverage.as_ref()
            {
                return Err("candidate receipt evidence differs from the selected coverage or overclaims attestation".into());
            }
            match &reconciled {
                Some(expected) if expected != coverage => {
                    return Err("alternative candidates retained different receipt evidence".into());
                }
                None => reconciled = Some(coverage.clone()),
                _ => {}
            }
        }
        let coverage = reconciled.ok_or("alternative comparison returned no candidates")?;
        report.receipt_reconciliation = Some(AlternativeReceiptReconciliation {
            mode: "caller_receipts_reconciled".into(),
            candidates_verified: report.candidates.len(),
            windows_verified: coverage.windows_verified,
            empty_windows: coverage.empty_windows,
            sequence_checked_streams: coverage.sequence_checked_streams,
            sequence_unavailable_streams: coverage.sequence_unavailable_streams,
            receipts_independently_attested: coverage.independently_attested,
            upstream_completeness_verified: false,
        });
        Ok(report)
    }

    /// Run all candidates independently under the same sealed assumptions.
    /// Benchmark observations are not a trading candidate; reject benchmark fills.
    pub fn compare(&self, events: &[MarketEvent]) -> Result<AlternativeComparisonReport, String> {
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
        let instruments = [self.target.clone(), self.benchmark.clone()];
        let execution = ComparisonExecution {
            manifest: &self.manifest,
            coverage: self.coverage.as_ref(),
            instruments: &instruments,
            initial_quote: self.initial_quote,
            maker_bps: self.maker_bps,
            taker_bps: self.taker_bps,
            latency: self.latency,
            depth: self.depth,
            execution: &self.execution,
            risk_limits: &self.risk_limits,
            namespace: self.namespace,
        };
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .map_err(|e| e.to_string())?;
        let _guard = runtime.enter();
        let mut candidates: BTreeMap<String, TrendGuardCandidateReport> = BTreeMap::new();
        for (name, source) in CANDIDATES {
            let candidate = execution.run_candidate(events, source, &self.sources[name])?;
            if candidate
                .report
                .trades
                .iter()
                .any(|f| f.symbol != self.target.symbol)
            {
                return Err("unexpected non-target fill in comparison".into());
            }
            if let Some(first) = candidates.values().next()
                && (first.report.historical_dataset != candidate.report.historical_dataset
                    || first.report.simulated_fees != candidate.report.simulated_fees
                    || first.report.simulated_depth != candidate.report.simulated_depth
                    || first.report.simulated_execution != candidate.report.simulated_execution)
            {
                return Err("candidate replay assumptions differ".into());
            }
            candidates.insert(name.to_owned(), candidate);
        }
        Ok(AlternativeComparisonReport {
            schema_version: 1,
            plan_sha256,
            plan: self.clone(),
            candidates,
            receipt_reconciliation: None,
        })
    }
}
