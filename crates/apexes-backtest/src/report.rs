use crate::performance::PerformanceSummary;
use apexes_core::Fill;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

/// Structured, serializable backtest results (design spec §8, §10). No
/// rendering/charting code is part of this crate -- visualization is
/// sub-project #13's responsibility, consuming this data directly.
/// Stable producer identity and schema version for retained report payloads.
pub const REPORT_PRODUCER: &str = "apexes-backtest";
pub const REPORT_SCHEMA_VERSION: u32 = 1;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BacktestReport {
    pub overall: SerializablePerformanceSummary,
    pub per_symbol: HashMap<String, SerializablePerformanceSummary>,
    /// Keyed by venue via `format!("{venue:?}")`, matching the same
    /// Debug-based string convention used throughout `apexes-storage`'s
    /// schema.rs for venue serialization -- `String` keys keep JSON
    /// serialization simple (JSON object keys must be strings; a
    /// `HashMap<Venue, _>` would need a custom serde key serializer).
    pub per_venue: HashMap<String, SerializablePerformanceSummary>,
    pub equity_curve: Vec<(DateTime<Utc>, rust_decimal::Decimal)>,
    /// Every `Fill` that occurred during the run, in chronological order.
    pub trades: Vec<Fill>,
    /// Spot execution contribution by symbol, each in its own quote unit.
    #[serde(default)]
    pub spot_pnl: HashMap<String, crate::spot_accounting::SpotPnlSummary>,
    /// None means fee assumptions are unrecorded, not zero.
    #[serde(default)]
    pub simulated_fees: Option<crate::SimulatedFeeReport>,
    #[serde(default)]
    pub simulated_execution: Option<crate::SimulatedExecution>,
    /// None means local print admission diagnostics were not recorded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trade_print_admission: Option<crate::TradePrintAdmissionReport>,
    /// Optional caller-selected rule evidence, checked against loaded observations.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub historical_rule_selection: Option<crate::historical_rule_evidence::HistoricalRuleSelection>,
    /// Exact modeled archive comparison used for preflight, not venue
    /// authenticity or independently verified effective-time continuity.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub historical_rule_archive: Option<crate::historical_rule_source::HistoricalRuleSourceReview>,
    #[serde(default)]
    pub simulated_depth: Option<crate::SimulatedDepthPolicy>,
    #[serde(default)]
    pub event_latency: Option<crate::EventLatencyReport>,
    /// Verified identity of the loaded replay input, not upstream completeness.
    #[serde(default)]
    pub historical_dataset: Option<crate::historical_dataset::VerifiedDataset>,
    /// Opt-in matching ID policy, not a full reproducibility attestation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replay_identity: Option<crate::replay_identity::ReplayIdentityPolicy>,
    /// Historical closing-fill metrics, not legacy equity-point statistics.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution_performance: Option<crate::execution_performance::ExecutionPerformance>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub drawdown_duration: Option<crate::drawdown_duration::DrawdownEvidence>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub benchmark: Option<crate::benchmark::BenchmarkEvidence>,
    /// Frictionless, static-weight Spot reference for the verified replay horizon.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub portfolio_benchmark: Option<crate::portfolio_benchmark::PortfolioBenchmarkEvidence>,
    /// Historical simulation only; absent for legacy reports and paper/live.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub funding: Option<crate::funding_attribution::FundingReport>,
}

impl BacktestReport {
    /// Serialize the current report contract with an explicit producer and
    /// schema version. Consumers must refuse unknown producer/version pairs.
    pub fn versioned_output_value(&self) -> Result<serde_json::Value, serde_json::Error> {
        let mut value = serde_json::to_value(self)?;
        let object = value
            .as_object_mut()
            .expect("BacktestReport serializes as an object");
        object.insert(
            "producer".into(),
            serde_json::Value::String(REPORT_PRODUCER.into()),
        );
        object.insert(
            "schema_version".into(),
            serde_json::Value::from(REPORT_SCHEMA_VERSION),
        );
        Ok(value)
    }
}

/// `PerformanceSummary` (Task 13) does not itself derive `Serialize`/
/// `Deserialize` (it lives in `performance.rs` and has no reason to
/// depend on `serde` directly); this wrapper type in `report.rs` mirrors
/// its fields with serde derives, since `BacktestReport` -- not
/// `PerformanceSummary` itself -- is this crate's serialization boundary.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SerializablePerformanceSummary {
    pub total_pnl: rust_decimal::Decimal,
    pub sharpe: rust_decimal::Decimal,
    pub sortino: rust_decimal::Decimal,
    pub calmar: rust_decimal::Decimal,
    pub max_drawdown: rust_decimal::Decimal,
    pub win_rate: rust_decimal::Decimal,
    pub profit_factor: rust_decimal::Decimal,
    pub turnover: rust_decimal::Decimal,
    pub trade_count: u64,
}

impl From<PerformanceSummary> for SerializablePerformanceSummary {
    fn from(summary: PerformanceSummary) -> Self {
        Self {
            total_pnl: summary.total_pnl,
            sharpe: summary.sharpe,
            sortino: summary.sortino,
            calmar: summary.calmar,
            max_drawdown: summary.max_drawdown,
            win_rate: summary.win_rate,
            profit_factor: summary.profit_factor,
            turnover: summary.turnover,
            trade_count: summary.trade_count,
        }
    }
}

#[cfg(test)]
mod schema_tests {
    use super::*;

    #[test]
    fn versioned_output_value_identifies_the_exact_report_producer_contract() {
        let summary = SerializablePerformanceSummary {
            total_pnl: rust_decimal::Decimal::ZERO,
            sharpe: rust_decimal::Decimal::ZERO,
            sortino: rust_decimal::Decimal::ZERO,
            calmar: rust_decimal::Decimal::ZERO,
            max_drawdown: rust_decimal::Decimal::ZERO,
            win_rate: rust_decimal::Decimal::ZERO,
            profit_factor: rust_decimal::Decimal::ZERO,
            turnover: rust_decimal::Decimal::ZERO,
            trade_count: 0,
        };
        let report = BacktestReport {
            overall: summary,
            per_symbol: HashMap::new(),
            per_venue: HashMap::new(),
            equity_curve: vec![],
            trades: vec![],
            spot_pnl: HashMap::new(),
            simulated_fees: None,
            simulated_execution: None,
            trade_print_admission: None,
            historical_rule_selection: None,
            historical_rule_archive: None,
            simulated_depth: None,
            event_latency: None,
            historical_dataset: None,
            replay_identity: None,
            execution_performance: None,
            drawdown_duration: None,
            benchmark: None,
            portfolio_benchmark: None,
            funding: None,
        };
        let value = report.versioned_output_value().unwrap();
        assert_eq!(value["producer"], REPORT_PRODUCER);
        assert_eq!(value["schema_version"], REPORT_SCHEMA_VERSION);
        assert!(value["overall"].is_object());
        assert!(value.get("trade_print_admission").is_none());
        let legacy: BacktestReport = serde_json::from_value(value).unwrap();
        assert!(legacy.trade_print_admission.is_none());
        let mut report = report;
        report.trade_print_admission = Some(crate::TradePrintAdmissionReport {
            identified_admitted: 3,
            duplicate_refused: 1,
            ..Default::default()
        });
        let wire = report.versioned_output_value().unwrap();
        assert_eq!(wire["trade_print_admission"]["duplicate_refused"], 1);
        let decoded: BacktestReport = serde_json::from_value(wire).unwrap();
        assert_eq!(decoded.trade_print_admission, report.trade_print_admission);
    }
}
